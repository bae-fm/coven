//! Replacing a member's keys through the public calls (§10, §12.3, E9).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_crypto::MemberKeys;
use coven_foundation::clock::within;
use coven_foundation::id_source::StoreId;
use coven_storage::{CloudProvider, S3Credentials, Storage};
use coven_sync::OperationRejection;
use std::sync::Arc;
use tokio::sync::watch;

const NOTES: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)";

/// Another installation of a network's app, with no store.
struct Installation {
    app: Coven,
    _root: tempfile::TempDir,
}

impl Installation {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        Self { app: Coven::in_memory(root.path().into()), _root: root }
    }

    /// Restore from `code` with Carol's S3 key.
    async fn restore(
        &self,
        network: &Network,
        code: &str,
        name: &str,
    ) -> Result<CovenHandle, BootstrapError> {
        let storage = Arc::new(network.devices[0].storage.for_device());
        let key = S3Credentials {
            access_key_id: "member-1".into(),
            secret_access_key: SecretText::new("secret".into()),
        };
        let (_, cancel) = watch::channel(false);
        let builder = network.installation(&self.app, storage);
        restore_from_code(builder, code, Some(key), name, |_| {}, &cancel).await
    }

    /// Nothing of `store` is left here.
    async fn absent(&self, store: StoreId) {
        let stores = self.app.stores().await.unwrap();
        assert!(stores.iter().all(|listed| listed.id() != store), "{stores:?}");
    }
}

/// Carol joins, then replaces her own keys through the public call: her id,
/// role and device stay, members show the new pair live, her restore code
/// carries it and the old code no longer restores. Ana, an admin, then
/// publishes a pair Carol prepared elsewhere: Carol's installation reports the
/// replacement, and a code holding the prepared pair restores her on a new
/// device.
#[tokio::test]
async fn member_keys_are_replaced_through_the_public_calls() {
    let network = owned_notes(2).await;
    let owner = &network.devices[0];
    let store = owner.store;
    let device = &network.devices[1];
    let handle = device.handle.clone();
    let carol = own_id(&handle).await;
    let old_code = handle.restore_code().await.unwrap();
    let old = coven_sync::read_restore_code(&old_code).unwrap();
    assert_eq!(old.member, carol);
    assert_eq!(decode_code_info(&old_code).unwrap().metadata().member, carol);
    let mut members = handle.subscribe_members();
    let initial = members.next_inline().await.expect("the live query answers").unwrap();
    let mine = |list: &[MemberInfo]| list.iter().find(|m| m.id == carol).unwrap().clone();
    assert_eq!(mine(&initial).keys, old.member_keys.public_keys());
    // The keychain syncs Carol's code to her other Apple devices.
    let person = || {
        let bytes = device.app.person_entries(store).restore_code().unwrap().unwrap();
        coven_format::codes::KeychainRestoreCode::from_bytes(bytes.as_bytes())
            .unwrap()
            .code
            .member_keys
            .public_keys()
    };
    assert_eq!(person(), old.member_keys.public_keys());
    let returned = handle.replace_member_keys().await.unwrap();
    assert_eq!(returned.as_str(), handle.restore_code().await.unwrap());
    let code = coven_sync::read_restore_code(returned.as_str()).unwrap();
    assert_eq!(code.member, carol);
    let replaced = code.member_keys.public_keys();
    assert_ne!(replaced, old.member_keys.public_keys());
    assert_eq!(person(), replaced);
    let current = loop {
        let list = members.next_inline().await.expect("the live query answers").unwrap();
        if mine(&list).keys == replaced {
            break mine(&list);
        }
    };
    let before = mine(&initial);
    assert_eq!((current.role, current.devices.clone()), (before.role, before.devices.clone()));
    assert!(handle
        .pending()
        .await
        .unwrap()
        .iter()
        .all(|record| !matches!(record.subject, PendingSubject::Operation { .. })));
    handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('carol','mine')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(1).await;
    network.sync(0).await;
    let seen = owner.handle.members().await.unwrap();
    assert_eq!(mine(&seen).keys, replaced);
    // The old code cannot bind its pair back.
    let stale = Installation::new();
    let restored = stale.restore(&network, &old_code, "Carol's old code").await;
    assert!(
        matches!(&restored, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { member, .. })) if *member == carol),
        "{:?}",
        restored.as_ref().err()
    );
    stale.absent(store).await;
    // Ana publishes a pair Carol prepared; no private key reaches Ana.
    let prepared = MemberKeys::generate().unwrap();
    let journaled = owner.handle.replace_member_keys_for(&carol, prepared.public_keys()).await;
    let landed: FreshChangeOutcome = outcome(&owner.handle, journaled.unwrap()).await;
    assert!(matches!(landed, FreshChangeOutcome::Landed(_)), "{landed:?}");
    // Once it applied, the same pair is refused in the write that asks again.
    assert!(matches!(
        owner.handle.replace_member_keys_for(&carol, prepared.public_keys()).await,
        Err(SyncError::Rejected(OperationRejection::KeysAlreadyUsed))
    ));
    // Its pass applies the replacement and stops; its admin writes refuse
    // from then on.
    handle.sync_now();
    within(handle.test_last_pass().wait_for(|last| matches!(last, Some(LastPass::Blocked { .. }))))
        .await
        .expect("Carol's device stops on the replacement");
    let stopped = handle.circles().create("Garden").await;
    assert!(
        matches!(&stopped, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == carol),
        "{stopped:?}"
    );
    assert!(matches!(
        handle.restore_code().await,
        Err(SyncError::MemberKeysReplaced { member, .. }) if member == carol
    ));
    // A code holding the prepared pair restores Carol on a new device.
    let fresh = coven_format::codes::RestoreCode { member_keys: prepared, ..code };
    let next = Installation::new();
    let restored =
        next.restore(&network, &fresh.to_text().unwrap(), "Carol's new phone").await.unwrap();
    let list = restored.members().await.unwrap();
    let info = mine(&list);
    assert!(info.is_self);
    assert_eq!(info.keys, fresh.member_keys.public_keys());
    assert_eq!(info.devices.iter().filter(|d| d.state == DeviceState::Active).count(), 2);
    restored.close().await.unwrap();
    network.close().await;
}

#[tokio::test]
async fn concurrent_replacements_return_their_own_codes() {
    let network = owned_notes(1).await;
    let handle = &network.devices[0].handle;
    let (first, second) =
        within(async { tokio::join!(handle.replace_member_keys(), handle.replace_member_keys()) })
            .await
            .expect("both replacements end");
    let first = first.unwrap();
    let second = second.unwrap();
    let a = coven_sync::read_restore_code(first.as_str()).unwrap();
    let b = coven_sync::read_restore_code(second.as_str()).unwrap();
    assert_eq!(a.member, b.member);
    assert_ne!(a.member_keys.public_keys(), b.member_keys.public_keys());
    let current = handle.restore_code().await.unwrap();
    assert!(current == first.as_str() || current == second.as_str());
    network.close().await;
}

/// Ana's store of owned notes on `devices` devices, the others joined as
/// members.
async fn owned_notes(devices: usize) -> Network {
    let mut network = Network::with_schema(
        CloudProvider::S3,
        vec![SyncedTable::new("notes", RowIdentity::SharedKey).owner_only()],
        vec![Migration::addition(1, "notes", NOTES)],
    )
    .await;
    for device in 1..devices {
        network.join_as(device, MemberRole::Member).await;
    }
    network
}

async fn own_id(handle: &CovenHandle) -> MemberId {
    handle.members().await.unwrap().into_iter().find(|m| m.is_self).unwrap().id
}

async fn title(handle: &CovenHandle) -> String {
    handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT title FROM notes WHERE id='carol'",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

async fn rename(handle: &CovenHandle, title: &'static str) -> CovenResult<()> {
    handle
        .write(move |sql| {
            sql.execute("UPDATE notes SET title=?1 WHERE id='carol'", [title])?;
            Ok(())
        })
        .await
}

/// The refusal of a direct edit names the row's owner.
fn refused_naming(result: CovenResult<()>, owner: MemberId) {
    match result {
        Err(CovenError::Database(DbError::NotOwner { table, owner: named, .. })) => {
            assert_eq!((table.as_str(), named), ("notes", owner));
        }
        other => panic!("expected NotOwner, got {other:?}"),
    }
}

/// Carol creates a note, then loses her only installation. Ana's recovery
/// invite binds fresh keys to Carol's id on a new device. The note stays
/// Carol's: her new device edits it, Ana's edits are refused naming the same
/// member before and after, and Ana's device applies Carol's edit.
#[tokio::test]
async fn owned_rows_keep_their_member_across_key_replacement() {
    let mut network = owned_notes(2).await;
    let carol = own_id(&network.devices[1].handle).await;
    network.devices[1]
        .handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('carol','first')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(1).await;
    network.sync(0).await;
    let ana = &network.devices[0].handle;
    assert_eq!(title(ana).await, "first");
    refused_naming(rename(ana, "ana's").await, carol);
    let before = ana.members().await.unwrap().into_iter().find(|m| m.id == carol).unwrap().keys;
    network.join_for(2, carol).await;
    let replaced = &network.devices[2].handle;
    assert_eq!(own_id(replaced).await, carol);
    network.sync(0).await;
    let ana = &network.devices[0].handle;
    let after = ana.members().await.unwrap().into_iter().find(|m| m.id == carol).unwrap().keys;
    assert_ne!(after, before);
    assert_eq!(title(replaced).await, "first");
    rename(replaced, "still hers").await.unwrap();
    network.sync(2).await;
    network.sync(0).await;
    let ana = &network.devices[0].handle;
    assert_eq!(title(ana).await, "still hers");
    refused_naming(rename(ana, "ana's").await, carol);
    network.close().await;
}

/// Ana's device snapshots the store holding Carol's note, and every slot
/// it covers is deleted. Dan joins later and has only that snapshot: it
/// carries Carol's creation with the evidence of her write, which Ana
/// cannot sign for her, so Dan's device knows the note is Carol's and
/// refuses Dan's edit naming her, as Ana's does (§9.6, §16.1, D7).
#[tokio::test]
async fn a_snapshot_carries_another_members_ownership_to_a_new_device() {
    let mut network = owned_notes(2).await;
    let carol = own_id(&network.devices[1].handle).await;
    network.devices[1]
        .handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('carol','first')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(1).await;
    network.sync(0).await;
    // Ana's large note makes her device publish a snapshot; a month
    // later the slots it covers are gone.
    let large = "x".repeat(1024 * 1024 + 1);
    network.devices[0]
        .handle
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES('ana',?1)", [large])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.clock.set(network.clock.now() + std::time::Duration::from_secs(31 * 24 * 3600));
    network.sync(1).await;
    network.sync(0).await;
    let store = network.devices[0].store;
    let storage = &network.devices[0].storage;
    // Aged history makes each device snapshot what it reads (§16.2).
    assert!(!snapshots(storage, store).await.is_empty());
    // Retention moved the floor past the slots Dan never reads.
    assert!(storage
        .status(&coven_storage::ObjectPath::slot(store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    network.join_as(2, MemberRole::Member).await;
    let dan = &network.devices[2].handle;
    assert_eq!(title(dan).await, "first");
    refused_naming(rename(dan, "dan's").await, carol);
    refused_naming(rename(&network.devices[0].handle, "ana's").await, carol);
    network.close().await;
}
