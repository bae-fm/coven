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
    title_of(handle, "carol").await
}

async fn title_of(handle: &CovenHandle, id: &'static str) -> String {
    handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT title FROM notes WHERE id=?1",
                [id],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

async fn rename(handle: &CovenHandle, title: &'static str) -> CovenResult<()> {
    rename_of(handle, "carol", title).await
}

async fn rename_of(handle: &CovenHandle, id: &'static str, title: &'static str) -> CovenResult<()> {
    handle
        .write(move |sql| {
            sql.execute("UPDATE notes SET title=?1 WHERE id=?2", [title, id])?;
            Ok(())
        })
        .await
}

async fn insert_note(handle: &CovenHandle, id: &'static str, title: String) {
    handle
        .write(move |sql| {
            sql.execute("INSERT INTO notes(id,title) VALUES(?1,?2)", [id, title.as_str()])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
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

/// Ana's device snapshots the store holding her own note, and every slot it
/// covers is deleted. Dan joins and has only that snapshot. His device then
/// writes enough that it snapshots the store itself, carrying Ana's ownership
/// on: a second device of Dan's, which loads his snapshot alone, refuses to
/// edit Ana's note, naming her (§9.6, §16.2, D7.5).
#[tokio::test]
async fn a_member_who_loaded_a_snapshot_writes_the_next_one() {
    let mut network = owned_notes(1).await;
    let ana = own_id(&network.devices[0].handle).await;
    let store = network.devices[0].store;
    let month = std::time::Duration::from_secs(31 * 24 * 3600);
    insert_note(&network.devices[0].handle, "ana", "x".repeat(1024 * 1024 + 1)).await;
    network.sync(0).await;
    network.clock.set(network.clock.now() + month);
    network.sync(0).await;
    let first_slot = coven_storage::ObjectPath::slot(store, 1.try_into().unwrap());
    assert!(network.devices[0].storage.status(&first_slot).await.unwrap().is_none());
    network.join_as(1, MemberRole::Member).await;
    insert_note(&network.devices[1].handle, "dan", "y".repeat(2 * 1024 * 1024)).await;
    network.sync(1).await;
    network.sync(1).await;
    let dans = network.devices[1].handle.members().await.unwrap();
    let dan_device = dans.iter().find(|m| m.is_self).unwrap().devices[0].id;
    let storage = &network.devices[0].storage;
    assert!(snapshots(storage, store).await.iter().any(|object| object
        .path
        .snapshot_id()
        .unwrap()
        .device
        == dan_device));
    network.clock.set(network.clock.now() + month);
    network.sync(1).await;
    network.sync(0).await;
    network.restore_from(2, 1).await;
    let second = &network.devices[2].handle;
    assert_eq!(title_of(second, "ana").await.len(), 1024 * 1024 + 1);
    refused_naming(rename_of(second, "ana", "dan's").await, ana);
    network.close().await;
}

/// Ana's notes before they had owners. The `draft` column is there for
/// version 2 to drop, so that an install that starts at version 2 finds its
/// migration breaking.
const DRAFTED_NOTES: &str =
    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, draft TEXT)";

/// Ana's store of notes any member may change, holding her note, and Dan's or
/// her own second device, which has only a snapshot of it: every slot the
/// snapshot covers is deleted. Then the app's version 2 makes notes owned.
async fn loaded_before_notes_had_owners(second: Option<MemberRole>) -> Network {
    static ANAS: MadeNetwork = MadeNetwork::new();
    let tables = || vec![SyncedTable::new("notes", RowIdentity::SharedKey)];
    let initial = || Migration::addition(1, "notes", DRAFTED_NOTES);
    let (mut network, ()) = ANAS
        .copy(|| async {
            let network = Network::with_schema(CloudProvider::S3, tables(), vec![initial()]).await;
            let store = network.devices[0].store;
            insert_note(&network.devices[0].handle, "ana", "x".repeat(1024 * 1024 + 1)).await;
            network.sync(0).await;
            network.move_clock(std::time::Duration::from_secs(31 * 24 * 3600));
            network.sync(0).await;
            let first_slot = coven_storage::ObjectPath::slot(store, 1.try_into().unwrap());
            assert!(network.devices[0].storage.status(&first_slot).await.unwrap().is_none());
            (network, ())
        })
        .await;
    match second {
        Some(role) => network.join_as(1, role).await,
        None => network.restore_from(1, 0).await,
    }
    network.update_app(vec![
        initial(),
        Migration::breaking(
            2,
            "owners",
            "ALTER TABLE notes DROP COLUMN draft",
            OldWrites::Drop,
            tables(),
        ),
    ]);
    network.update_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey).owner_only()]);
    network
}

/// The ids of the store snapshots that the device of `handle` has written.
async fn own_snapshots(network: &Network, index: usize) -> Vec<coven_format::admin::SnapshotId> {
    let members = network.devices[index].handle.members().await.unwrap();
    let device = members.iter().find(|m| m.is_self).unwrap().devices.iter().find(|d| d.is_self);
    let device = device.unwrap().id;
    let store = network.devices[0].store;
    snapshots(&network.devices[0].storage, store)
        .await
        .iter()
        .map(|object| object.path.snapshot_id().unwrap())
        .filter(|id| id.device == device && id.audience == coven_merge::Audience::Store)
        .collect()
}

/// The second device of a one-member store loaded Ana's note from a snapshot
/// written before notes had owners. Its update raises the store: the raise's
/// snapshot says Ana created the note, and her first device loads it. The
/// raiser's next snapshot passes that statement on.
#[tokio::test]
async fn a_one_member_stores_second_device_raises_notes_to_owned() {
    let mut network = loaded_before_notes_had_owners(None).await;
    network.update(1).await;
    network.sync(1).await;
    let raised = own_snapshots(&network, 1).await;
    network.update(0).await;
    network.sync(0).await;
    rename_of(&network.devices[0].handle, "ana", "still hers").await.unwrap();
    insert_note(&network.devices[1].handle, "more", "y".repeat(2 * 1024 * 1024)).await;
    network.sync(1).await;
    network.sync(1).await;
    assert!(own_snapshots(&network, 1).await.iter().any(|id| !raised.contains(id)));
    network.close().await;
}

/// Dan's device loaded Ana's note from a snapshot written before notes had
/// owners, and raises the store that declares them: Dan's signature on the
/// raise's snapshot says Ana created the note. Ana's device loads it and
/// refuses nothing of hers, and Dan's edit of her note is refused naming her.
/// Ana's next snapshot passes Dan's statement on: a new device of Dan's loads
/// it with Dan's raise snapshot gone, and refuses the edit too.
#[tokio::test]
async fn a_member_raises_another_members_rows_to_owned() {
    let mut network = loaded_before_notes_had_owners(Some(MemberRole::Member)).await;
    let store = network.devices[0].store;
    let ana = own_id(&network.devices[0].handle).await;
    network.update(1).await;
    network.sync(1).await;
    refused_naming(rename_of(&network.devices[1].handle, "ana", "dan's").await, ana);
    network.update(0).await;
    network.sync(0).await;
    insert_note(&network.devices[0].handle, "more", "y".repeat(2 * 1024 * 1024)).await;
    network.sync(0).await;
    network.sync(0).await;
    // The floor moves on to Ana's snapshot, so that a new device starts there.
    for _ in 0..2 {
        network.move_clock(std::time::Duration::from_secs(31 * 24 * 3600));
        network.sync(1).await;
        network.sync(0).await;
    }
    // The floor names the newest snapshot, so Ana writes one after Dan's.
    insert_note(&network.devices[0].handle, "last", "z".repeat(2 * 1024 * 1024)).await;
    network.sync(0).await;
    network.sync(0).await;
    let members = network.devices[1].handle.members().await.unwrap();
    let dan_device = members.iter().find(|m| m.is_self).unwrap().devices[0].id;
    let storage = &network.devices[0].storage;
    for object in snapshots(storage, store).await {
        let snapshot = object.path.snapshot_id().unwrap();
        if snapshot.device == dan_device && snapshot.audience == coven_merge::Audience::Store {
            storage.delete(&object.path).await.unwrap();
        }
    }
    network.restore_from(2, 1).await;
    refused_naming(rename_of(&network.devices[2].handle, "ana", "dan's").await, ana);
    network.close().await;
}

/// Ana's note names an album, in a table with owners. Version 2 renames the
/// albums table. The write that made the note signed the old name, and still
/// proves the reference, so the raise's snapshot loads (format D7.5).
#[tokio::test]
async fn a_signed_reference_proves_its_cell_after_its_table_is_renamed() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
        CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, album TEXT REFERENCES albums(id))";
    let notes = || SyncedTable::new("notes", RowIdentity::SharedKey).owner_only();
    let albums = |name| SyncedTable::new(name, RowIdentity::SharedKey);
    let mut network = Network::with_schema(
        CloudProvider::S3,
        vec![albums("albums"), notes()],
        vec![Migration::addition(1, "notes", SCHEMA)],
    )
    .await;
    network.devices[0]
        .handle
        .write(|sql| {
            sql.execute("INSERT INTO albums VALUES('a')", [])?;
            sql.execute("INSERT INTO notes VALUES('n','a')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.update_app(vec![
        Migration::addition(1, "notes", SCHEMA),
        Migration::breaking(
            2,
            "discs",
            "ALTER TABLE albums RENAME TO discs",
            OldWrites::Drop,
            vec![albums("albums"), notes()],
        ),
    ]);
    network.update_tables(vec![albums("discs"), notes()]);
    network.update(0).await;
    network.sync(0).await;
    network.close().await;
}
