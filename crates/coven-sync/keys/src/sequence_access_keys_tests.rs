use crate::test_support::{KeysDevice, KeysGroup};
use coven_crypto::SecretText;
use coven_format::{admin::StoreChange, MemberAccess};
use coven_storage::{test_utils::Faults, S3Credentials, Storage};
use coven_sync_base::{PendingRecord, SyncError};
use coven_sync_operations::Request;

fn key(id: &str) -> S3Credentials {
    S3Credentials {
        access_key_id: id.into(),
        secret_access_key: SecretText::new(format!("{id}-secret")),
    }
}

async fn recorded(device: &KeysDevice) -> MemberAccess {
    let state = device.database.store_state().await.unwrap();
    state.active_member(&device.identity.member()).unwrap().access.clone().unwrap()
}

async fn slots(device: &KeysDevice) -> u64 {
    device.database.applied_slot().await.unwrap()
}

/// A device that holds `ana-key` and whose store records it.
async fn ana(group: &KeysGroup) -> KeysDevice {
    let ana = group.device(1).await;
    ana.storage.set_s3_credentials(key("ana")).await.unwrap();
    group.create(&ana).await;
    ana
}

/// A call whose key can't be taken ends its entry without claiming: the
/// store, the record and the journal stay as they were (§14.3).
#[tokio::test]
async fn a_key_that_cannot_be_taken_ends_its_entry_without_claiming() {
    let group = KeysGroup::new();
    let ana = ana(&group).await;
    let before = slots(&ana).await;
    let failed = ana
        .keys
        .use_access_key("new".into(), async {
            Err(coven_storage::StorageFailure::InvalidConfiguration.with_source("refused").into())
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(slots(&ana).await, before);
    assert_eq!(recorded(&ana).await, group.access("ana"));
    assert!(ana.database.operations().await.unwrap().is_empty());
    ana.database.close().await.unwrap();
}

/// A call whose key is taken claims its entry with that key, and answers the
/// key the record named.
#[tokio::test]
async fn a_key_that_is_taken_is_claimed_and_recorded() {
    let group = KeysGroup::new();
    let ana = ana(&group).await;
    let before = slots(&ana).await;
    let storage = ana.storage.clone();
    let replaced = ana
        .keys
        .use_access_key("new".into(), async move {
            storage.set_s3_credentials(key("new")).await.map_err(SyncError::from)
        })
        .await
        .unwrap();
    assert_eq!(replaced.as_deref(), Some("ana"));
    assert_eq!(slots(&ana).await, before + 1);
    assert_eq!(recorded(&ana).await, group.access("new"));
    assert!(ana.database.operations().await.unwrap().is_empty());
    // The record names the key now: another call takes the key and journals
    // nothing.
    let storage = ana.storage.clone();
    let replaced = ana
        .keys
        .use_access_key("new".into(), async move {
            storage.set_s3_credentials(key("new")).await.map_err(SyncError::from)
        })
        .await
        .unwrap();
    assert_eq!(replaced, None);
    assert_eq!(slots(&ana).await, before + 1);
    ana.database.close().await.unwrap();
}

/// An entry a killed call left journaled, before its key was taken, ends
/// without claiming when a pass runs it: the connection still signs with the
/// old key. Once the key is taken, the same entry claims (§14.3).
#[tokio::test]
async fn a_left_entry_ends_until_its_key_is_taken_and_then_claims() {
    let group = KeysGroup::new();
    let ana = ana(&group).await;
    let before = slots(&ana).await;
    let entry = || {
        Request::Change(StoreChange::SetAccess {
            member: ana.identity.member(),
            access: group.access("new"),
        })
    };
    ana.keys.operations.start_request_row(entry(), "operation").await.unwrap();
    ana.pass().await.unwrap();
    assert_eq!(slots(&ana).await, before);
    assert_eq!(recorded(&ana).await, group.access("ana"));
    assert!(ana.database.operations().await.unwrap().is_empty());

    ana.keys.operations.start_request_row(entry(), "operation").await.unwrap();
    ana.storage.set_s3_credentials(key("new")).await.unwrap();
    ana.pass().await.unwrap();
    assert_eq!(slots(&ana).await, before + 1);
    assert_eq!(recorded(&ana).await, group.access("new"));
    assert!(ana.database.operations().await.unwrap().is_empty());
    ana.database.close().await.unwrap();
}

/// The entry's create lands, and reading the floor to settle it fails: the
/// slot is taken and unapplied. The call succeeds, the entry's pending record
/// keeps the failure, and a later pass applies the slot (§14.3).
#[tokio::test]
async fn a_floor_read_that_fails_after_the_create_stays_on_the_entry() {
    let group = KeysGroup::new();
    let ana = ana(&group).await;
    let before = slots(&ana).await;
    let storage = ana.storage.clone();
    let (posting, posted) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), posting, held)
        .await;
    let call = ana.keys.use_access_key("new".into(), async move {
        storage.set_s3_credentials(key("new")).await.map_err(SyncError::from)
    });
    let (replaced, ()) = tokio::join!(call, async {
        posted.await.unwrap();
        ana.storage
            .set_faults(Faults {
                read_failures: [(
                    coven_storage::ObjectPath::floor(group.store),
                    coven_storage::StorageFailure::Network,
                )]
                .into(),
                ..Faults::none()
            })
            .await;
        resume.send(()).unwrap();
    });
    assert_eq!(replaced.unwrap().as_deref(), Some("ana"));
    assert_eq!(slots(&ana).await, before);
    let entry = ana.database.operations().await.unwrap().remove(0).id;
    let pending = ana.database.operation_pending::<PendingRecord>(entry).await.unwrap();
    assert!(pending.is_some());
    ana.storage.set_faults(Faults::none()).await;
    ana.pass().await.unwrap();
    assert_eq!(slots(&ana).await, before + 1);
    assert_eq!(recorded(&ana).await, group.access("new"));
    ana.database.close().await.unwrap();
}
