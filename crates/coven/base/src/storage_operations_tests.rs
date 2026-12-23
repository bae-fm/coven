//! Credential and administrative calls on the connection: taking a new S3
//! key, replacing member keys, and what each leaves when its caller stops
//! waiting or storage refuses it (E6, E9, §14.3).

use super::*;
use crate::test_support::{answer, failed, StoreFixture};
use coven_database::RetrySubject;
use coven_format::MemberAccess;
use coven_foundation::clock::within;
use coven_foundation::id_source::CircleId;
use coven_storage::test_utils::Faults;
use coven_storage::Storage;
use coven_storage::{ObjectPrefix, S3Credentials};
use coven_sync::{PassFailure, RetryEffect, RetryOutcome, SyncFailure, SyncState};
use std::time::Duration;

fn key(id: &str, secret: &str) -> S3Credentials {
    S3Credentials { access_key_id: id.into(), secret_access_key: SecretText::new(secret.into()) }
}

/// Take `key` with a cancel nobody sends.
async fn use_key(f: &StoreFixture, key: S3Credentials) {
    let cancel = tokio::sync::watch::channel(false).1;
    f.connections.use_access_key(key, cancel).await.unwrap();
}

/// The latest connection signs with the key `id` and `secret`.
async fn assert_connected_key(f: &StoreFixture, id: &str, secret: &str) {
    let provider = f.connector().providers.lock().unwrap().last().unwrap().clone();
    let key = provider.s3_credentials().await.unwrap();
    assert_eq!(key.access_key_id, id);
    assert_eq!(key.secret_access_key.as_str(), secret);
}

/// This member's access record names the key `id`.
async fn assert_recorded_key(f: &StoreFixture, id: &str) {
    let me = f.database.members().await.unwrap().into_iter().find(|member| member.is_self);
    assert_eq!(me.unwrap().access, Some(MemberAccess::S3AccessKey { access_key_id: id.into() }));
}

#[tokio::test]
async fn connected_and_signed_out_updates_install_the_supplied_key_without_changing_the_code() {
    let f = StoreFixture::synced_on_s3().await;
    let before = f.codes.restore_code().await.unwrap();
    let member = coven_sync::read_restore_code(&before).unwrap().member_keys.to_secret_bytes();
    let location = coven_storage::recorded_config(&f.directory).unwrap();
    use_key(&f, key("connected", "connected-secret")).await;
    assert_connected_key(&f, "connected", "connected-secret").await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    use_key(&f, key("published", "published-secret")).await;
    assert_connected_key(&f, "published", "published-secret").await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    // The device's key is gone, as when the person deletes the keychain entry.
    let f = f.lose_credentials().await;
    assert_eq!(
        f.sync_status().latest().await.state,
        SyncState::SignedOut { provider: CloudProvider::S3, cause: None }
    );
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    use_key(&f, key("signed-out", "signed-out-secret")).await;
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    assert_connected_key(&f, "signed-out", "signed-out-secret").await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), location);
    assert_eq!(
        coven_sync::read_restore_code(&before).unwrap().member_keys.to_secret_bytes().as_bytes(),
        member.as_bytes()
    );
    let f = f.reopen().await;
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    assert_connected_key(&f, "signed-out", "signed-out-secret").await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    f.close().await;
}

/// Take `key` and drop the call once its slot creation is held, returning the
/// sender that lets the creation go on.
async fn drop_key_call_at_its_claim(
    f: &StoreFixture,
    key: S3Credentials,
) -> tokio::sync::oneshot::Sender<()> {
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_creation(ObjectPrefix::slots(f.id()), entered, resumed).await;
    let cancel = tokio::sync::watch::channel(false).1;
    let call = f.connections.use_access_key(key, cancel);
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => panic!("publication was not held: {result:?}"),
        _ = entering => {}
    }
    resume
}

/// A dropped call's caller doesn't stop it: the key is taken at once, the
/// connection claims the entry with it, and the entry lands (§14.3).
#[tokio::test]
async fn dropping_a_key_waiter_does_not_interrupt_key_installation_or_publication() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    f.connections.unlock().await.unwrap();
    let before = f.codes.restore_code().await.unwrap();
    let resume = drop_key_call_at_its_claim(&f, key("retained", "retained-secret")).await;
    // The entry is claimed with the new key.
    assert_connected_key(&f, "retained", "retained-secret").await;
    resume.send(()).unwrap();
    let f = f.reopen().await;
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    assert_connected_key(&f, "retained", "retained-secret").await;
    assert_recorded_key(&f, "retained").await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    f.close().await;
}

/// A call whose caller stopped waiting holds the store's credential owner
/// until it finishes: stopping sync closes the connection only after it, so
/// the new key is in custody and its id recorded.
#[tokio::test]
async fn a_dropped_key_call_finishes_before_its_connection_closes() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    f.connections.unlock().await.unwrap();
    let resume = drop_key_call_at_its_claim(&f, key("retained", "retained-secret")).await;
    let stopping = f.stopping();
    // Stopping's first write says sync isn't running; then it waits.
    RetryEffect::follow(&f.database).wait_for(|effect| *effect == RetryEffect::NotSyncing).await;
    assert!(!stopping.is_finished());
    resume.send(()).unwrap();
    stopping.await.unwrap().unwrap();
    assert_connected_key(&f, "retained", "retained-secret").await;
    assert_recorded_key(&f, "retained").await;
    f.close().await;
}

/// Ben's phone is cut after his entry recording a new S3 key is refused its
/// claim: the call succeeded, since the entry is journaled and the key is
/// taken. Reopened and synced, the phone uses the new key, and calling again
/// runs the entry, so the record follows the key (§14.3).
#[tokio::test]
async fn a_key_call_cut_at_its_claim_leaves_the_entry_journaled_with_the_key_taken() {
    let f = StoreFixture::synced_on_s3().await;
    let objects = f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap();
    let next = objects.iter().filter_map(|object| object.path.slot_number()).max();
    let next = next.unwrap().get() + 1;
    f.storage()
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(f.id(), std::num::NonZeroU64::new(next).unwrap()),
                (StorageFailure::PermissionDenied, 403),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    use_key(&f, key("replacement", "replacement-secret")).await;
    assert!(!f.database.pending::<coven_sync::PendingRecord>().await.unwrap().is_empty());
    let closed = f.close().await;
    closed.storage.set_faults(Faults::none()).await;
    let f = closed.open().await;
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    assert_connected_key(&f, "replacement", "replacement-secret").await;
    use_key(&f, key("replacement", "replacement-secret")).await;
    assert_recorded_key(&f, "replacement").await;
    f.close().await;
}

/// Fail every read of the floor for `failure`.
async fn refuse_floor(f: &StoreFixture, failure: StorageFailure) {
    f.storage()
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), failure)].into(),
            ..Faults::none()
        })
        .await;
}

#[tokio::test]
async fn a_connected_pass_waits_for_new_credentials_after_authentication_failure() {
    let f = StoreFixture::synced_on_s3().await;
    refuse_floor(&f, StorageFailure::Authentication).await;
    f.connections.sync_now();
    f.last_pass(failed).await;
    assert!(f.database.retry_wait(RetrySubject::Sync).await.unwrap().is_none());
    f.parked().await;
    let requests = f.storage().request_count();
    f.advance(Duration::from_secs(600));
    f.connections.sync_now();
    f.parked().await;
    assert_eq!(f.storage().request_count(), requests);
    f.storage().set_faults(Faults::none()).await;
    use_key(&f, key("replacement", "secret")).await;
    f.synced().await;
    f.close().await;
}

/// Storage refuses a connected device permission, which holds its passes. Ana
/// fixes the permission at the provider and starts sync, though the loop runs
/// already: the next pass syncs.
#[tokio::test]
async fn starting_again_tries_a_refused_permission_on_a_running_connection() {
    let f = StoreFixture::synced_on_s3().await;
    refuse_floor(&f, StorageFailure::PermissionDenied).await;
    f.connections.sync_now();
    f.last_pass(failed).await;
    f.parked().await;
    f.storage().set_faults(Faults::none()).await;
    f.connections.start().await.unwrap();
    f.parked().await;
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    f.close().await;
}

#[tokio::test]
async fn a_key_call_during_a_failed_pass_waits_for_it_and_then_takes_the_key() {
    let f = StoreFixture::synced_on_s3().await;
    refuse_floor(&f, StorageFailure::Authentication).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_read(ObjectPath::floor(f.id()), entered, resumed).await;
    f.connections.sync_now();
    entering.await.unwrap();
    // The call waits for the pass in flight, then takes the key.
    let call = use_key(&f, key("replacement", "secret"));
    let pass = async {
        f.storage().set_faults(Faults::none()).await;
        // The clock moves, so the end of the pass after the failed one moves
        // the last synced time; an authentication failure waits for no timer.
        f.advance(Duration::from_secs(1));
        resume.send(()).unwrap();
    };
    tokio::join!(call, pass);
    f.synced_since(f.now()).await;
    f.close().await;
}

/// An administrative call on a device with no storage fails with `NoStorage`
/// before it journals anything or sends a request (§11.1).
#[tokio::test]
async fn an_operation_on_a_device_without_storage_fails_before_journaling() {
    let f = StoreFixture::new().await;
    let circle = CircleId(uuid::Uuid::from_u128(1));
    f.parked().await;
    let requests = f.storage().request_count();
    let reset = f.connections.reset(Audience::Store).await;
    assert!(matches!(reset, Err(SyncError::NoStorage)));
    let reset = f.connections.reset(Audience::Circle(circle)).await;
    assert!(matches!(reset, Err(SyncError::NoStorage)));
    let reloaded = f.connections.reload_from_snapshot().await;
    assert!(matches!(reloaded, Err(SyncError::NoStorage)));
    let journal: i64 = f
        .database
        .read(|sql| {
            Ok::<_, DbError>(
                sql.query_row("SELECT count(*) FROM coven_operations", [], |r| r.get(0))?,
            )
        })
        .await
        .unwrap();
    assert_eq!(journal, 0);
    assert_eq!(f.storage().request_count(), requests);
    f.close().await;
}

/// A connected pass fails authentication, which a person
/// clears: before the status shows it, the effect says a retry would fail,
/// and Ben's retry is answered with that failure at once, reaching no
/// storage. New credentials publish a pass again, and his retry runs one.
#[tokio::test]
async fn a_failure_only_new_credentials_clear_is_published_as_the_retry_answers_it() {
    let f = StoreFixture::synced_on_s3().await;
    refuse_floor(&f, StorageFailure::Authentication).await;
    f.connections.sync_now();
    f.last_pass(failed).await;
    assert_eq!(f.database.read(RetryEffect::read).await.unwrap(), RetryEffect::Failed);
    f.parked().await;
    let requests = f.storage().request_count();
    let outcome = answer(f.waits.retry_requested().await.unwrap()).await;
    assert!(
        matches!(&outcome, RetryOutcome::Failed(PassFailure::Failed {
            error: SyncFailure::Storage(error)
        }) if error.failure() == StorageFailure::Authentication),
        "{outcome:?}"
    );
    f.parked().await;
    assert_eq!(f.storage().request_count(), requests, "the held pass ran");
    assert_eq!(f.database.read(RetryEffect::read).await.unwrap(), RetryEffect::Failed);
    f.storage().set_faults(Faults::none()).await;
    use_key(&f, key("replacement", "secret")).await;
    RetryEffect::follow(&f.database).wait_for(|effect| *effect == RetryEffect::Pass).await;
    let outcome = answer(f.waits.retry_requested().await.unwrap()).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    f.close().await;
}

#[tokio::test]
async fn concurrent_replacements_return_their_own_codes() {
    let f = StoreFixture::synced_on_s3().await;
    let (first, second) = within(async {
        tokio::join!(f.connections.replace_member_keys(), f.connections.replace_member_keys())
    })
    .await
    .expect("both replacements end");
    let first = first.unwrap();
    let second = second.unwrap();
    let a = coven_sync::read_restore_code(first.as_str()).unwrap();
    let b = coven_sync::read_restore_code(second.as_str()).unwrap();
    assert_eq!(a.member, b.member);
    assert_ne!(a.member_keys.public_keys(), b.member_keys.public_keys());
    let current = f.codes.restore_code().await.unwrap();
    assert!(current == first.as_str() || current == second.as_str());
    f.close().await;
}
