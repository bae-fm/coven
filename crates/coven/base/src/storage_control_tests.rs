//! Starting, stopping, reconnecting and closing a store's connection, and
//! what a file read does by why storage is not connected: wait while a
//! connection is coming, fail at once when none will, fail as the store
//! closes (E5, §17.7).

use super::*;
use crate::test_support::StoreFixture;
use coven_database::{FileRef, Place, RetrySubject};
use coven_foundation::clock::{within, Clock, HANG_GUARD};
use coven_foundation::files::FileLease;
use coven_foundation::id_source::FileId;
use coven_storage::test_utils::Faults;
use coven_storage::{ObjectPath, ObjectPrefix, S3Credentials};
use coven_sync::{
    FileReadError, Files, PendingRecord, PendingSubject, RetryEffect, RetryOutcome, SyncState,
    SyncWait,
};
use std::time::Duration;

#[tokio::test]
async fn stopping_releases_the_provider_and_a_new_access_key_connects_one_client() {
    let f = StoreFixture::synced_on_s3().await;
    f.connections.start().await.unwrap();
    assert_eq!(f.connector().clients.lock().unwrap().len(), 1);
    f.stop().await;
    assert!(f.connector().clients.lock().unwrap()[0].upgrade().is_none());
    let code = f.codes.restore_code().await.unwrap();
    f.connections
        .use_access_key(
            S3Credentials {
                access_key_id: "replacement".into(),
                secret_access_key: SecretText::new("replacement secret".into()),
            },
            tokio::sync::watch::channel(false).1,
        )
        .await
        .unwrap();
    assert_eq!(f.codes.restore_code().await.unwrap(), code);
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    f.connections.start().await.unwrap();
    assert_eq!(f.connector().clients.lock().unwrap().len(), 2);
    let credentials = f.connector().credentials.lock().unwrap()[1].clone();
    let StorageCredentials::S3(keys) = credentials else { panic!("S3 credentials") };
    assert_eq!(keys.access_key_id, "replacement");
    assert_eq!(keys.secret_access_key.as_str(), "replacement secret");
    f.close().await;
}

#[tokio::test]
async fn stop_queued_while_the_first_pass_connects_releases_the_new_client() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.connector().held.lock().await = Some((entered, resumed));
    f.connections.start().await.unwrap();
    entering.await.unwrap();
    let stopping = f.stopping();
    resume.send(()).unwrap();
    // The stop waits for the attempt, then releases the client it made.
    stopping.await.unwrap().unwrap();
    assert_eq!(f.connector().clients.lock().unwrap().len(), 2);
    assert!(f.connector().clients.lock().unwrap().iter().all(|client| client.upgrade().is_none()));
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    f.close().await;
}

#[tokio::test]
async fn unconfigured_storage_and_lost_credentials_stay_disconnected_on_start() {
    let f = StoreFixture::new().await;
    f.connections.stop().await.unwrap();
    f.connections.start().await.unwrap();
    assert_eq!(f.sync_status().latest().await.state, SyncState::NotSynced);
    assert!(f.connector().clients.lock().unwrap().is_empty());
    f.setup().await.unwrap();
    f.synced().await;
    let f = f.lose_credentials().await;
    f.connections.start().await.unwrap();
    assert_eq!(
        f.sync_status().latest().await.state,
        SyncState::SignedOut { provider: CloudProvider::S3, cause: None }
    );
    {
        let clients = f.connector().clients.lock().unwrap();
        assert_eq!(clients.len(), 1, "starting without credentials connects nothing");
        assert!(clients[0].upgrade().is_none());
    }
    assert!(f.codes.restore_code().await.is_ok());
    f.close().await;
}

#[tokio::test]
async fn an_icloud_account_change_after_stopping_connects_nothing() {
    let f = StoreFixture::synced_on_cloudkit().await;
    f.stop().await;
    let clients = f.connector().clients.lock().unwrap().len();
    f.storage().change_account();
    f.parked().await;
    assert_eq!(f.connector().clients.lock().unwrap().len(), clients);
    f.close().await;
}

#[tokio::test]
async fn closing_ends_an_account_change_that_waits_for_the_call_lock() {
    let f = StoreFixture::synced_on_cloudkit().await;
    let connections = f.connections.clone();
    let call = connections.lock_calls().await;
    let waits = connections.call_waits_from_now();
    f.storage().change_account();
    waits.await;
    let waits = connections.call_waits_from_now();
    let closing = f.close();
    tokio::pin!(closing);
    // Closing ends the follower while the lock is still held, then waits for
    // the lock itself.
    tokio::select! {
        biased;
        _ = &mut closing => panic!("closed while a call holds the lock"),
        () = waits => {}
    }
    drop(call);
    within(closing).await.unwrap();
}

/// A connection that a call made while the attempt waited is replaced at an
/// account change as the loop's own is: the waiting attempt ends and the one
/// after it syncs.
#[tokio::test]
async fn an_icloud_account_change_replaces_a_connection_made_while_an_attempt_waits() {
    let f = StoreFixture::synced_on_cloudkit().await;
    f.stop().await;
    *f.connector().failure.lock().unwrap() =
        Some(StorageFailure::Authentication.with_source("signed out of iCloud"));
    f.connections.start().await.unwrap();
    f.last_pass(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    f.connections.parked().await;
    f.connections.connected().await.unwrap();
    f.advance(Duration::from_secs(1));
    f.storage().change_account();
    f.synced_since(f.now()).await;
    f.close().await;
}

/// The account follower panics as it acts on a change. No later change is
/// heard, so sync halts until the store reopens, as on the upload worker's
/// panic: the loop ends, and a start fails with the bug (E15).
#[tokio::test]
async fn a_panicking_account_follower_halts_sync() {
    let f = StoreFixture::synced_on_cloudkit().await;
    f.connections.panic_at_next_account_change();
    f.storage().change_account();
    f.last_pass(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    f.connections.parked().await;
    let [bug] = <[_; 1]>::try_from(f.bugs().take()).expect("the sink heard the one bug");
    assert_eq!(bug.operation, "follow the storage account");
    let started = f.connections.start().await;
    assert!(
        matches!(&started, Err(SyncError::WorkerFailed(heard)) if *heard == bug),
        "{started:?}"
    );
    // The loop ended on the halt, so closing answers with its bug.
    let (_, closed) = f.close_answered().await;
    assert!(matches!(&closed, Err(SyncError::WorkerFailed(heard)) if *heard == bug), "{closed:?}");
}

/// Write a note and hold the pass that sends it as it claims its slot: the
/// pass has moved, so the state shows it syncing. The sender lets it go on.
async fn held_pass(f: &StoreFixture, id: &'static str) -> tokio::sync::oneshot::Sender<()> {
    let (listed, listing) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_creation(ObjectPrefix::all(f.id()), listed, resumed).await;
    f.database
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES(?1,'held')", [id])?;
            Ok(())
        })
        .await
        .unwrap();
    listing.await.unwrap();
    f.sync_status().wait_for(|status| matches!(status.state, SyncState::Syncing(_))).await;
    resume
}

#[tokio::test]
async fn stopping_finishes_the_active_pass_and_closing_ends_it() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    f.storage().set_online(false);
    let mut requests = f.storage().subscribe_requests();
    let before = f.storage().request_count();
    f.connections.start().await.unwrap();
    requests.wait_for(|n| *n > before).await.unwrap();
    let last = f.last_pass(|last| matches!(last, Some(LastPass::Offline { .. }))).await;
    let Some(LastPass::Offline { failure, .. }) = last else { unreachable!() };
    assert_eq!(failure, StorageFailure::Network);
    f.storage().set_online(true);
    f.advance(Duration::from_secs(30));
    f.synced().await;

    let resume = held_pass(&f, "held while stopping").await;
    // Closing and stopping first write that sync isn't running; then they
    // wait for the pass.
    let mut effect = RetryEffect::follow(&f.database);
    let stopping = f.stopping();
    effect.wait_for(|effect| *effect == RetryEffect::NotSyncing).await;
    let status = coven_sync::sync_status(&f.database).await.unwrap();
    assert!(matches!(status.state, SyncState::Syncing(_)));
    resume.send(()).unwrap();
    stopping.await.unwrap().unwrap();
    f.connector().counted.released().await;
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;

    let _held = held_pass(&f, "held while closing").await;
    let (connections, storage) = (f.connections.clone(), f.storage().clone());
    let clock = f.clock().clone();
    // The provider never answers the pass's claim.
    within(f.close()).await.expect("the close returns");
    let before = storage.request_count();
    clock.set(clock.now() + Duration::from_secs(60));
    assert!(connections.start().await.is_err());
    assert_eq!(storage.request_count(), before);
}

/// A close returns though storage never answers the started loop's
/// connection attempt.
#[tokio::test]
async fn closing_ends_a_connection_attempt_storage_never_answers() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_request(entered, resumed).await;
    f.connections.start().await.unwrap();
    within(entering).await.expect("the attempt asks").unwrap();
    within(f.close()).await.expect("the close returns");
}

/// A close returns though storage never answers an operation an admin call
/// runs in its own task, and the call fails as the store closes.
#[tokio::test]
async fn closing_ends_an_admin_call_storage_never_answers() {
    let f = StoreFixture::synced_on_s3().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_creation(ObjectPrefix::all(f.id()), entered, resumed).await;
    let connections = f.connections.clone();
    let reset = tokio::spawn(async move { connections.reset(Audience::Store).await });
    within(entering).await.expect("the reset publishes").unwrap();
    within(f.close()).await.expect("the close returns");
    let reset = within(reset).await.expect("the call ends").unwrap();
    assert!(matches!(reset, Err(SyncError::SecureStorage(KeyError::StoreClosed))), "{reset:?}");
}

/// A close returns though storage never answers a setup, which fails as the
/// store closes; the next open undoes it, and it can be set up again.
#[tokio::test]
async fn closing_ends_a_setup_storage_never_answers() {
    let f = StoreFixture::new().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_request(entered, resumed).await;
    let (connections, config) = (f.connections.clone(), f.storage().config());
    let setup = tokio::spawn(async move {
        connections
            .setup_s3(
                config,
                "member-key".into(),
                SecretText::new("secret".into()),
                tokio::sync::watch::channel(None).0,
            )
            .await
    });
    within(entering).await.expect("the setup asks").unwrap();
    let closed = within(f.close()).await.expect("the close returns");
    let setup = within(setup).await.expect("the call ends").unwrap();
    assert!(
        matches!(setup, Err(StorageSetupError::SecureStorage(KeyError::StoreClosed))),
        "{:?}",
        setup.map(|done| done.connection)
    );
    let f = closed.open().await;
    f.setup().await.unwrap();
    f.close().await;
}

/// Reconnecting preserves both the failed attempt's ordinary delay and
/// the provider's independently persisted cooldown.
#[tokio::test]
async fn reconnecting_preserves_backoff_and_the_providers_cooldown() {
    let f = StoreFixture::synced_on_s3().await;
    f.storage().set_online(false);
    f.connections.sync_now();
    f.last_pass(|last| matches!(last, Some(LastPass::Offline { .. }))).await;
    f.storage().set_online(true);
    // The failed connection backs off: no pass runs until its timer ends.
    let before = f.storage().request_count();
    f.connections.sync_now();
    f.parked().await;
    assert_eq!(f.storage().request_count(), before);
    f.stop().await;
    f.connections.start().await.unwrap();
    f.parked().await;
    assert_eq!(f.storage().request_count(), before);
    f.advance(Duration::from_secs(1));
    f.synced().await;
    f.storage()
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::RateLimited,
            retry_after: Some(600),
            ..Faults::none()
        })
        .await;
    f.connections.sync_now();
    f.last_pass(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let until = f.now() + Duration::from_secs(600);
    f.stop().await;
    let before = f.storage().request_count();
    f.connections.start().await.unwrap();
    f.parked().await;
    assert_eq!(
        f.storage().request_count(),
        before,
        "a reconnected pass ran inside the provider's cooldown"
    );
    // Sync is running, held by the cooldown, which the pass waits on: it
    // didn't get everything in or out, so it isn't synced (§19.1).
    RetryEffect::follow(&f.database)
        .wait_for(|effect| *effect == RetryEffect::CoolingDown { until })
        .await;
    assert_eq!(
        f.sync_status().latest().await.state,
        SyncState::WaitingToSync(SyncWait::CoolingDown { until })
    );
    f.advance(Duration::from_secs(600));
    f.synced().await;
    f.close().await;
}

/// Stopping returns once the pass running as it was asked has ended and the
/// provider's client is released; it finishes without its caller (E5).
#[tokio::test]
async fn stopping_returns_after_the_running_pass_and_the_release() {
    let f = StoreFixture::synced_on_s3().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_read(ObjectPath::floor(f.id()), entered, resumed).await;
    f.connections.sync_now();
    entering.await.unwrap();
    let stopping = f.stopping();
    // Stopping's first write says sync isn't running; then it waits.
    RetryEffect::follow(&f.database).wait_for(|effect| *effect == RetryEffect::NotSyncing).await;
    assert!(!stopping.is_finished(), "stopping returned while its pass ran");
    // A caller that stops waiting leaves stopping to finish.
    stopping.abort();
    resume.send(()).unwrap();
    f.connector().counted.released().await;
    // Stopping has recorded the location too, under the call lock.
    f.connections.storage_config().await.unwrap();
    f.close().await;
}

/// A start right after a stop connects again: the stop has released the
/// client.
#[tokio::test]
async fn a_start_right_after_a_stop_connects_a_new_client() {
    let f = StoreFixture::synced_on_s3().await;
    f.connections.stop().await.unwrap();
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    let clients: Vec<bool> =
        f.connector().clients.lock().unwrap().iter().map(|c| c.upgrade().is_some()).collect();
    assert_eq!(clients, [false, true]);
    f.close().await;
}

/// A failure releasing the providers is recorded as the last pass's failure
/// and returned, and leaves no pending connection record (E5).
#[tokio::test]
async fn a_failed_release_is_the_last_passs_failure_with_no_connection_record() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    // Stopping records the location by reading custody; this read fails.
    f.keychain().fail_next_operation();
    let error = f.connections.stop().await.expect_err("the failed release is returned");
    assert!(error.to_string().contains("NoStorageAccess"), "{error}");
    let shown = f.shown().await;
    assert!(
        matches!(&shown, Some(LastPass::Failed { error: text, .. }) if text.contains("NoStorageAccess")),
        "{shown:?}"
    );
    let pending = f.database.pending::<PendingRecord>().await.unwrap();
    assert!(
        pending.iter().all(|record| record.subject != PendingSubject::Connection),
        "{pending:?}"
    );
    f.close().await;
}

/// A fixture whose store holds one uploaded file no cache has seen, with sync
/// stopped.
async fn stopped_with_file() -> (StoreFixture, FileRef) {
    let f = StoreFixture::synced_on_s3().await;
    f.connections.hold_passes(true).await;
    let file = f
        .database
        .staged_write(
            |batch| {
                let bytes: Vec<u8> = vec![7; 2048];
                Ok::<_, DbError>(batch.put_file("covers", bytes, Place::Cloud))
            },
            |sql, file: FileId| {
                sql.execute("INSERT INTO covers(id,file) VALUES('a',?1)", (&file,))?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    f.files.retry_uploads_now().await.unwrap();
    f.connections.hold_passes(false).await;
    match f.waits.retry_requested().await.unwrap().await {
        RetryOutcome::Synced { .. } => {}
        outcome => panic!("{outcome:?}"),
    }
    let file = f.database.file_ref(file).await.unwrap();
    f.stop().await;
    (f, file)
}

/// Read the whole of `file`, as an app does.
async fn read(files: Files, file: FileRef) -> Result<Vec<u8>, FileReadError> {
    let stream = files.open_file_stream(&file, &FileLease::for_test().await).await?;
    stream.read_at(0, stream.plaintext_size()).await
}

/// Start sync against a connector that fails, and wait until the attempt
/// has failed and backs off.
async fn backing_off(f: &StoreFixture) {
    *f.connector().failure.lock().unwrap() = Some(StorageFailure::Network.with_source("offline"));
    f.connections.start().await.unwrap();
    f.last_pass(|last| matches!(last, Some(LastPass::Offline { .. } | LastPass::Failed { .. })))
        .await;
}

/// The connection attempt's armed wait.
async fn attempt_wait(f: &StoreFixture) -> Duration {
    let wait = f.database.retry_wait(RetrySubject::Sync).await.unwrap();
    wait.expect("the attempt's wait").wait
}

/// A read asked while a connection attempt backs off waits, and reads the
/// file once the attempt connects.
#[tokio::test]
async fn a_read_during_a_connection_attempt_waits_for_it() {
    let (f, file) = stopped_with_file().await;
    backing_off(&f).await;
    let reading = tokio::spawn(read(f.files.clone(), file));
    f.parked().await;
    assert!(!reading.is_finished(), "the read answered while a connection was coming");
    f.advance(attempt_wait(&f).await);
    let bytes = tokio::time::timeout(HANG_GUARD, reading).await.unwrap().unwrap();
    assert_eq!(bytes.unwrap(), vec![7; 2048]);
    f.close().await;
}

/// With sync stopped nothing is coming, so a read fails at once.
#[tokio::test]
async fn a_read_while_sync_is_stopped_fails_at_once() {
    let (f, file) = stopped_with_file().await;
    let read = within(read(f.files.clone(), file)).await.expect("the read answers");
    assert!(matches!(read, Err(FileReadError::NoStorage)), "{read:?}");
    f.close().await;
}

/// Closing the store ends a read waiting for a connection with the store's
/// closing.
#[tokio::test]
async fn closing_ends_a_waiting_read_with_store_closed() {
    let (f, file) = stopped_with_file().await;
    backing_off(&f).await;
    let reading = tokio::spawn(read(f.files.clone(), file));
    f.parked().await;
    f.close().await;
    let read = tokio::time::timeout(HANG_GUARD, reading).await.unwrap().unwrap();
    assert!(matches!(read, Err(FileReadError::Database(DbError::StoreClosed))), "{read:?}");
}

/// A read asked after the store closed fails with the store's closing.
#[tokio::test]
async fn a_read_after_close_fails_with_store_closed() {
    let (f, file) = stopped_with_file().await;
    let files = f.files.clone();
    f.close().await;
    let read = read(files, file).await;
    assert!(matches!(read, Err(FileReadError::Database(DbError::StoreClosed))), "{read:?}");
}

/// A caller that drops its waiting read leaves nothing: the connection
/// lands, nothing holds the file's locks, and closing returns.
#[tokio::test]
async fn a_dropped_waiting_read_leaves_nothing_behind() {
    let (f, file) = stopped_with_file().await;
    backing_off(&f).await;
    let reading = tokio::spawn(read(f.files.clone(), file));
    f.parked().await;
    reading.abort();
    assert!(reading.await.unwrap_err().is_cancelled());
    f.advance(attempt_wait(&f).await);
    f.synced().await;
    tokio::time::timeout(HANG_GUARD, f.close()).await.unwrap();
}
