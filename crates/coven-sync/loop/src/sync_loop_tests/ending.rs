//! How the loop ends: a failure it can't go on from, a panic, a halt, and
//! the states that stop it from retrying.

use super::at;
use crate::sequence_sync::sync_loop::{give_up, panicked};
use crate::sequence_sync::tests::*;
use crate::*;
use coven_crypto::custody::Keychain;
use coven_foundation::clock::HANG_GUARD;
use coven_storage::test_utils::Faults;
use coven_sync_base::*;

/// A pass end the loop can't write fails the store's handle with its cause,
/// so no app goes on reading a state sync has left: the app's live query on
/// the row hears the failure, and so does every later call. The loop ends
/// there (E5).
#[tokio::test]
async fn a_pass_end_that_cant_be_written_fails_the_handle() {
    let group = Group::new();
    let ana = group.created().await;
    let mut status = ana.database.subscribe(
        coven_database::test_utils::LiveSql::of("SELECT last_pass FROM coven_sync_status", |row| {
            row.get::<_, Option<LastPass>>(0)
        })
        .one(),
    );
    assert_eq!(status.next_inline().await.unwrap().unwrap(), None);
    ana.database.test_fail_sync_status().await.unwrap();
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-loop-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    let failed = tokio::time::timeout(HANG_GUARD, status.next_inline())
        .await
        .unwrap()
        .expect("the live query reports the failure");
    let cause = |error: coven_database::DbError| match error {
        coven_database::DbError::StatePersistence(cause) => cause,
        error => panic!("{error:?}"),
    };
    let original = cause(failed.unwrap_err());
    assert!(matches!(*original, coven_database::DbError::Sqlite(_)), "{original:?}");
    let later = ana.database().read(|_| Ok(())).await.unwrap_err();
    assert!(std::sync::Arc::ptr_eq(&original, &cause(later)));
    // The loop ended on that failure, and every later command hears it,
    // not a closed store: the store is still open.
    ana_loop.parked_from_now().await;
    for ended in [ana_loop.sync_now().unwrap_err(), ana_loop.close().await.unwrap_err()] {
        let SyncError::Failed { source, .. } = &ended else {
            panic!("the command heard another failure: {ended:?}");
        };
        assert!(
            matches!(
                source.downcast_ref::<SyncError>(),
                Some(SyncError::Database(coven_database::DbError::StatePersistence(cause)))
                    if std::sync::Arc::ptr_eq(cause, &original)
            ),
            "{ended:?}"
        );
    }
}

/// A removed device never retries, and a retry is answered with why at once.
#[tokio::test]
async fn a_removed_device_never_retries_on_a_new_connection() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::RemoveDevice { device: ben.device })
        .await
        .unwrap();
    let removed = |last: &Option<LastPass>| {
        matches!(
            last,
            Some(LastPass::Failed {
                failure: StatusFailure::Removed(coven_database::Removal::Device),
                ..
            })
        )
    };
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let worker = SyncLoop::new(ben.sync.clone(), ben_codes);
    worker.start().await.unwrap();
    last.wait_for(removed).await;
    worker.close().await.unwrap();
    let ben = group.reopen(ben).await;
    let requests = ben.storage.request_count();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let worker = SyncLoop::new(ben.sync.clone(), ben_codes);
    worker.start().await.unwrap();
    last.wait_for(removed).await;
    assert!(
        matches!(
            coven_sync_base::sync_status(&ben.database).await.unwrap().state,
            SyncState::Removed { removal: coven_database::Removal::Device, .. }
        ),
        "a removed device shows removed"
    );
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(600));
    worker.sync_now().unwrap();
    worker.parked_from_now().await;
    // Pulling to refresh is told why at once, and runs no pass.
    let answer = tokio::time::timeout(HANG_GUARD, async {
        ben.waits.retry_requested().await.unwrap().await
    })
    .await
    .unwrap();
    assert!(
        matches!(
            answer,
            RetryOutcome::Failed(PassFailure::Failed {
                error: SyncFailure::Removed(coven_database::Removal::Device)
            })
        ),
        "{answer:?}"
    );
    assert_eq!(ben.storage.request_count(), requests);
    assert!(ben.database().retry_wait(coven_database::RetrySubject::Sync).await.unwrap().is_none());
    worker.close().await.unwrap();
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Another copy of this device's installation stops the loop: its last pass
/// fails with `DeviceIdInUse`, nothing goes on the pending list, and a
/// requested pass sends no request, since only resetting the device can
/// help (E5, §19.3).
#[tokio::test]
async fn another_copy_of_the_device_stops_the_loop_and_records_nothing() {
    let group = Group::new();
    let ana = group.created().await;
    let (ana, copy) = group.copy(ana).await;
    insert(ana.database(), "a", "from the original").await;
    ana.sync.pass().await.unwrap();
    insert(copy.database(), "b", "never sent").await;
    let in_use = |last: &Option<LastPass>| {
        matches!(last, Some(LastPass::Failed { failure: StatusFailure::DeviceIdInUse(_), .. }))
    };
    let mut last = LastPass::follow(copy.database());
    let (copy_codes, _) = codes(&copy, Keychain::in_memory("sync-loop-copy").unwrap());
    let worker = SyncLoop::new(copy.sync.clone(), copy_codes);
    worker.start().await.unwrap();
    last.wait_for(in_use).await;
    assert!(copy.database().pending::<PendingRecord>().await.unwrap().is_empty());
    let requests = copy.storage.request_count();
    worker.sync_now().unwrap();
    worker.parked_from_now().await;
    assert_eq!(copy.storage.request_count(), requests, "a stopped copy sends nothing");
    assert!(copy.database().pending::<PendingRecord>().await.unwrap().is_empty());
    worker.close().await.unwrap();
    for device in [&ana, &copy] {
        device.database().close().await.unwrap();
    }
}

/// A pass that panics ends the loop as a failure the person sees: the bug
/// sink hears the bug, the last pass is recorded failed with it, and the
/// retry the pass took and a later start repeat it as `WorkerFailed`, which
/// the app doesn't report again (E15).
#[tokio::test]
async fn a_panicking_pass_fails_sync_and_answers_its_retry_with_the_bug() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    let before = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "a", "read by a panicking pass").await;
    ana.sync.pass().await.unwrap();
    let mut faults = Faults::none();
    faults.read_panics.insert(ana.history.path(coven_merge::slot(before + 1)));
    ben.storage.set_faults(faults).await;
    let answer = tokio::time::timeout(HANG_GUARD, async {
        ben.waits.retry_requested().await.unwrap().await
    })
    .await
    .unwrap();
    let RetryOutcome::Failed(PassFailure::Failed { error: SyncFailure::Other(error) }) = &answer
    else {
        panic!("the retry heard no failure: {answer:?}");
    };
    let bug = match error.downcast_ref::<SyncError>() {
        Some(SyncError::WorkerFailed(bug)) => bug.clone(),
        _ => panic!("the retry heard no worker's bug: {error:?}"),
    };
    assert_eq!(bug.operation, "the sync loop");
    assert!(bug.message.starts_with("a read of"), "{bug:?}");
    let shown = last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let Some(LastPass::Failed { error: shown, .. }) = shown else {
        panic!("the last pass shows no failure: {shown:?}");
    };
    assert!(shown.contains(&bug.message), "{shown}");
    assert!(
        matches!(ben_loop.start().await, Err(SyncError::WorkerFailed(heard)) if heard == bug),
        "a later start hears the worker's bug"
    );
    assert_eq!(group.bugs.take(), [bug], "the app's bug sink heard it, once");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A command that races the loop's panic hears the bug too: Ben's app
/// pauses the loop as the sink hears the panic, and the pause fails with
/// `WorkerFailed`, never as though the store had closed (E15).
#[tokio::test]
async fn a_command_racing_the_loops_panic_hears_its_bug() {
    type Pausing =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SyncError>> + Send>>;
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    // The pause is sent as the sink hears the bug, and answered later.
    let pausing = std::sync::Arc::new(std::sync::Mutex::new(None::<Pausing>));
    let paused_at_once = std::sync::Arc::new(std::sync::Mutex::new(None));
    let (racing, held, at_once) = (ben_loop.clone(), pausing.clone(), paused_at_once.clone());
    group.bugs.on_next_report(move |_| {
        let mut pause: Pausing = Box::pin(async move { racing.pause().await });
        match futures_util::FutureExt::now_or_never(&mut pause) {
            Some(answer) => *at_once.lock().unwrap() = Some(answer),
            None => *held.lock().unwrap() = Some(pause),
        }
    });
    let before = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "a", "read by a panicking pass").await;
    ana.sync.pass().await.unwrap();
    let mut faults = Faults::none();
    faults.read_panics.insert(ana.history.path(coven_merge::slot(before + 1)));
    ben.storage.set_faults(faults).await;
    ben_loop.sync_now().unwrap();
    let bug = tokio::time::timeout(HANG_GUARD, group.bugs.next()).await.expect("the sink hears it");
    let at_once = paused_at_once.lock().unwrap().take();
    let paused = match at_once {
        Some(answer) => answer,
        None => {
            let pause = pausing.lock().unwrap().take().expect("the pause was sent");
            tokio::time::timeout(HANG_GUARD, pause).await.expect("the pause is answered")
        }
    };
    assert!(matches!(&paused, Err(SyncError::WorkerFailed(heard)) if heard == &bug), "{paused:?}");
    assert!(group.bugs.take().is_empty(), "the sink heard the bug once");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A write the loop makes on its own, here what a retry would do as it
/// plans, panics: no caller waits for the loop, so the bug goes to the
/// app's bug sink, once, and the loop stops as on any failed write of its
/// own (E15).
#[tokio::test]
async fn a_bug_in_the_loops_own_write_reaches_the_sink_once() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    let parked = ben_loop.parked_from_now();
    ben_loop.sync_now().unwrap();
    parked.await;
    ben.database().test_panic_in_next_write("the retry effect's write broke").await.unwrap();
    ben_loop.sync_now().unwrap();
    let bug = tokio::time::timeout(HANG_GUARD, group.bugs.next())
        .await
        .expect("the sink hears the loop's bug");
    assert_eq!(bug.message, "the retry effect's write broke");
    let shown = last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let Some(LastPass::Failed { error: shown, .. }) = shown else {
        panic!("the last pass shows no failure: {shown:?}");
    };
    assert!(shown.contains(&bug.message), "{shown}");
    ben_loop.parked_from_now().await;
    assert!(
        matches!(ben_loop.start().await, Err(SyncError::WorkerFailed(heard)) if heard == bug),
        "a later start hears the loop's bug"
    );
    assert!(group.bugs.take().is_empty(), "the sink heard the bug once");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A loop that ends in a pass that has read a slot, on a panic or on a
/// failure of its own work, shows the failure: once the last pass records
/// it nothing moves, so the state is failed, never syncing (§19.1, E15,
/// IO `failed_worker_shows`).
#[tokio::test]
async fn a_loop_ending_mid_pass_shows_its_failure() {
    let group = Group::new();
    let ana = group.created().await;
    for panic in [true, false] {
        ana.database().record_moved(coven_database::PassMove::Read).await.unwrap();
        assert_eq!(
            coven_sync_base::sync_status(ana.database()).await.unwrap().state,
            SyncState::Syncing(coven_sync_base::SyncActivity::Receiving)
        );
        if panic {
            let bug = coven_foundation::task::Bug::new(
                "the sync loop",
                "a pass broke after reading a slot",
            );
            panicked(&ana.sync, bug).await;
        } else {
            give_up(&ana.sync, SyncError::NoStorage).await;
        }
        let shown = coven_sync_base::sync_status(ana.database()).await.unwrap().state;
        assert!(matches!(shown, SyncState::Failed(_)), "panic {panic}: {shown:?}");
    }
    ana.database().close().await.unwrap();
}

/// The upload worker panics while Ben's loop is in a pass: the loop ends on
/// the halt, the state is failed, and the pass that ends after the halt
/// writes nothing over it, neither its end nor its synced time (E15, IO
/// `halt`).
#[tokio::test]
async fn a_halt_during_a_pass_ends_the_loop_and_the_pass_writes_nothing_after_it() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    at(&group, 100);
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    let synced = coven_sync_base::sync_status(ben.database()).await.unwrap().last_synced;
    let before = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "a", "read by the pass the halt meets").await;
    ana.sync.pass().await.unwrap();
    let (observed, observing) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage
        .hold_next_read(ana.history.path(coven_merge::slot(before + 1)), observed, resumed)
        .await;
    ben_loop.sync_now().unwrap();
    tokio::time::timeout(HANG_GUARD, observing).await.unwrap().unwrap();
    let bug = coven_foundation::task::Bug::new("the upload worker", "the upload of a photo broke");
    ben.waits.sync_halted(bug.clone()).await.unwrap();
    at(&group, 200);
    // The loop takes the halt before it parks again, so this wait for its
    // next park ends as the loop does.
    let parked = ben_loop.parked_from_now();
    resume.send(()).unwrap();
    parked.await;
    let ended = ben_loop.sync_now().expect_err("the loop ends on the halt");
    assert!(matches!(&ended, SyncError::WorkerFailed(heard) if heard == &bug), "{ended:?}");
    let status = coven_sync_base::sync_status(ben.database()).await.unwrap();
    assert!(matches!(status.state, SyncState::Failed(_)), "{:?}", status.state);
    assert_eq!(status.last_synced, synced, "the pass the halt met wrote its end");
    let shown = last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let Some(LastPass::Failed { error, .. }) = shown else {
        panic!("the last pass shows no failure");
    };
    assert!(error.contains(&bug.message), "{error}");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
