use crate::sequence_sync::tests::*;
use crate::*;
use coven_crypto::custody::Keychain;
use coven_database::test_utils::Followed;
use coven_foundation::clock::HANG_GUARD;
use coven_storage::{
    test_utils::{BodyFailure, Faults},
    Storage, StorageFailure,
};
use coven_sync_base::*;
use coven_sync_invites::Invite;

/// E5 and §6.5: an incomplete read is retryable input,
/// never evidence that the slot's bytes cannot apply.
async fn a_slot_read_failure_keeps_its_pass_status_and_retries(
    body: bool,
    failure: StorageFailure,
) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    let before = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "a", "read after retry").await;
    ana.sync.pass().await.unwrap();
    let path = ana.history.path(coven_merge::slot(before + 1));
    let mut faults = Faults::none();
    if body {
        faults.body_failures.insert(path, BodyFailure::Interrupted(1));
    } else {
        faults.read_failures.insert(path, failure);
    }
    ben.storage.set_faults(faults).await;
    let error = ben.sync.pass().await.unwrap_err();
    let shown = super::failed(&ben.sync, error);
    match failure {
        StorageFailure::Network => {
            assert!(matches!(shown, PassFailure::Offline { .. }), "{shown:?}")
        }
        _ => assert!(matches!(shown, PassFailure::Failed { .. }), "{shown:?}"),
    }
    assert_eq!(ben.database().applied_slot().await.unwrap(), before);
    assert!(ben.database().pending::<PendingRecord>().await.unwrap().is_empty());
    ben.storage.set_faults(Faults::none()).await;
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, [("a".into(), "read after retry".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_slot_read_failure_keeps_its_pass_status_and_retries;
    a_slot_read_the_network_failed_reports_offline_and_retries(false, StorageFailure::Network);
    a_refused_slot_read_reports_failed_and_retries(false, StorageFailure::PermissionDenied);
    an_interrupted_slot_body_reports_offline_and_retries(true, StorageFailure::Network);
}

async fn reached(device: &Device, slot: u64) {
    let mut status = device.state.subscribe();
    tokio::time::timeout(
        HANG_GUARD,
        status.wait_for(
            |status| matches!(status, SequenceStatus::Synced { through } if *through >= slot),
        ),
    )
    .await
    .expect("the loop reached the slot")
    .unwrap();
}

#[tokio::test]
async fn an_app_commit_wakes_a_pass_and_a_requested_pass_reads_it_elsewhere() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-loop-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ana_loop.start().await.unwrap();
    ben_loop.start().await.unwrap();
    let next = ana.database.applied_slot().await.unwrap() + 1;
    insert(&ana.database, "a", "woken").await;
    reached(&ana, next).await;
    ben_loop.sync_now().unwrap();
    reached(&ben, next).await;
    assert_eq!(rows(&ben.database).await, [("a".into(), "woken".into())]);
    ana_loop.close().await.unwrap();
    ben_loop.close().await.unwrap();
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// An invite's wait that is already over, waiting for a request, does not
/// keep the loop from running the pass an app write requested.
#[tokio::test]
async fn an_ended_operation_wait_does_not_starve_a_requested_pass() {
    let group = Group::shared();
    let ana = group.created().await;
    invite(&ana).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(5));
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-loop-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    let next = ana.database.applied_slot().await.unwrap() + 1;
    insert(&ana.database, "a", "sent").await;
    reached(&ana, next).await;
    ana_loop.close().await.unwrap();
    ana.database.close().await.unwrap();
}

/// A slot that cannot apply leaves the pass blocked with its cause, and the
/// sync state names what its reason names, here failed (E5, §19.1).
#[tokio::test]
async fn a_damaged_slot_shows_the_loop_blocked_on_it() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    insert(&ana.database, "a", "damaged").await;
    ana.sync.pass().await.unwrap();
    let slot = ana.database.applied_slot().await.unwrap();
    group
        .storage
        .corrupt_byte(&coven_storage::ObjectPath::slot(group.store, slot.try_into().unwrap()), 0)
        .await
        .unwrap();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    let shown = last.wait_for(|last| matches!(last, Some(LastPass::Blocked { .. }))).await;
    let Some(shown) = shown else { unreachable!("waited for a blocked pass") };
    assert!(
        matches!(&shown, LastPass::Blocked { slot: blocked, reason: PendingReason::Refused(_), .. } if blocked.get() == slot),
        "{shown:?}"
    );
    let state = coven_sync_base::sync_status(&ben.database).await.unwrap().state;
    assert_eq!(state, SyncState::Failed(SyncCause::Pass(shown.clone())));
    // The last pass carries the error that blocked the slot.
    let LastPass::Blocked { error: Some(error), .. } = &shown else {
        panic!("the blocking error was dropped: {shown:?}");
    };
    assert!(error.contains("damaged object"), "{error}");
    // The slot's pending record keeps the same text as its cause.
    let records = ben.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    let subject = coven_sync_base::PendingSubject::Slot(coven_merge::slot(slot));
    let record = records.iter().find(|record| record.subject == subject).unwrap();
    assert_eq!(record.cause.as_ref(), Some(error));
    ben_loop.close().await.unwrap();
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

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

/// A local failure that clears by itself, here a keychain refusing to save
/// Ben's keys while he applies a slot, retries on the shared backoff with no
/// app action: no one else calls for the pass again (§6.7, E5).
#[tokio::test]
async fn a_local_failure_retries_the_pass_on_its_own() {
    let mut group = Group::new();
    let ana = group.device(1).await;
    group.custody = Custody::Keychain;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    insert(ana.database(), "a", "applied on retry").await;
    ana.sync.pass().await.unwrap();
    let slot = ana.database().applied_slot().await.unwrap();
    ben.keychain.fail_next_operation();
    let mut last = LastPass::follow(&ben.database);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("sync-loop-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    assert_eq!(
        ben.database().pending::<PendingRecord>().await.unwrap(),
        [PendingRecord::new(
            PendingSubject::Connection,
            PendingReason::Failed(LocalFailure::KeyCustody)
        )]
    );
    // The first retry waits one second, well before the idle pass.
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1));
    reached(&ben, slot).await;
    assert_eq!(rows(ben.database()).await, [("a".into(), "applied on retry".into())]);
    ben_loop.close().await.unwrap();
    assert!(
        matches!(ben_loop.sync_now(), Err(SyncError::NoStorage)),
        "its connection was released"
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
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
    let mut faults = coven_storage::test_utils::Faults::none();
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
    let mut faults = coven_storage::test_utils::Faults::none();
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
            super::panicked(&ana.sync, bug).await;
        } else {
            super::give_up(&ana.sync, SyncError::NoStorage).await;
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

/// Set the group's clock `seconds` after the epoch.
fn at(group: &Group, seconds: u64) {
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds));
}

/// The exported statement returns the row `read` decodes: an app that runs
/// it in a query of its own decodes the status `sync_status` returns, before
/// and after a pass finishes.
#[tokio::test]
async fn the_exported_statement_returns_the_row_read_decodes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let by_statement =
        |sql: coven_database::SqlReadContext<'_>| -> Result<SyncStatus, coven_database::DbError> {
            let (state, last_synced) = sql.query_row(SyncStatus::READ, [], |row| {
                Ok((row.get::<_, SyncState>(0)?, row.get::<_, Option<i64>>(1)?))
            })?;
            SyncStatus::from_columns(state, last_synced)
        };
    let before = ana.database.read(by_statement).await.unwrap();
    assert_eq!(before, sync_status(&ana.database).await.unwrap());
    group.create(&ana).await;
    ana.sync.pass().await.unwrap();
    let after = ana.database.read(by_statement).await.unwrap();
    assert_eq!(after, sync_status(&ana.database).await.unwrap());
}

/// The exported statement lists the rows `list` decodes: an app that runs it
/// in a query of its own decodes the same invites before and after one is
/// made.
#[tokio::test]
async fn the_exported_statement_lists_the_rows_list_decodes() {
    let group = Group::shared();
    let ana = group.created().await;
    let by_statement = |sql: coven_database::SqlReadContext<'_>| {
        Ok::<_, coven_database::DbError>(sql.query(Invite::LIST, [], |row| {
            let data: Vec<u8> = row.get(0)?;
            Ok(Invite::from_columns(&data, OperationId(row.get(1)?)).unwrap())
        })?)
    };
    assert!(ana.database.read(by_statement).await.unwrap().is_empty());
    let made = crate::test_support::group_invites::invite(&ana).await;
    let listed = ana.database.read(by_statement).await.unwrap();
    assert_eq!(listed, [made]);
    assert_eq!(listed, ana.database.read(Invite::list).await.unwrap());
}

/// Follow the sync state through `coven_sync_state`, as an app does.
fn follow(device: &Device) -> Followed<SyncStatus, coven_database::DbError> {
    Followed::new(device.database.subscribe(SyncStatus::live()))
}

/// Wait until the sync status row says the running pass last moved `moved`,
/// as `coven_sync_status.moved` names it.
async fn moved_is(device: &Device, moved: &'static str) {
    let mut row = Followed::<_, coven_database::DbError>::new(
        device.database.subscribe(
            coven_database::test_utils::LiveSql::of("SELECT moved FROM coven_sync_status", |row| {
                row.get::<_, Option<String>>(0)
            })
            .one(),
        ),
    );
    row.wait_for(|row| row.as_deref() == Some(moved)).await;
}

/// Wait for the pass that finishes `seconds` after the epoch.
async fn synced_at(status: &mut Followed<SyncStatus, coven_database::DbError>, seconds: u64) {
    let finished = std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds);
    status.wait_for(|status| status.last_synced == Some(finished)).await;
}

/// No pass starts at the clock's current time: the loop, every wake
/// polled at that time, parks without having sent a request.
async fn no_pass(device: &Device, worker: &SyncLoop) {
    let requests = device.storage.request_count();
    worker.parked_from_now().await;
    assert_eq!(device.storage.request_count(), requests, "a pass ran");
}

/// While an app holds a guard, idle passes come at its interval, the
/// shortest held winning; after the last one drops, every 30 seconds (E5).
#[tokio::test]
async fn idle_passes_come_at_the_shortest_interval_held() {
    use std::time::Duration;
    let group = Group::new();
    let ana = group.created().await;
    let mut status = follow(&ana);
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-often-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    synced_at(&mut status, 0).await;
    let every_ten = ana.state.sync_often(Duration::from_secs(10));
    let every_five = ana.state.sync_often(Duration::from_secs(5));
    at(&group, 5);
    synced_at(&mut status, 5).await;
    at(&group, 10);
    synced_at(&mut status, 10).await;
    // The ten-second guard still holds: the next pass is 10 s after the last.
    drop(every_five);
    at(&group, 15);
    no_pass(&ana, &ana_loop).await;
    at(&group, 20);
    synced_at(&mut status, 20).await;
    drop(every_ten);
    at(&group, 49);
    no_pass(&ana, &ana_loop).await;
    at(&group, 50);
    synced_at(&mut status, 50).await;
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// A guard taken well after the last pass runs one at once, since its
/// interval has passed; one taken during a provider cooldown, such as a
/// provider's Retry-After arms, waits for the cooldown to end (E5).
#[tokio::test]
async fn a_held_interval_honors_the_provider_cooldown() {
    use std::time::Duration;
    let group = Group::new();
    let ana = group.created().await;
    let mut status = follow(&ana);
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-often-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    synced_at(&mut status, 0).await;
    at(&group, 20);
    let often = ana.state.sync_often(Duration::from_secs(5));
    synced_at(&mut status, 20).await;
    coven_storage::Cooldown::record(ana.waits.as_ref(), Duration::from_secs(60)).await.unwrap();
    at(&group, 25);
    no_pass(&ana, &ana_loop).await;
    at(&group, 80);
    synced_at(&mut status, 80).await;
    drop(often);
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// Idle passes that find nothing never show syncing: the state stays synced
/// through each, and only the last synced time moves (§19.1).
#[tokio::test]
async fn idle_passes_keep_the_state_synced() {
    let group = Group::new();
    let ana = group.created().await;
    let mut status = follow(&ana);
    let mut seen = vec![status.next().await];
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("idle-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    for seconds in [0, 30, 60] {
        at(&group, seconds);
        let finished = std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds);
        while seen.last().expect("a value").last_synced != Some(finished) {
            seen.push(status.next().await);
        }
    }
    assert!(seen.iter().all(|status| status.state == SyncState::Synced), "{seen:?}");
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// A pass shows syncing, receiving, once it reads a slot it hadn't, until it
/// ends; one that claims a slot for a write shows syncing, sending, while it
/// sends it, and the row names which it moved last (§19.1).
#[tokio::test]
async fn a_pass_moving_a_slot_shows_syncing_until_it_ends() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ben.sync.pass().await.unwrap();
    insert(ana.database(), "a", "read").await;
    ana.sync.pass().await.unwrap();
    let end = ana.database().applied_slot().await.unwrap() + 1;
    let (observed, observing) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_read(ben.history.path(coven_merge::slot(end)), observed, resumed).await;
    let mut status = follow(&ben);
    assert_eq!(status.next().await.state, SyncState::Synced);
    let (ben_codes, _) = codes(&ben, Keychain::in_memory("moving-ben").unwrap());
    let ben_loop = SyncLoop::new(ben.sync.clone(), ben_codes);
    ben_loop.start().await.unwrap();
    observing.await.unwrap();
    status
        .wait_for(|status| {
            status.state == SyncState::Syncing(coven_sync_base::SyncActivity::Receiving)
        })
        .await;
    moved_is(&ben, "read").await;
    resume.send(()).unwrap();
    status.wait_for(|status| status.state == SyncState::Synced).await;
    assert_eq!(rows(ben.database()).await, [("a".into(), "read".into())]);
    let (started, starting) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, resumed)
        .await;
    insert(ben.database(), "b", "sent").await;
    starting.await.unwrap();
    status
        .wait_for(|status| {
            status.state == SyncState::Syncing(coven_sync_base::SyncActivity::Sending)
        })
        .await;
    moved_is(&ben, "claimed").await;
    resume.send(()).unwrap();
    status.wait_for(|status| status.state == SyncState::Synced).await;
    ben_loop.close().await.unwrap();
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A write committed while offline turns offline into offline with unsent
/// changes in its own transaction, with no pass (§19.1).
#[tokio::test]
async fn a_write_while_offline_shows_unsent_changes_with_no_pass() {
    use coven_storage::{test_utils::Faults, StorageFailure};
    let group = Group::new();
    let ana = group.created().await;
    let end = ana.database().applied_slot().await.unwrap() + 1;
    let mut faults = Faults::none();
    faults.read_failures.insert(ana.history.path(coven_merge::slot(end)), StorageFailure::Network);
    ana.storage.set_faults(faults).await;
    let mut status = follow(&ana);
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("offline-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    let offline = status.wait_for(|status| matches!(status.state, SyncState::Offline(_))).await;
    assert_eq!(offline.last_synced, None, "no pass reached the end");
    let requests = ana.storage.request_count();
    insert(ana.database(), "a", "unsent").await;
    let unsent = status
        .wait_for(|status| matches!(status.state, SyncState::OfflineWithUnsentChanges(_)))
        .await;
    let SyncState::OfflineWithUnsentChanges(SyncCause::Pass(LastPass::Offline { .. })) =
        unsent.state
    else {
        panic!("offline names the pass: {unsent:?}");
    };
    ana_loop.parked_from_now().await;
    assert_eq!(ana.storage.request_count(), requests, "no pass ran for the write");
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// A sync pass is owed from the request for one, or the commit of a write
/// to send, until the loop has run it, and no longer while the loop waits
/// out a backoff (E4).
#[tokio::test]
async fn a_pass_is_owed_from_its_request_until_it_has_run() {
    let group = Group::new();
    let ana = group.created().await;
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("owed-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    assert!(!ana.state.pass_owed(), "a stopped loop owes no pass");
    ana_loop.start().await.unwrap();
    assert!(ana.state.pass_owed(), "the start's pass is owed at once");
    ana_loop.parked_from_now().await;
    assert!(!ana.state.pass_owed(), "the pass has run");
    insert(ana.database(), "a", "owed").await;
    assert!(ana.state.pass_owed(), "a committed write owes a pass at once");
    ana_loop.parked_from_now().await;
    assert!(!ana.state.pass_owed(), "the write's pass has run");
    ana_loop.sync_now().unwrap();
    assert!(ana.state.pass_owed(), "a requested pass is owed at once");
    ana_loop.parked_from_now().await;
    assert!(!ana.state.pass_owed(), "the requested pass has run");
    ana.state.request_pass();
    assert!(ana.state.pass_owed(), "a pass asked of the loop by a write is owed at once");
    ana_loop.parked_from_now().await;
    assert!(!ana.state.pass_owed(), "the asked pass has run");
    ana_loop.close().await.unwrap();
    assert!(!ana.state.pass_owed(), "a closed loop owes no pass");
    assert!(ana_loop.sync_now().is_err(), "a closed loop takes no request");
    assert!(!ana.state.pass_owed(), "a request a closed loop refused is not owed");
    ana.database().close().await.unwrap();
}

/// A pass that fails offline waits out its backoff, and a pass waiting is
/// not owed (E4).
#[tokio::test]
async fn a_pass_held_by_a_backoff_is_not_owed() {
    use coven_storage::{test_utils::Faults, StorageFailure};
    let group = Group::new();
    let ana = group.created().await;
    let end = ana.database().applied_slot().await.unwrap() + 1;
    let mut faults = Faults::none();
    faults.read_failures.insert(ana.history.path(coven_merge::slot(end)), StorageFailure::Network);
    ana.storage.set_faults(faults).await;
    let mut status = follow(&ana);
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("owed-offline-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    status.wait_for(|status| matches!(status.state, SyncState::Offline(_))).await;
    ana_loop.parked_from_now().await;
    assert!(!ana.state.pass_owed(), "the retry waits out its backoff");
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// §5.4, §12.1, §19.1: Ben's new phone opens before Carol's Gifts copy lands
/// and stops at Carol's Gifts write, whose key it has no copy of. Its state is
/// waiting to sync on that key, naming the Gifts audience and the key the
/// slot's record names.
#[tokio::test]
async fn a_slot_waiting_on_a_circle_key_reads_as_a_key_wait() {
    use coven_format::admin::StoreChange;
    use coven_merge::Audience;
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.invites().create_circle("Gifts".into()).await.unwrap();
    carol
        .sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    pin(carol.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
    carol.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.invites()
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();
    let phone = group.newcomer(replacement, group.storage.for_device()).await;
    let mut status = follow(&phone);
    let (phone_codes, _) = codes(&phone, Keychain::in_memory("key-wait-phone").unwrap());
    let phone_loop = SyncLoop::new(phone.sync.clone(), phone_codes);
    phone_loop.start().await.unwrap();
    let waiting = status
        .wait_for(|status| {
            matches!(&status.state, SyncState::WaitingToSync(SyncWait::KeyCopy { .. }))
        })
        .await;
    let SyncState::WaitingToSync(SyncWait::KeyCopy { audience, key, holders }) = waiting.state
    else {
        unreachable!("waited for a key wait")
    };
    assert_eq!(audience, Audience::Circle(gifts));
    assert_eq!(
        holders.iter().map(|holder| holder.member).collect::<Vec<_>>(),
        [carol.identity.member()]
    );
    let named = phone
        .database()
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .into_iter()
        .find_map(|record| match record.reason {
            PendingReason::KeyUnavailable { key, .. } => Some(key),
            _ => None,
        })
        .expect("the stuck slot's record names the key");
    assert_eq!(key, named);
    phone_loop.close().await.unwrap();
    for device in [&ana, &ben, &carol, &phone] {
        device.database().close().await.unwrap();
    }
}

/// A raise a pass resumes fails, before it claims a slot or with its claim
/// open. The pass finishes and ends on coven's own failed operation, with the
/// cause its record keeps, and a raise that met full storage retries by
/// itself (E5, §6.7).
async fn a_resumed_raise_that_fails_is_the_last_passes_operation(claimed: bool) {
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.created().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let number = ana.database().reserve_snapshot_number().await.unwrap().get() + 1;
    let raise = ana
        .sync
        .operations()
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: coven_merge::Audience::Store,
                purpose: coven_format::sequence::Purpose::Raise(2),
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    let path = if claimed {
        // The migration's marker takes the next slot, and the raise's
        // announcement the one after it.
        ana.history.path(coven_merge::slot(ana.database().applied_slot().await.unwrap() + 2))
    } else {
        let body = coven_format::admin::SnapshotId {
            audience: coven_merge::Audience::Store,
            device: ana.device_id(),
            number,
        };
        coven_sync_objects::snapshot_object::path(group.store, &body).unwrap()
    };
    ana.storage
        .set_faults(Faults {
            create_failures: [(path, (StorageFailure::QuotaExceeded, 507))].into(),
            ..Faults::none()
        })
        .await;
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-loop-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    ana_loop.start().await.unwrap();
    let answer = tokio::time::timeout(HANG_GUARD, async {
        ana.waits.retry_requested().await.unwrap().await
    })
    .await
    .unwrap();
    let RetryOutcome::Failed(PassFailure::Failed { error: SyncFailure::Operation(record) }) =
        &answer
    else {
        panic!("the pass ended on no operation: {answer:?}");
    };
    assert_eq!(
        record.subject,
        PendingSubject::Operation { id: raise, kind: OperationKind::SchemaChange }
    );
    assert!(record.cause.is_some(), "{record:?}");
    assert_eq!(record.retry(), Retry::Automatic);
    assert_eq!(ana.database().current_claim().await.unwrap().is_some(), claimed);
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_resumed_raise_that_fails_is_the_last_passes_operation;
    a_resumed_raise_refused_its_upload_is_the_last_passes_operation(false);
    a_resumed_raise_with_its_claim_open_is_the_last_passes_operation(true);
}

/// How many sequence operations `device`'s journal holds.
async fn sequence_operations(device: &Device) -> usize {
    let records = device.database().operations().await.unwrap();
    records.iter().filter(|record| record.kind == coven_database::operation_kind::SEQUENCE).count()
}

/// Ana's phone holding her keys in its keychain, with a store snapshot old
/// enough for a floor to name it.
async fn with_a_floor_due() -> (Group, Device) {
    let mut group = Group::new();
    group.custody = Custody::Keychain;
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(ana.database(), "a", "kept by the snapshot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + GRACE + std::time::Duration::from_secs(1));
    (group, ana)
}

/// Run a pass that captures a floor and leaves it unsigned, and return the
/// journaled capture. Another copy's bytes take the paths of the next floor
/// bodies, so the pass burns the number of the floor it captures and journals
/// the capture again. The floor's snapshots take some of these numbers first.
async fn leave_a_floor_captured(group: &Group, ana: &Device) -> Vec<u8> {
    let next = ana.database().reserve_snapshot_number().await.unwrap().get() + 1;
    for number in next..next + 3 {
        let taken = coven_storage::ObjectPath::floor_body(
            group.store,
            ana.device_id(),
            number.try_into().unwrap(),
        );
        group.storage.plant(&taken, b"another copy's floor body").await.unwrap();
    }
    ana.sync.pass().await.unwrap();
    let floor = coven_storage::ObjectPath::floor(group.store);
    assert!(ana.storage.status(&floor).await.unwrap().is_none());
    captured_floor(ana).await.expect("a capture waits for the next pass")
}

/// The floor capture that `device`'s journal holds, if it holds one.
async fn captured_floor(device: &Device) -> Option<Vec<u8>> {
    let records = device.database().operations().await.unwrap();
    records.into_iter().map(|record| record.data).find(|data| data.starts_with(br#"{"Capture""#))
}

/// The replacement's entry lands and installing its pair fails: the pass
/// starts no work, and captures and writes no floor with the pair the entry
/// retired. A later pass installs the new one, and devices accept the floor
/// written after that (§12.3, §16.4).
async fn a_pass_whose_install_fails_signs_nothing_with_the_retired_pair(captured_before: bool) {
    let (group, ana) = with_a_floor_due().await;
    let captured = match captured_before {
        true => Some(leave_a_floor_captured(&group, &ana).await),
        false => None,
    };
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let slot = ana.history.path(coven_merge::slot(next));
    ana.storage
        .set_faults(Faults {
            create_failures: [(slot, (StorageFailure::Network, 500))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.sync.keys().replace_member_keys().await.is_err());
    ana.storage.set_faults(Faults::none()).await;
    let old = ana.member.read().unwrap().unwrap().keys().public_keys();
    group.clock.set(std::time::UNIX_EPOCH + GRACE + std::time::Duration::from_secs(60));
    // The fourth keychain call of this pass saves the new pair.
    ana.keychain.fail_operations_after(&[3]);
    ana.sync.pass().await.unwrap();
    let state = ana.database().store_state().await.unwrap();
    assert_ne!(state.members[&ana.identity.member()].keys, old, "the entry landed");
    assert_eq!(ana.member.read().unwrap().unwrap().keys().public_keys(), old);
    assert_eq!(sequence_operations(&ana).await, 0);
    assert_eq!(captured_floor(&ana).await, captured);
    let floor = coven_storage::ObjectPath::floor(group.store);
    assert!(ana.storage.status(&floor).await.unwrap().is_none());

    let bound = ana.database().applied_slot().await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + GRACE * 2);
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    assert_ne!(ana.member.read().unwrap().unwrap().keys().public_keys(), old);
    let written = ana.stored_floor().await;
    assert!(written.header.at >= bound, "{:?}", written.header);
    written.authenticate(&ana.history().await).unwrap();
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_pass_whose_install_fails_signs_nothing_with_the_retired_pair;
    a_pass_whose_install_fails_proposes_no_floor(false);
    a_pass_whose_install_fails_captures_no_journaled_floor(true);
}

/// A floor captured before a replacement binds, and not yet signed, is not
/// signed with the new pair for its old slot: a later pass proposes the floor
/// again, and devices accept it (§12.3, §16.4).
#[tokio::test]
async fn a_floor_captured_before_a_replacement_is_proposed_again() {
    let (group, ana) = with_a_floor_due().await;
    leave_a_floor_captured(&group, &ana).await;

    ana.sync.keys().replace_member_keys().await.unwrap();
    let bound = ana.database().applied_slot().await.unwrap();
    for _ in 0..3 {
        ana.sync.pass().await.unwrap();
    }
    let written = ana.stored_floor().await;
    assert!(written.header.at >= bound, "{:?}", written.header);
    written.authenticate(&ana.history().await).unwrap();
    ana.database().close().await.unwrap();
}

/// An operation whose wait ended while another's claim is open doesn't wake
/// the loop again and again (§6.7).
#[tokio::test]
async fn an_ended_wait_behind_an_open_claim_wakes_no_further_pass() {
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = Group::new();
    let ana = group.created().await;
    let number = ana.database().reserve_snapshot_number().await.unwrap().get() + 1;
    ana.sync
        .operations()
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: coven_merge::Audience::Store,
                purpose: coven_format::sequence::Purpose::Ordinary,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    ana.sync
        .operations()
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    let body = coven_format::admin::SnapshotId {
        audience: coven_merge::Audience::Store,
        device: ana.device_id(),
        number,
    };
    let body = coven_sync_objects::snapshot_object::path(group.store, &body).unwrap();
    let slot =
        ana.history.path(coven_merge::slot(ana.database().applied_slot().await.unwrap() + 1));
    // The snapshot's upload retries by itself; the app's rename, refused for
    // want of space too, keeps its claim open until the app acts.
    let refused = (StorageFailure::QuotaExceeded, 507);
    ana.storage
        .set_faults(Faults {
            create_failures: [(body, refused), (slot, refused)].into(),
            ..Faults::none()
        })
        .await;
    ana.sync.pass().await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    let (ana_codes, _) = codes(&ana, Keychain::in_memory("sync-loop-ana").unwrap());
    let ana_loop = SyncLoop::new(ana.sync.clone(), ana_codes);
    let mut last = LastPass::follow(&ana.database);
    ana_loop.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    // Starting asks for the passes the journaled writes owe: they have run
    // once the loop parks, which a loop woken again and again never does.
    ana_loop.parked_from_now().await;
    no_pass(&ana, &ana_loop).await;
    ana_loop.close().await.unwrap();
    ana.database().close().await.unwrap();
}
