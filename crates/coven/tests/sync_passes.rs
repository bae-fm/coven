//! Wakes coalesce: a local write racing a pass retains one more pass, the
//! pass's own bookkeeping retains none, and a stopped or closed loop runs
//! nothing (§6.7). File uploads run beside passes, sharing
//! their connection's lifetime and cooldown.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_sync::PendingRecord;

use coven_database::test_utils::Followed;
use coven_foundation::clock::HANG_GUARD;
use coven_storage::{
    test_utils::{Faults, KeyRefusal, MemoryRequest},
    ObjectPrefix, Storage, StorageCredentials, StorageFailure,
};
use std::time::Duration;

/// Each pass reads forward to a missing slot, then reads the floor (§6.1
/// and §6.2). A claim's own floor read follows its create instead.
fn passes(device: &Device) -> usize {
    let floor = coven_storage::ObjectPath::floor(device.store);
    device
        .storage
        .request_trace()
        .windows(2)
        .filter(|pair| {
            matches!(&pair[0], MemoryRequest::Read(path, None) if path.slot_number().is_some())
                && matches!(&pair[1], MemoryRequest::Read(path, None) if *path == floor)
        })
        .count()
}

/// A copy of a network of one device with its uploads paused and a photo of
/// 2 KiB waiting in its queue, which the test process makes once.
async fn paused_photo() -> (Network, FileId) {
    static MADE: MadeNetwork<FileId> = MadeNetwork::new();
    let make = || async {
        let network = file_network().await;
        let handle = &network.devices[0].handle;
        handle.set_uploads_paused(true).await.unwrap();
        let photo = attach(handle, "photo", vec![3; 2048]).await;
        network.sync(0).await;
        (network, photo)
    };
    MADE.copy(make).await
}

async fn insert(handle: &CovenHandle, id: &str) {
    let id = id.to_owned();
    handle
        .write(move |sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES(?1,?1,1)", [&id])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_write_racing_a_pass_retains_one_pass_and_own_commits_retain_none() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    let before = passes(device);
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, holding) = tokio::sync::oneshot::channel();
    device.storage.hold_next_creation(ObjectPrefix::all(device.store), started, holding).await;
    insert(&device.handle, "first").await;
    held.await.unwrap();
    // Two writes commit while the pass is claiming a slot for the first.
    insert(&device.handle, "second").await;
    insert(&device.handle, "third").await;
    resume.send(()).unwrap();
    wait_for_sent(&device.handle).await;
    // The racing writes retain one more pass, which claims their slot.
    let counted = || passes(device).saturating_sub(before);
    let mut requests = device.storage.subscribe_requests();
    tokio::time::timeout(HANG_GUARD, async {
        while counted() < 2 {
            requests.changed().await.expect("the provider is kept");
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the retained pass never ran: {} passes", counted()));
    // The retained pass claimed a slot, so the state shows synced again
    // only once it ends.
    let mut status = device.handle.test_sync_status();
    status.wait_for(|s| s.state == SyncState::Synced).await;
    // Applying its own slots schedules nothing more: no third pass follows
    // the retained one.
    device.handle.test_parked().await;
    assert_eq!(counted(), 2);
    network.close().await;
}

#[tokio::test]
async fn a_stopped_loop_runs_no_pass_until_started() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    device.stop_sync().await;
    let before = passes(device);
    insert(&device.handle, "while stopped").await;
    device.handle.sync_now();
    device.handle.test_parked().await;
    assert_eq!(passes(device), before);
    device.handle.start_sync().await.unwrap();
    wait_for_sent(&device.handle).await;
    assert_eq!(passes(device) - before, 1);
    // Closing a store whose loop is stopped sends nothing: a write committed
    // after stopping stays unsent.
    device.stop_sync().await;
    insert(&device.handle, "after stopping").await;
    let storage = device.storage.clone();
    let requests = storage.request_trace().len();
    network.close().await;
    assert_eq!(storage.request_trace().len(), requests);
}

/// Opening a store whose storage is set up does not start its sync loop:
/// no pass runs, whatever wakes it, until `start_sync` (E1).
#[tokio::test]
async fn a_reopened_store_runs_no_pass_until_started() {
    let mut network = Network::new(1).await;
    let device = network.devices.remove(0);
    device.handle.close().await.unwrap();
    let handle = network.reopen(&device).open(device.store, |_| ()).await.unwrap();
    insert(&handle, "after reopening").await;
    handle.sync_now();
    handle.test_parked().await;
    let requests = device.storage.request_trace().len();
    for _ in 0..3 {
        handle.sync_now();
    }
    handle.test_parked().await;
    assert_eq!(device.storage.request_trace().len(), requests, "a pass ran before start_sync");
    handle.start_sync().await.unwrap();
    wait_for_sent(&handle).await;
    assert!(device.storage.request_trace().len() > requests);
    handle.close().await.unwrap();
    network.close().await;
}

/// The sync loop waits for a provider cooldown; requests made meanwhile
/// coalesce into the pass that follows it (§6.7).
#[tokio::test]
async fn a_retry_after_holds_passes_and_sync_now_coalesces() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    let mut last = device.handle.test_last_pass();
    device
        .storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::RateLimited,
            retry_after: Some(200),
            ..Faults::none()
        })
        .await;
    device.handle.sync_now();
    last.wait_for(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let requests = device.storage.request_trace().len();
    let before = passes(device);
    for _ in 0..3 {
        device.handle.sync_now();
    }
    device.handle.test_parked().await;
    assert_eq!(
        device.storage.request_trace().len(),
        requests,
        "a pass ran inside the provider cooldown"
    );
    network.clock.set(network.clock.now() + Duration::from_secs(200));
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    // The three requests ran one pass once the cooldown ended.
    device.handle.test_parked().await;
    assert_eq!(passes(device) - before, 1);
    network.close().await;
}

/// Creates under the store's file folder this device has sent, held or not.
fn file_creates(device: &Device) -> usize {
    let files = ObjectPrefix::files(device.store);
    device
        .storage
        .request_trace()
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Create(path) if files.contains(path)))
        .count()
}

/// Slots this device has claimed, each carrying the writes one pass sent.
fn slot_creates(device: &Device) -> usize {
    device
        .storage
        .request_trace()
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Create(path) if path.slot_number().is_some()))
        .count()
}

/// A pass neither waits for an upload in flight nor sends file bytes. Once the
/// file is stored, the write naming it in its row goes out in a later pass of
/// its own (§6.6).
#[tokio::test]
async fn a_held_file_upload_delays_no_pass_and_a_later_pass_sends_its_completion() {
    let network = file_network().await;
    let device = &network.devices[0];
    let creates = file_creates(device);
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, holding) = tokio::sync::oneshot::channel();
    device.storage.hold_next_creation(ObjectPrefix::files(device.store), started, holding).await;
    let photo = attach(&device.handle, "photo", vec![7; 2048]).await;
    held.await.unwrap();
    // A later write claims its slot while the file's create waits.
    insert(&device.handle, "later").await;
    network.sync(0).await;
    wait_for_sent(&device.handle).await;
    assert_eq!(file_creates(device), creates + 1, "a pass sent file bytes");
    assert!(!file_stored(device, photo).await);
    let slots = slot_creates(device);
    resume.send(()).unwrap();
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    wait_for_sent(&device.handle).await;
    assert_eq!(slot_creates(device), slots + 1, "one pass sent the write naming the stored file");
    network.close().await;
}

/// Stopping finishes the transfer in flight (E5). While stopped nothing is
/// sent; restarting resumes the queue after the new connection's catch-up.
#[tokio::test]
async fn stopping_finishes_a_held_file_upload_and_restarting_resumes_the_queue() {
    let network = file_network().await;
    let device = &network.devices[0];
    let creates = file_creates(device);
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, holding) = tokio::sync::oneshot::channel();
    device.storage.hold_next_creation(ObjectPrefix::files(device.store), started, holding).await;
    let first = attach(&device.handle, "first", vec![1; 2048]).await;
    held.await.unwrap();
    let stopping = stopping(&device.handle);
    // Stopping's first write says sync isn't running; then it waits.
    device.handle.test_retry_effect().wait_for(|effect| *effect == RetryEffect::NotSyncing).await;
    // Stopping has not cut the upload in flight: it is still being sent,
    // and stopping waits for it.
    assert_eq!(
        device
            .handle
            .uploads()
            .await
            .unwrap()
            .files
            .iter()
            .map(|file| file.phase.clone())
            .collect::<Vec<_>>(),
        [UploadPhase::Uploading]
    );
    assert!(!stopping.is_finished());
    resume.send(()).unwrap();
    // The release waits for the upload, then drops the provider's client.
    stopping.await.unwrap().unwrap();
    device.connector.clients.released().await;
    assert!(file_stored(device, first).await);
    let second = attach(&device.handle, "second", vec![2; 2048]).await;
    // Stopped, the store has no connection to send it on.
    device.handle.test_parked().await;
    assert_eq!(file_creates(device), creates + 1, "a stopped connection sent a file");
    device.handle.start_sync().await.unwrap();
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, second).await);
    network.close().await;
}

/// An upload's Retry-After holds every worker of the connection, the sync
/// loop included; both continue once it ends (§6.7).
#[tokio::test]
async fn an_uploads_retry_after_holds_the_next_pass() {
    let (network, photo) = paused_photo().await;
    let device = &network.devices[0];
    device
        .storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::RateLimited,
            retry_after: Some(200),
            ..Faults::none()
        })
        .await;
    let mut pending = subscribe_records(&device.handle);
    device.handle.set_uploads_paused(false).await.unwrap();
    // The upload's 429 is its file's record.
    tokio::time::timeout(HANG_GUARD, async {
        while !pending.next_inline().await.expect("the live query answers").unwrap().iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && matches!(record.reason, PendingReason::Storage { failure, .. } if failure == StorageFailure::RateLimited)
        }) {}
    })
    .await
    .unwrap();
    let requests = device.storage.request_trace().len();
    device.handle.sync_now();
    device.handle.test_parked().await;
    assert_eq!(
        device.storage.request_trace().len(),
        requests,
        "a pass ran inside the upload's provider cooldown"
    );
    network.clock.set(network.clock.now() + Duration::from_secs(200));
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    network.close().await;
}

/// One bad photo while the rest syncs leaves the last pass `Synced`, and the
/// state: a photo is a trailing file, so its upload's pending record, which
/// names storage full, fails the photo's phase and no state (E5, §19.1). A
/// provider's refusal of one subject does not fail the pass.
#[tokio::test]
async fn a_refused_file_upload_leaves_the_pass_synced_with_its_pending_record() {
    let (network, photo) = paused_photo().await;
    let device = &network.devices[0];
    let path = upload_path(device, photo).await;
    let mut faults = Faults::none();
    faults.create_failures.insert(path, (StorageFailure::QuotaExceeded, 507));
    device.storage.set_faults(faults).await;
    let refused = |records: &[PendingRecord]| {
        records.iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && matches!(record.reason, PendingReason::Storage { failure, .. } if failure == StorageFailure::QuotaExceeded)
        })
    };
    let mut pending = subscribe_records(&device.handle);
    device.handle.set_uploads_paused(false).await.unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        while !refused(&pending.next_inline().await.expect("the live query answers").unwrap()) {}
    })
    .await
    .unwrap();
    // The fixed clock moves, so the pass's end moves the last synced time.
    // The move also ends the refused upload's first backoff, a second, and
    // its retry is refused again.
    network.move_clock(Duration::from_secs(1));
    let after = network.clock.now();
    let mut status = device.handle.test_sync_status();
    insert(&device.handle, "the rest").await;
    let settled = status.wait_for(|s| s.last_synced >= Some(after)).await;
    assert_eq!(device.handle.test_last_pass().latest().await, Some(LastPass::Synced));
    assert_eq!(settled.state, SyncState::Synced);
    let phases: Vec<_> =
        device.handle.uploads().await.unwrap().files.into_iter().map(|file| file.phase).collect();
    assert!(
        matches!(phases.as_slice(), [UploadPhase::Failed(record)] if refused(std::slice::from_ref(record))),
        "{phases:?}"
    );
    wait_for_sent(&device.handle).await;
    assert!(refused(&device.handle.pending().await.unwrap()));
    let retry = upload_wait(&device.handle, photo, |wait| wait.failures == 2).await;
    device.storage.set_faults(Faults::none()).await;
    network.end_wait(retry);
    wait_for_empty_queue(&device.handle).await;
    assert!(!refused(&device.handle.pending().await.unwrap()));
    network.assert_moved_only_by_the_test();
    network.close().await;
}

/// Remove device 1's member, with the provider refusing the store-key
/// rotation that removal requires as `failure`; returns the rotation's path.
async fn refuse_rotation(
    network: &Network,
    failure: StorageFailure,
    status: u16,
) -> coven_storage::ObjectPath {
    let owner = &network.devices[0];
    network.devices[1].handle.stop_sync().await.unwrap();
    let members = owner.handle.members().await.unwrap();
    let removed = members.iter().find(|m| !m.is_self).unwrap().id;
    network.sync(0).await;
    // The removal claims the next slot; the store-key copy of the rotation
    // it requires follows.
    let rotation = coven_storage::ObjectPath::slot(
        owner.store,
        (owner.handle.applied_slot().await + 2).try_into().unwrap(),
    );
    let mut faults = Faults::none();
    faults.create_failures.insert(rotation.clone(), (failure, status));
    owner.storage.set_faults(faults).await;
    owner.handle.remove_member(&removed).await.unwrap();
    rotation
}

/// Waits until the last pass reports the failing rotation.
async fn rotation_failed(last: &mut Followed<Option<LastPass>, DbError>) {
    last.wait_for(|last| {
        matches!(last, Some(LastPass::Failed { failure: StatusFailure::Operation(record), .. })
            if matches!(record.subject, PendingSubject::Operation { kind: OperationKind::RotateKey, .. }))
    })
    .await;
}

/// Coven's own rotation that the provider refuses for want of space is
/// never shown as `Synced`: the pass reports it while it retries itself, and
/// the last pass turns `Synced` once a retry succeeds, with no app call (E5).
#[tokio::test]
async fn a_refused_rotation_is_reported_until_it_retries_itself() {
    let network = Network::new(2).await;
    let owner = &network.devices[0];
    let rotation = refuse_rotation(&network, StorageFailure::QuotaExceeded, 507).await;
    let mut last = owner.handle.test_last_pass();
    owner.handle.sync_now();
    rotation_failed(&mut last).await;
    owner.storage.set_faults(Faults::none()).await;
    // The first retry waits a second.
    network.clock.set(network.clock.now() + Duration::from_secs(1));
    owner.handle.sync_now();
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    assert!(owner.storage.status(&rotation).await.unwrap().is_some());
    assert!(!owner.handle.pending().await.unwrap().iter().any(|record| matches!(
        record.subject,
        PendingSubject::Operation { kind: OperationKind::RotateKey, .. }
    )));
    network.close().await;
}

/// A pass that storage refuses for want of space retries under the backoff,
/// so sync goes on once there is space, with no app call (§6.7).
#[tokio::test]
async fn a_pass_refused_for_want_of_space_retries_itself() {
    let network = Network::new(1).await;
    let owner = &network.devices[0];
    let slot = coven_storage::ObjectPath::slot(
        owner.store,
        (owner.handle.applied_slot().await + 1).try_into().unwrap(),
    );
    let mut faults = Faults::none();
    faults.create_failures.insert(slot, (StorageFailure::QuotaExceeded, 507));
    owner.storage.set_faults(faults).await;
    let mut last = owner.handle.test_last_pass();
    insert(&owner.handle, "written while full").await;
    last.wait_for(|last| storage_failure(last) == Some(StorageFailure::QuotaExceeded)).await;
    owner.storage.set_faults(Faults::none()).await;
    // The first retry waits a second.
    network.move_clock(Duration::from_secs(1));
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    network.close().await;
}

/// A sign-in that iCloud refuses holds every pass until the account changes,
/// as the person signs in again in the device's settings: coven hears that and
/// connects again, with no app call (§6.7).
#[tokio::test]
async fn an_icloud_account_change_syncs_again_after_a_refused_sign_in() {
    let network = Network::with_schema(CloudProvider::CloudKit, vec![], vec![]).await;
    let owner = &network.devices[0];
    let floor = coven_storage::ObjectPath::floor(owner.store);
    let mut faults = Faults::none();
    faults.read_failures.insert(floor, StorageFailure::Authentication);
    owner.storage.set_faults(faults).await;
    let mut last = owner.handle.test_last_pass();
    owner.handle.sync_now();
    last.wait_for(|last| storage_failure(last) == Some(StorageFailure::Authentication)).await;
    owner.storage.set_faults(Faults::none()).await;
    // Time ends no wait for a person.
    let before = passes(owner);
    network.move_clock(Duration::from_secs(600));
    owner.handle.test_parked().await;
    assert_eq!(passes(owner), before);
    owner.storage.change_account();
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    network.close().await;
}

/// An upload that a refused iCloud sign-in holds goes once the account
/// changes, on the connection coven then makes (§17.9).
#[tokio::test]
async fn an_icloud_account_change_uploads_the_file_a_refused_sign_in_held() {
    let (tables, migrations) = file_schema();
    let network = Network::with_schema(CloudProvider::CloudKit, tables, migrations).await;
    let device = &network.devices[0];
    let mut faults = Faults::none();
    faults.refuse_file_uploads = 1;
    faults.failure = StorageFailure::Authentication;
    faults.response = Some(401);
    device.storage.set_faults(faults).await;
    let mut records = subscribe_records(&device.handle);
    let photo = attach(&device.handle, "photo", vec![7; 2048]).await;
    tokio::time::timeout(HANG_GUARD, async {
        while !records.next_inline().await.unwrap().unwrap().iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && record.retry() == Retry::AppAction
        }) {}
    })
    .await
    .unwrap();
    device.storage.change_account();
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    network.close().await;
}

/// A rotation the provider refuses outright never clears: sync stops, the
/// last pass stays `Failed` with its record, the state shows it failed, and
/// no later pass runs (E5).
#[tokio::test]
async fn a_rotation_refused_outright_stalls_sync() {
    let network = Network::new(2).await;
    let owner = &network.devices[0];
    refuse_rotation(&network, StorageFailure::Refused, 400).await;
    let mut last = owner.handle.test_last_pass();
    owner.handle.sync_now();
    rotation_failed(&mut last).await;
    let before = passes(owner);
    owner.handle.sync_now();
    insert(&owner.handle, "after the stall").await;
    owner.handle.test_parked().await;
    assert_eq!(passes(owner), before);
    assert!(matches!(
        owner.handle.test_last_pass().latest().await,
        Some(LastPass::Failed { failure: StatusFailure::Operation(record), .. }) if record.retry() == Retry::Never
    ));
    assert!(matches!(
        owner.handle.test_sync_status().latest().await.state,
        SyncState::Failed(SyncCause::Pass(LastPass::Failed { .. }))
    ));
    network.close().await;
}

/// The failing request's storage failure, for either failed last pass.
fn storage_failure(last: &Option<LastPass>) -> Option<StorageFailure> {
    match last {
        Some(
            LastPass::Offline { failure, .. }
            | LastPass::Failed { failure: StatusFailure::Storage(failure), .. },
        ) => Some(*failure),
        _ => None,
    }
}

/// Request a pass and return the first last pass from the current one on
/// that `expected` accepts, which must name a storage failure. Callers
/// expect a last pass the current one is not, so it comes from the
/// requested pass. A backoff the last failed pass armed holds the request,
/// so the test ends it first: a failed pass records its wait before its
/// end is reported.
async fn attempt(
    network: &Network,
    device: &Device,
    expected: impl Fn(&Option<LastPass>) -> bool,
) -> Option<LastPass> {
    if let Some(wait) = device.handle.test_connection_retry_wait().await {
        network.end_wait(wait);
    }
    let mut last = device.handle.test_last_pass();
    device.handle.sync_now();
    let last = last.wait_for(expected).await;
    assert!(storage_failure(&last).is_some(), "a storage failure: {last:?}");
    last
}

/// The last pass describes the latest attempt, not the connection's history
/// (E5): no response is Offline, a provider's error response is Failed.
#[tokio::test]
async fn each_attempt_is_offline_or_failed_by_whether_storage_answered() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    // Ana syncs, then loses Wi-Fi: the next attempt is Offline.
    device.storage.set_online(false);
    // Offline means no provider response.
    let offline = attempt(&network, device, |s| matches!(s, Some(LastPass::Offline { .. }))).await;
    assert_eq!(storage_failure(&offline), Some(StorageFailure::Network));
    device.storage.set_online(true);
    // A provider outage is classified Network, but storage answered.
    device
        .storage
        .set_faults(Faults {
            fail_next: usize::MAX,
            failure: StorageFailure::Network,
            response: Some(503),
            ..Faults::none()
        })
        .await;
    // Failed with a storage failure means storage answered.
    let outage = attempt(&network, device, |s| matches!(s, Some(LastPass::Failed { .. }))).await;
    assert_eq!(storage_failure(&outage), Some(StorageFailure::Network));
    // A denied read fails the pass too.
    device
        .storage
        .set_faults(Faults {
            fail_next: usize::MAX,
            failure: StorageFailure::PermissionDenied,
            response: Some(403),
            ..Faults::none()
        })
        .await;
    let denied = attempt(&network, device, |s| {
        storage_failure(s).is_some_and(|failure| failure == StorageFailure::PermissionDenied)
    })
    .await;
    assert!(matches!(denied, Some(LastPass::Failed { .. })), "{denied:?}");
    // An earlier answer does not make a later unanswered attempt Failed.
    device.storage.set_faults(Faults::none()).await;
    device.storage.set_online(false);
    // Permission failures require app action; a new connection permits a retry.
    device.stop_sync().await;
    device.handle.start_sync().await.unwrap();
    attempt(&network, device, |s| matches!(s, Some(LastPass::Offline { .. }))).await;
    device.storage.set_online(true);
    let mut last = device.handle.test_last_pass();
    // The offline attempt's backoff ends, and the pass after it syncs.
    network.end_wait(device.handle.test_connection_retry_wait().await.expect("a backoff"));
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    network.assert_moved_only_by_the_test();
    network.close().await;
}

/// A pass that reached storage, then lost the network, is Offline: its own
/// earlier responses do not decide the request that failed.
#[tokio::test]
async fn a_pass_losing_the_network_after_reaching_storage_is_offline() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    let (listed, listing) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    // The pass reads the floor, then claims a slot for this write.
    device
        .storage
        .hold_next_read(coven_storage::ObjectPath::floor(device.store), listed, resumed)
        .await;
    let mut last = device.handle.test_last_pass();
    let before = last.latest().await;
    insert(&device.handle, "offline").await;
    listing.await.unwrap();
    device.storage.set_online(false);
    resume.send(()).unwrap();
    let settled = last.wait_for(|last| *last != before).await;
    assert!(matches!(settled, Some(LastPass::Offline { .. })), "{settled:?}");
    network.close().await;
}

/// Ana's phone locked on a train: every pass found no network and backed off.
/// Once it unlocks, `sync_now` still waits out the backoff, but coven sees
/// the network come back, and its report ends the backoff and a pass runs at
/// once (§6.7).
#[tokio::test]
async fn a_network_report_ends_an_offline_backoff_and_a_pass_runs() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    device.storage.set_online(false);
    device.app.lose_network();
    attempt(&network, device, |s| matches!(s, Some(LastPass::Offline { .. }))).await;
    let wait = connection_wait(&device.handle, |_| true).await;
    assert_eq!(wait.failures, 1);
    assert!(!wait.wait.is_zero());
    device.storage.set_online(true);
    let requests = device.storage.request_trace().len();
    for _ in 0..3 {
        device.handle.sync_now();
    }
    device.handle.test_parked().await;
    assert_eq!(
        device.storage.request_trace().len(),
        requests,
        "sync_now ran a pass inside the connection backoff"
    );
    let mut last = device.handle.test_last_pass();
    device.app.join_network(false);
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    assert_eq!(device.handle.test_connection_retry_wait().await, None);
    network.close().await;
}

/// A provider that answered asked for the wait: a new network changes
/// neither its Retry-After nor the backoff after its answer (§6.7).
#[tokio::test]
async fn a_network_report_leaves_a_provider_cooldown_and_an_answered_backoff() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    device
        .storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::RateLimited,
            retry_after: Some(200),
            ..Faults::none()
        })
        .await;
    attempt(&network, device, |s| matches!(s, Some(LastPass::Failed { .. }))).await;
    let wait = connection_wait(&device.handle, |_| true).await;
    let requests = device.storage.request_trace().len();
    device.app.join_network(false);
    device.app.join_network(false);
    device.handle.test_parked().await;
    assert_eq!(
        device.storage.request_trace().len(),
        requests,
        "a network report ended a provider's wait"
    );
    assert_eq!(device.handle.test_connection_retry_wait().await, Some(wait));
    network.close().await;
}

/// Reports while a pass runs coalesce into one: the pass fails for want of
/// a network, the reports end the wait it failed into, and exactly one more
/// pass runs. That pass, still offline, waits out its backoff (§6.7).
#[tokio::test]
async fn network_reports_during_a_pass_coalesce_into_one_more_pass() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    let (read, reading) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    device
        .storage
        .hold_next_read(coven_storage::ObjectPath::floor(device.store), read, resumed)
        .await;
    // The pass reads the floor, then claims a slot for this write.
    insert(&device.handle, "offline").await;
    reading.await.unwrap();
    for _ in 0..3 {
        device.app.join_network(false);
    }
    device.storage.set_online(false);
    resume.send(()).unwrap();
    // The first failure's wait ended; the second pass's failure waits.
    let wait = connection_wait(&device.handle, |wait| wait.failures == 2).await;
    assert!(!wait.wait.is_zero());
    device.handle.test_parked().await;
    assert_eq!(device.handle.test_connection_retry_wait().await, Some(wait));
    assert!(matches!(
        device.handle.test_last_pass().latest().await,
        Some(LastPass::Offline { .. })
    ));
    network.close().await;
}

/// Android stopped the app while Ana's phone was locked. The store reopened
/// with no network keeps the backoff, and the network coming back still
/// ends it while connecting: the connection's pending record says no
/// provider answered (§6.7).
#[tokio::test]
async fn a_network_report_ends_an_offline_backoff_kept_across_reopening() {
    let mut network = Network::new(1).await;
    let device = &network.devices[0];
    device.storage.set_online(false);
    device.app.lose_network();
    attempt(&network, device, |s| matches!(s, Some(LastPass::Offline { .. }))).await;
    let wait = connection_wait(&device.handle, |_| true).await;
    device.handle.close().await.unwrap();
    device.storage.set_online(true);
    let handle = network.reopen(device).open(device.store, |_| ()).await.unwrap();
    network.devices[0].handle = handle;
    let device = &network.devices[0];
    let requests = device.storage.request_trace().len();
    device.handle.start_sync().await.unwrap();
    device.handle.test_parked().await;
    assert_eq!(device.storage.request_trace().len(), requests, "reopening discarded the backoff");
    assert_eq!(device.handle.test_connection_retry_wait().await, Some(wait));
    let mut last = device.handle.test_last_pass();
    device.app.join_network(false);
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    assert_eq!(device.handle.test_connection_retry_wait().await, None);
    network.close().await;
}

/// The store reopens on a usable network: the network found as it opens is
/// a report, so the backoff saved while the phone had none ends at once
/// (§6.7).
#[tokio::test]
async fn opening_on_a_usable_network_ends_an_offline_backoff() {
    let mut network = Network::new(1).await;
    let device = &network.devices[0];
    device.storage.set_online(false);
    device.app.lose_network();
    attempt(&network, device, |s| matches!(s, Some(LastPass::Offline { .. }))).await;
    connection_wait(&device.handle, |_| true).await;
    device.handle.close().await.unwrap();
    device.storage.set_online(true);
    device.app.join_network(false);
    let handle = network.reopen(device).open(device.store, |_| ()).await.unwrap();
    network.devices[0].handle = handle;
    let device = &network.devices[0];
    let mut last = device.handle.test_last_pass();
    device.handle.start_sync().await.unwrap();
    last.wait_for(|last| *last == Some(LastPass::Synced)).await;
    assert_eq!(device.handle.test_connection_retry_wait().await, None);
    network.close().await;
}

/// Ana's photo was uploading when her phone locked: the upload found no
/// network and waits its own backoff. Once she unlocks, coven's network
/// report ends that wait too, and the photo uploads at once (§6.7).
#[tokio::test]
async fn a_network_report_ends_an_offline_upload_backoff() {
    let (network, photo) = paused_photo().await;
    let device = &network.devices[0];
    device.storage.set_online(false);
    let offline = |records: &[PendingRecord]| {
        records.iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && matches!(
                    record.reason,
                    PendingReason::Storage {
                        failure: StorageFailure::Network,
                        answered: false,
                        ..
                    }
                )
        })
    };
    let mut pending = subscribe_records(&device.handle);
    device.handle.set_uploads_paused(false).await.unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        while !offline(&pending.next_inline().await.expect("the live query answers").unwrap()) {}
    })
    .await
    .unwrap();
    device.storage.set_online(true);
    device.handle.test_parked().await;
    assert!(!file_stored(device, photo).await, "the upload skipped its backoff");
    device.app.join_network(false);
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    network.close().await;
}

/// Ana's photo upload got a server error, so it waits its own backoff and a
/// network report leaves it alone. She pulls to refresh: `retry_now` ends
/// that wait too, and the photo uploads at once (§6.7).
#[tokio::test]
async fn retry_now_ends_an_answered_upload_backoff() {
    let (network, photo) = paused_photo().await;
    let device = &network.devices[0];
    device
        .storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::Network,
            response: Some(503),
            ..Faults::none()
        })
        .await;
    let answered = |records: &[PendingRecord]| {
        records.iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && matches!(record.reason, PendingReason::Storage { answered: true, .. })
        })
    };
    let mut pending = subscribe_records(&device.handle);
    device.handle.set_uploads_paused(false).await.unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        while !answered(&pending.next_inline().await.expect("the live query answers").unwrap()) {}
    })
    .await
    .unwrap();
    device.app.join_network(false);
    device.handle.test_parked().await;
    assert!(!file_stored(device, photo).await, "a network report ended an answered backoff");
    device.handle.retry_now().await.unwrap();
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    network.close().await;
}

/// Ana's pending list is one live query over `coven_pending` and her own
/// rows. Each row arrives with its error's text in `cause`, written with
/// the record (E4, E5).
#[tokio::test]
async fn a_view_record_arrives_with_its_cause() {
    let (network, photo) = paused_photo().await;
    let device = &network.devices[0];
    let path = upload_path(device, photo).await;
    let mut faults = Faults::none();
    faults.create_failures.insert(path, (StorageFailure::QuotaExceeded, 507));
    device.storage.set_faults(faults).await;
    let mut list: coven::LiveQuery<_, coven::CovenError> =
        device.handle.subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT e.record,e.cause,f.id FROM coven_pending AS e JOIN files AS f ON f.file=e.file",
            |row| {
                Ok((
                    row.get::<_, PendingRecord>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        ));
    device.handle.set_uploads_paused(false).await.unwrap();
    let (record, cause, id) = tokio::time::timeout(HANG_GUARD, async {
        loop {
            let rows = list.next_inline().await.expect("the live query answers").unwrap();
            if let Some(row) = rows.into_iter().next() {
                break row;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(id, "photo");
    assert!(
        matches!(record.reason, PendingReason::Storage { failure, .. } if failure == StorageFailure::QuotaExceeded)
    );
    let cause = cause.expect("the record arrives with its error's text");
    assert!(cause.contains("Quota"), "{cause}");
    let pending = device.handle.pending().await.unwrap();
    let listed = pending.into_iter().find(|listed| *listed == record).unwrap();
    assert_eq!(listed.cause, Some(cause));
    network.close().await;
}

/// Storage refuses the key this device connects with, so a file's upload waits
/// for the person. The key they give then stores the file with no other call
/// (§6.7, §14.3).
#[tokio::test]
async fn a_new_access_key_stores_the_file_a_refused_key_held() {
    let network = file_network().await;
    let device = &network.devices[0];
    let kept = device.app.store_keychain(device.store).storage_credentials().unwrap().unwrap();
    let StorageCredentials::S3(key) = StorageCredentials::decode(kept.as_bytes()).unwrap() else {
        panic!("S3 credentials")
    };
    device.storage.refuse_s3_key(&key.access_key_id, KeyRefusal::Every).await;
    let refused = |records: &[PendingRecord]| {
        records.iter().any(|record| {
            matches!(record.subject, PendingSubject::Upload { .. })
                && matches!(record.reason, PendingReason::Storage { failure, .. } if failure == StorageFailure::Authentication)
        })
    };
    let mut pending = subscribe_records(&device.handle);
    let photo = attach(&device.handle, "photo", vec![3; 2048]).await;
    tokio::time::timeout(HANG_GUARD, async {
        while !refused(&pending.next_inline().await.expect("the live query answers").unwrap()) {}
    })
    .await
    .unwrap();
    device
        .handle
        .use_access_key("new-key".into(), SecretText::new("new-secret".into()), &uncancelled())
        .await
        .unwrap();
    wait_for_empty_queue(&device.handle).await;
    assert!(file_stored(device, photo).await);
    network.close().await;
}

/// Every pending record as the app's SQL reads it from `coven_pending`,
/// as a live query (E4).
fn subscribe_records(handle: &CovenHandle) -> LiveQuery<Vec<PendingRecord>, coven::CovenError> {
    handle.subscribe(coven_database::test_utils::LiveSql::of(
        "SELECT record FROM coven_pending ORDER BY position",
        |r| r.get::<_, PendingRecord>(0),
    ))
}
