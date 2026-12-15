use crate::test_support::operations::{
    admission, private_circle, OperationsDevice, OperationsGroup,
};
use crate::test_support::sequence::{insert, rows};
use coven_database::Removal;
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::id_source::{IdSource, KeyId};
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync_base::{
    ChangeOutcome, DeviceStop, EntryTarget, OperationRejection, PendingReason, PendingRecord,
    SequenceStatus, SyncError,
};
use coven_sync_objects::snapshot_object;

#[tokio::test]
async fn the_provider_owner_cannot_be_removed_or_claim_a_removal() {
    let group = OperationsGroup::shared();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    let access = coven_format::MemberAccess::ProviderAccount("ben@example.org".into());
    ana.operations
        .administer_admission(admission(&ben, MemberRole::Admin, access, "Ben"))
        .await
        .unwrap();
    ben.operations.pass().await.unwrap();
    ana.operations.pass().await.unwrap();
    let before = ana.database().applied_slot().await.unwrap();
    for initiator in [&ana, &ben] {
        let counter = initiator.database().claim_counter().await.unwrap();
        let result = initiator
            .operations
            .administer(StoreChange::RemoveMember { member: ana.identity.member() })
            .await;
        assert!(matches!(result, Err(SyncError::StoreOwner)), "{result:?}");
        assert_eq!(initiator.database().applied_slot().await.unwrap(), before);
        assert_eq!(initiator.database().claim_counter().await.unwrap(), counter);
        assert!(initiator.database().current_claim().await.unwrap().is_none());
        assert!(initiator.database().operations().await.unwrap().is_empty());
    }
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, (before + 1).try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn abandoned_preparation_deletion_preserves_reader_progress() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    ben.operations.pass().await.unwrap();
    let before = carol.database().applied_slot().await.unwrap();
    let (upload_started, upload_observed) = tokio::sync::oneshot::channel();
    let (upload_resume, upload_held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(
            coven_storage::ObjectPrefix::all(group.store),
            upload_started,
            upload_held,
        )
        .await;
    let prepare = ana.operations.reset(Audience::Store);
    let remove = async {
        upload_observed.await.unwrap();
        let (announce_started, announce_observed) = tokio::sync::oneshot::channel();
        let (announce_resume, announce_held) = tokio::sync::oneshot::channel();
        group
            .storage
            .hold_next_creation(
                coven_storage::ObjectPrefix::all(group.store),
                announce_started,
                announce_held,
            )
            .await;
        upload_resume.send(()).unwrap();
        announce_observed.await.unwrap();
        let (activate_started, activate_observed) = tokio::sync::oneshot::channel();
        let (activate_resume, activate_held) = tokio::sync::oneshot::channel();
        group
            .storage
            .hold_next_creation(
                coven_storage::ObjectPrefix::all(group.store),
                activate_started,
                activate_held,
            )
            .await;
        announce_resume.send(()).unwrap();
        activate_observed.await.unwrap();
        ben.operations
            .administer(StoreChange::RemoveMember { member: ana.identity.member() })
            .await
            .unwrap();
        activate_resume.send(()).unwrap();
    };
    let (result, ()) = tokio::time::timeout(HANG_GUARD, async { tokio::join!(prepare, remove) })
        .await
        .expect("publication controls must finish");
    assert!(
        matches!(result, Err(SyncError::Rejected(OperationRejection::NotAllowed))),
        "{result:?}"
    );
    assert!(ana.database().operations().await.unwrap().is_empty());
    let session = ben.operations.history.lock().await;
    let (announced, announcement) = session.history().announcements.last_key_value().unwrap();
    assert!(announced.get() > before);
    let announced = *announced;
    let path = snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_none(), "undo must delete its artifact");
    assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_none());
    drop(session);
    let result = carol.operations.pass().await;
    assert!(
        result.is_ok(),
        "honest undo must preserve Carol's ability to reach the head: {result:?}"
    );
    assert!(carol.database().applied_slot().await.unwrap() > announced.get());
    assert!(
        matches!(&*carol.operations.history.state.subscribe().borrow(),SequenceStatus::Synced {through} if *through > announced.get())
    );
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
    carol.database().close().await.unwrap();
}

/// The person deletes S3 keys in the provider's console: replacing a
/// member's key and removing the member record nothing about the keys they
/// leave behind, on the author's device or any other (§14.3).
#[tokio::test]
async fn replaced_and_removed_s3_keys_leave_no_work_behind() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    ana.operations
        .administer(StoreChange::SetAccess {
            member: ben.identity.member(),
            access: group.access("ben-new"),
        })
        .await
        .unwrap();
    ana.operations
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    carol.operations.pass().await.unwrap();
    for device in [&ana, &carol] {
        assert!(device.database().operations().await.unwrap().is_empty());
        assert!(device.database().pending::<PendingRecord>().await.unwrap().is_empty());
    }
    for device in [&ana, &ben, &carol] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn creating_a_circle_does_not_require_a_snapshot_of_nonexistent_history() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let circle = coven_foundation::id_source::CircleId(group.ids.new_id());
    let key = coven_crypto::CircleKey::from_bytes(circle, KeyId(group.ids.new_id()), [9; 32]);
    let mut ring = ana.operations.history.keys.read().unwrap().unwrap();
    let key_id = key.id();
    let hash = key.hash();
    ring.insert_circle_key(key).unwrap();
    ana.operations.history.keys.persist(&ring).unwrap();
    ana.operations
        .administer(StoreChange::CreateCircle {
            circle,
            name: "Gifts".into(),
            key: key_id,
            key_hash: hash,
            breaking_version: 0,
        })
        .await
        .unwrap();
    assert!(ana
        .operations
        .history
        .database
        .store_state()
        .await
        .unwrap()
        .reads_circle(circle, &ana.identity.member()));
    assert!(ana.database().reloading_audiences().await.unwrap().is_empty());
    ana.database().close().await.unwrap();
}

// An installation that stops for good, removed, replaced or holding keys
// its member no longer has, ends every operation its app's writes journaled
// in the transaction that applies the stop (§12.3, §14.1).

/// The outcome of an operation a stop for good ended: nothing refused it.
fn stopped(stop: DeviceStop) -> Option<ChangeOutcome> {
    Some(ChangeOutcome::Stopped(stop))
}

/// Ana and Ben, an admin, each with a device; Ben's has applied his
/// admission.
async fn household() -> (OperationsGroup, OperationsDevice, OperationsDevice) {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.operations.pass().await.unwrap();
    (group, ana, ben)
}

async fn close(devices: &[&OperationsDevice]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ben removes his own device, and the provider stores the removal but loses
/// the reply, as a crash mid-claim would. His next pass reads the removal
/// before settling the claim; applying it ends the removal landed at its
/// slot, and ends his other journaled operation stopped by the removal, in
/// the same transaction (§14.1).
#[tokio::test]
async fn applying_this_devices_removal_ends_its_operations_whatever_its_claim_says() {
    let (_group, ana, ben) = household().await;
    let removal = ben
        .operations
        .journal(StoreChange::RemoveDevice { device: ben.operations.history.device })
        .await;
    let rename = ben.operations.journal(StoreChange::RenameStore { name: "Ben's".into() }).await;
    ben.storage.set_faults(Faults { refuse_after_storing: 1, ..Faults::none() }).await;
    assert!(matches!(ben.operations.pass().await, Err(SyncError::Storage(_))));
    let claim = ben.database().current_claim().await.unwrap().unwrap();
    assert_eq!(claim.work, coven_database::ClaimWork::Operation(removal));
    assert_eq!(claim.settlement, coven_database::ClaimSettlement::Unknown);
    let slot = claim.attempts.last().unwrap().slot_number().unwrap();
    ben.storage.set_faults(Faults::none()).await;
    assert!(matches!(ben.operations.pass().await, Err(SyncError::Removed(Removal::Device))));
    assert_eq!(ben.operations.outcome(removal).await, Some(ChangeOutcome::Landed(slot)));
    assert_eq!(ben.operations.outcome(rename).await, stopped(DeviceStop::Removed(Removal::Device)));
    assert!(ben.database().operations().await.unwrap().is_empty());
    assert!(ben.database().current_claim().await.unwrap().is_none());
    close(&[&ana, &ben]).await;
}

/// Ben journals a rename on his phone, and a replacement installation of
/// his registers in the phone's place (§19.3). Applying that registration
/// stops the phone for good, and ends the rename, stopped by the replacement.
#[tokio::test]
async fn a_replaced_device_ends_its_operations() {
    let (group, ana, ben) = household().await;
    let rename = ben.operations.journal(StoreChange::RenameStore { name: "Ben's".into() }).await;
    let replacement = group.newcomer(ben.identity.clone(), ben.storage.for_device()).await;
    replacement.sequence.unlock().await.unwrap();
    replacement
        .operations
        .register_device("Replacement".into(), Some(ben.operations.history.device))
        .await
        .unwrap();
    assert!(matches!(ben.operations.pass().await, Err(SyncError::DeviceIdInUse(_))));
    assert_eq!(ben.operations.outcome(rename).await, stopped(DeviceStop::Replaced));
    assert!(ben.database().operations().await.unwrap().is_empty());
    close(&[&ana, &ben, &replacement]).await;
}

/// Ben journals a rename, and Ana replaces Ben's keys with a pair his phone
/// doesn't hold (§12.3). Applying the replacement stops the phone for good,
/// and ends the rename, stopped by the replacement of its keys.
#[tokio::test]
async fn a_device_whose_member_keys_were_replaced_ends_its_operations() {
    let (_group, ana, ben) = household().await;
    let rename = ben.operations.journal(StoreChange::RenameStore { name: "Ben's".into() }).await;
    let elsewhere = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.operations.replace_member_keys_for(ben.identity.member(), elsewhere).await.unwrap();
    let pass = ben.operations.pass().await;
    assert!(matches!(pass, Err(SyncError::MemberKeysReplaced { .. })), "{pass:?}");
    assert_eq!(ben.operations.outcome(rename).await, stopped(DeviceStop::MemberKeysReplaced));
    assert!(ben.database().operations().await.unwrap().is_empty());
    close(&[&ana, &ben]).await;
}

/// A rejected operation whose undo fails keeps both causes in the call's
/// error and the pending list, stays in the journal, and finishes its undo
/// on the retry (§11.3).
#[tokio::test]
async fn a_failed_undo_keeps_both_causes_in_the_journal_and_retries() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.operations.pass().await.unwrap();
    let (upload_started, upload_observed) = tokio::sync::oneshot::channel();
    let (upload_resume, upload_held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(
            coven_storage::ObjectPrefix::all(group.store),
            upload_started,
            upload_held,
        )
        .await;
    let prepare = ben.operations.reset(Audience::Store);
    let remove = async {
        upload_observed.await.unwrap();
        let body = ben
            .storage
            .request_trace()
            .into_iter()
            .find_map(|request| match request {
                coven_storage::test_utils::MemoryRequest::Create(path)
                    if path.snapshot_id().is_some() =>
                {
                    Some(path)
                }
                _ => None,
            })
            .expect("the snapshot body is being created");
        ben.storage
            .set_faults(Faults {
                delete_failures: [(body.clone(), coven_storage::StorageFailure::Network)].into(),
                ..Faults::none()
            })
            .await;
        ana.operations
            .administer(StoreChange::ChangeRole {
                member: ben.identity.member(),
                role: MemberRole::Member,
            })
            .await
            .unwrap();
        upload_resume.send(()).unwrap();
        body
    };
    let (result, body) = tokio::time::timeout(HANG_GUARD, async { tokio::join!(prepare, remove) })
        .await
        .expect("publication controls must finish");
    match &result {
        Err(SyncError::Cleanup { operation, cleanup }) => {
            assert!(matches!(**operation, SyncError::Rejected(OperationRejection::NotAllowed)));
            assert!(matches!(**cleanup, SyncError::Storage(_)), "{cleanup:?}");
        }
        other => panic!("both causes are kept: {other:?}"),
    }
    assert_eq!(ben.database().operations().await.unwrap().len(), 1);
    let pending = ben.database().pending::<PendingRecord>().await.unwrap();
    assert!(
        pending.iter().any(|record| matches!(record.reason, PendingReason::Cleanup { .. })),
        "{pending:?}"
    );

    ben.storage.set_faults(Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ben.operations.pass().await.unwrap();
    assert!(ben.database().operations().await.unwrap().is_empty());
    assert!(group.storage.status(&body).await.unwrap().is_none());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben's ordinary store snapshot, announced after Ana's reset preparation,
/// covers more than it; activating the stale preparation would be refused,
/// so Ana's operation recaptures and activates a body covering Ben's (§16.3).
#[tokio::test]
async fn a_preparation_covered_by_a_later_announcement_is_recaptured() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.operations.pass().await.unwrap();
    let prepared = ana.database().applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.operations.reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let ordinary = ben.operations.snapshot(Audience::Store).await.unwrap();
    let operation = ana.database().operations().await.unwrap()[0].id;
    ana.operations.retry_pending_operation(operation).await.unwrap();
    assert!(ana.database().operations().await.unwrap().is_empty());
    let history = ana.operations.history.lock().await.history().clone();
    let covered = history.announcements[&ordinary].covers;
    let boundary = history.boundaries.last().unwrap();
    let activated = history
        .announcements
        .values()
        .find(|announcement| &announcement.snapshot == boundary.boundary.snapshot())
        .unwrap();
    assert!(activated.covers >= covered);
    assert!(boundary.boundary.entry().get() > ordinary.get());
    ben.operations.pass().await.unwrap();
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        ben.database().applied_slot().await.unwrap()
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// The provider refuses the activation of Ana's reset, after its claim was
/// journaled, so the call fails and the reset waits for her to ask again.
/// Asking for the reset again runs that journaled reset, which sends its
/// activation again, rather than starting a second one whose claim would
/// meet the first's (§11.4, §19.4).
#[tokio::test]
async fn asking_again_for_a_reset_runs_the_journaled_one() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.operations.pass().await.unwrap();
    let boundaries = ana.operations.history.lock().await.history().boundaries.len();
    let prepared = ana.database().applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.operations.reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    ana.operations.reset(Audience::Store).await.unwrap();
    assert!(ana.database().operations().await.unwrap().is_empty());
    assert!(ana.database().current_claim().await.unwrap().is_none());
    let history = ana.operations.history.lock().await.history().clone();
    assert_eq!(history.boundaries.len(), boundaries + 1);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A write made after a breaking migration is a new-version write: it waits
/// in the queue behind the migration marker until a raise to its version
/// lands, then goes out (§18.5).
#[tokio::test]
async fn writes_after_a_breaking_migration_wait_in_the_queue_until_the_raise_lands() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "before", "old version").await;
    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    insert(&ana.database(), "after", "new version").await;

    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    assert_eq!(rows(&ben.database()).await, [("before".into(), "old version".into())]);
    let waiting = ana.database().waiting_snapshot_headers().await.unwrap();
    assert_eq!(waiting.len(), 1, "the new-version write stays queued");

    // The marker waits for every audience Ana reads: the store and her
    // private circle.
    ana.operations.raise_schema(Audience::Store, 2).await.unwrap();
    ana.operations.raise_schema(Audience::Circle(private_circle(&ana).await), 2).await.unwrap();
    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    assert_eq!(
        rows(&ben.database()).await,
        [("after".into(), "new version".into()), ("before".into(), "old version".into())]
    );
    assert!(ana.database().waiting_snapshot_headers().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Two members migrate; Ana's raise lands while Ben's raise of the same
/// version is under way. Ben's operation adopts the established version and
/// claims nothing (§18.3).
#[tokio::test]
async fn a_raise_whose_version_is_already_established_is_satisfied() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "before the raise").await;
    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    // Each sends its migration marker; Ben has not read Ana's raise.
    for device in [&ana, &ben] {
        device.operations.pass().await.unwrap();
    }
    ana.operations.raise_schema(Audience::Store, 2).await.unwrap();
    let before = ben.database().applied_slot().await.unwrap();
    ben.operations.raise_schema(Audience::Store, 2).await.unwrap();
    assert!(ben.database().operations().await.unwrap().is_empty());
    assert!(ben.database().pending::<PendingRecord>().await.unwrap().is_empty());
    ana.operations.pass().await.unwrap();
    // Ben read Ana's slots and published none of his own.
    assert_eq!(
        ben.database().applied_slot().await.unwrap(),
        ana.database().applied_slot().await.unwrap()
    );
    assert!(ben.database().applied_slot().await.unwrap() > before);
    for device in [&ana, &ben] {
        let state = device.database().store_state().await.unwrap();
        assert_eq!(state.schema[&Audience::Store].number, 2);
    }
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben announces the body of a version 2 raise but his claim fails. Ana's
/// raise of the same version lands first. When Ben's operation checks again it
/// finds the version taken, deletes its announced body and publishes no entry;
/// the announcement stays in history and supplies no snapshot to anyone
/// (§18.8).
#[tokio::test]
async fn a_losing_raise_deletes_its_announced_body_and_publishes_no_entry() {
    let group = OperationsGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "before the raise").await;
    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    for device in [&ana, &ben] {
        device.operations.pass().await.unwrap();
    }

    // Ben's claim at the slot after his announcement fails.
    let prepared = ben.database().applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    let traced = ben.storage.request_trace().len();
    assert!(ben.operations.raise_schema(Audience::Store, 2).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let body = ben.storage.request_trace()[traced..]
        .iter()
        .find_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_id().is_some() =>
            {
                Some(path.clone())
            }
            _ => None,
        })
        .expect("Ben announced a body");
    let announced = body.snapshot_id().unwrap();

    ana.operations.raise_schema(Audience::Store, 2).await.unwrap();
    let operation = ben.database().operations().await.unwrap()[0].id;
    let traced = ben.storage.request_trace().len();
    ben.operations.retry_pending_operation(operation).await.unwrap();
    let requests = ben.storage.request_trace()[traced..].to_vec();
    assert!(ben.database().operations().await.unwrap().is_empty());
    assert!(
        requests.contains(&coven_storage::test_utils::MemoryRequest::Delete(body)),
        "Ben deletes his body: {requests:?}"
    );
    assert!(
        !requests.iter().any(|request| matches!(
            request,
            coven_storage::test_utils::MemoryRequest::Create(path) if path.slot_number().is_some()
        )),
        "Ben publishes no slot: {requests:?}"
    );
    let history = ben.operations.history.lock().await.history().clone();
    assert!(history.announcements.values().any(|announcement| announcement.snapshot == announced));
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Store].number, 2);
    assert_ne!(state.schema[&Audience::Store].snapshot, announced);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[path = "sequence_operations_tests/an_operation_whose_journal_data_does_not_decode_fails_with_operation_data.rs"]
mod an_operation_whose_journal_data_does_not_decode_fails_with_operation_data;
#[path = "sequence_operations_tests/resetting_a_deleted_circle_finds_its_target_gone.rs"]
mod resetting_a_deleted_circle_finds_its_target_gone;
