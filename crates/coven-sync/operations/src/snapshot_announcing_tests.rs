//! What a device adds its snapshot file to, and what it does with a file that
//! other devices announced before (§16.2).

use crate::{
    journaled_operation::{OperationProgress, OperationStep, SequenceOperation},
    test_support::{OperationsDevice, OperationsGroup},
};
use coven_format::sequence::{Purpose, SnapshotAnnouncement};
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage as _, StorageFailure};
use coven_sync_base::SyncError;
use coven_sync_sequence::test_support::insert;

/// The slots of a file, and the device that uploaded it.
type Slots = (DeviceId, u64, u64);

fn slots_of(announcement: &SnapshotAnnouncement) -> Vec<Slots> {
    announcement.files().iter().map(|file| (file.device, file.after, file.through)).collect()
}

/// The newest usable announcement of the store that `device` applied, with its
/// slot.
async fn newest(device: &OperationsDevice) -> (coven_merge::Slot, SnapshotAnnouncement) {
    let session = device.history.lock().await;
    let (slot, announcement) = session.history().newest_usable(&Audience::Store).unwrap();
    (slot, announcement.clone())
}

/// `device` writes a note, and each of `devices` applies it. Returns its slot.
async fn note(device: &OperationsDevice, id: &'static str, devices: &[&OperationsDevice]) -> u64 {
    insert(device.database(), id, "a note").await;
    for device in [&[device], devices].concat() {
        device.operations.pass().await.unwrap();
    }
    device.database().applied_slot().await.unwrap()
}

/// Storage refuses the announcement of `device`'s next snapshot of the store,
/// whose file it uploads. Returns the operation, the file's path and its slots.
async fn uploaded(
    group: &OperationsGroup,
    device: &OperationsDevice,
) -> (coven_database::OperationId, ObjectPath, Slots) {
    refuse_slot(group, device.database().applied_slot().await.unwrap() + 1).await;
    let traced = device.storage.request_trace().len();
    assert!(device.operations.snapshot(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let bodies = device.storage.request_trace().split_off(traced);
    let body = bodies.into_iter().find_map(|request| match request {
        coven_storage::test_utils::MemoryRequest::Create(path)
            if path.snapshot_file_id().is_some() =>
        {
            Some(path)
        }
        _ => None,
    });
    let operation = device.database().operations().await.unwrap()[0].clone();
    let work: SequenceOperation = serde_json::from_slice(&operation.data).unwrap();
    let OperationProgress::Running(OperationStep::Announcing(artifact)) = work.progress else {
        panic!("the file waits for its announcement");
    };
    let slots = (device.device, artifact.sealed.after, artifact.sealed.through);
    (operation.id, body.expect("the file was uploaded"), slots)
}

/// Storage refuses to create `slot`.
async fn refuse_slot(group: &OperationsGroup, slot: u64) {
    let slot = ObjectPath::slot(group.store, slot.try_into().unwrap());
    let refused = (StorageFailure::ProviderUnavailable, 503);
    group
        .storage
        .set_faults(Faults { create_failures: [(slot, refused)].into(), ..Faults::none() })
        .await;
}

/// Storage has each file that `device`'s newest usable announcement names, and
/// `device` has no operation left.
async fn assert_settled(group: &OperationsGroup, device: &OperationsDevice) {
    assert!(device.database().operations().await.unwrap().is_empty());
    let (_, announcement) = newest(device).await;
    for id in announcement.ids() {
        let path = coven_sync_objects::snapshot_object::path(group.store, &id).unwrap();
        assert!(group.storage.status(&path).await.unwrap().is_some(), "{path:?}");
    }
}

async fn close<const N: usize>(devices: [&OperationsDevice; N]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ana and Ben, whose devices read Ana's whole store file. Returns the slot
/// that the file ends at.
async fn after_a_whole_file() -> (OperationsGroup, OperationsDevice, OperationsDevice, u64) {
    let group = OperationsGroup::new();
    let (ana, ben) = group.admitted().await;
    note(&ana, "a", &[]).await;
    ana.operations.snapshot(Audience::Store).await.unwrap();
    ben.operations.pass().await.unwrap();
    let (_, whole) = newest(&ben).await;
    let through = whole.covers;
    assert_eq!(slots_of(&whole), [(ana.device, 0, through)]);
    (group, ana, ben, through)
}

/// Ben uploads a file, and before he announces it Ana announces two: one inside
/// his, and one with some of his slots and later ones. He names his in place of
/// the first and beside the second, with the coverage of hers, which is greater.
#[tokio::test]
async fn a_file_is_announced_beside_the_files_that_landed_first() {
    let (group, ana, ben, whole) = after_a_whole_file().await;
    let first = note(&ana, "b", &[&ben]).await;
    let (hers, _, _) = uploaded(&group, &ana).await;
    let second = note(&ben, "c", &[]).await;
    let (his, _, slots) = uploaded(&group, &ben).await;
    assert_eq!(slots, (ben.device, whole, second));
    ana.operations.retry_pending_operation(hers).await.unwrap();
    let third = note(&ana, "d", &[]).await;
    ana.operations.snapshot(Audience::Store).await.unwrap();
    assert_eq!(
        slots_of(&newest(&ana).await.1),
        [(ana.device, 0, whole), (ana.device, whole, first), (ana.device, first, third)]
    );

    ben.operations.retry_pending_operation(his).await.unwrap();
    let (_, announced) = newest(&ben).await;
    assert_eq!(slots_of(&announced), [(ana.device, 0, whole), slots, (ana.device, first, third)]);
    assert_eq!(announced.covers, third);
    assert_settled(&group, &ben).await;
    ana.operations.pass().await.unwrap();
    assert_eq!(newest(&ana).await.1, announced);
    close([&ana, &ben]).await;
}

/// Ana announces a file with each slot of the one that Ben uploaded. Ben
/// deletes his and announces nothing.
#[tokio::test]
async fn a_file_whose_slots_another_device_announced_is_deleted() {
    let (group, ana, ben, _) = after_a_whole_file().await;
    note(&ana, "b", &[&ben]).await;
    let (his, body, _) = uploaded(&group, &ben).await;
    let landed = ana.operations.snapshot(Audience::Store).await.unwrap();
    ben.operations.retry_pending_operation(his).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_none());
    assert_eq!(newest(&ben).await.0, landed);
    assert_eq!(ben.database().applied_slot().await.unwrap(), landed.get());
    assert_settled(&group, &ben).await;
    close([&ana, &ben]).await;
}

/// The call that takes a snapshot returns the slot of the other device's
/// announcement when that one landed first.
#[tokio::test]
async fn a_call_whose_file_adds_nothing_returns_the_other_announcement() {
    let (group, ana, ben, _) = after_a_whole_file().await;
    let covers = note(&ana, "b", &[&ben]).await;
    let claimed = ObjectPath::slot(group.store, (covers + 1).try_into().unwrap());
    let (started, reached) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let request = coven_storage::test_utils::MemoryRequest::Create(claimed);
    group.storage.hold_next_request_of(request, started, released).await;
    let race = async {
        reached.await.unwrap();
        let landed = ana.operations.snapshot(Audience::Store).await.unwrap();
        release.send(()).unwrap();
        landed
    };
    let (his, hers) = tokio::join!(ben.operations.snapshot(Audience::Store), race);
    assert_eq!(his.unwrap(), hers);
    assert_settled(&group, &ben).await;
    close([&ana, &ben]).await;
}

/// Ana announced the file of a reset whose entry hasn't landed, and Ben's next
/// file covers more than hers. He names his beside the whole file and not hers,
/// which is in no usable snapshot, and Ana's device accepts the announcement.
#[tokio::test]
async fn a_file_is_announced_without_a_prepared_one_that_covers_less() {
    let (group, ana, ben, whole) = after_a_whole_file().await;
    let covered = note(&ana, "b", &[&ben]).await;
    refuse_slot(&group, covered + 2).await;
    assert!(ana.operations.reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let through = note(&ben, "c", &[]).await;
    ben.operations.snapshot(Audience::Store).await.unwrap();
    let (slot, announced) = newest(&ben).await;
    assert_eq!(slots_of(&announced), [(ana.device, 0, whole), (ben.device, whole, through)]);
    {
        let session = ben.history.lock().await;
        let prepared = &session.history().announcements[&coven_merge::slot(covered + 1)];
        assert_eq!((prepared.purpose(), prepared.covers), (Purpose::Reset, covered));
    }

    ana.sequence.pass().await.unwrap();
    assert_eq!(ana.history.lock().await.history().announcements[&slot], announced);
    close([&ana, &ben]).await;
}

/// Ana resets the store after Ben uploaded a file. He deletes it, and his next
/// one starts where the reset's ends.
#[tokio::test]
async fn a_file_from_before_a_reset_is_deleted_and_taken_again() {
    let (group, ana, ben, _) = after_a_whole_file().await;
    note(&ana, "b", &[&ben]).await;
    let (his, body, _) = uploaded(&group, &ben).await;
    ana.operations.reset(Audience::Store).await.unwrap();
    let reset = newest(&ana).await.1;
    assert_eq!(reset.purpose(), Purpose::Reset);
    let through = ana.database().applied_slot().await.unwrap();

    ben.operations.retry_pending_operation(his).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_none());
    let (_, announced) = newest(&ben).await;
    assert_eq!(
        slots_of(&announced),
        [(ana.device, 0, reset.covers), (ben.device, reset.covers, through)]
    );
    assert_settled(&group, &ben).await;
    close([&ana, &ben]).await;
}

/// Ana's reset took the slot that Ben's announcement claimed. He gives his file
/// up, and storage fails as he takes the next one. His claim has ended, so his
/// device can claim slots for its other work in the meantime.
#[tokio::test]
async fn a_file_given_up_leaves_no_claim_open() {
    let (group, ana, ben, _) = after_a_whole_file().await;
    note(&ana, "b", &[&ben]).await;
    let (his, _, _) = uploaded(&group, &ben).await;
    ana.operations.reset(Audience::Store).await.unwrap();
    let reset = newest(&ana).await.1;
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &reset.ids().next().expect("a reset has one file"),
    )
    .unwrap();
    group
        .storage
        .set_faults(Faults {
            status_failures: [(path, StorageFailure::ProviderUnavailable)].into(),
            ..Faults::none()
        })
        .await;
    ben.operations.retry_pending_operation(his).await.unwrap();
    assert_eq!(ben.database().operations().await.unwrap().len(), 1, "the next file waits");
    assert!(ben.database().current_claim().await.unwrap().is_none());
    group.storage.set_faults(Faults::none()).await;
    ben.operations.retry_pending_operation(his).await.unwrap();
    assert_settled(&group, &ben).await;
    close([&ana, &ben]).await;
}

/// Ana's prepared reset covers more than Ben's file, so he gives the file up,
/// and his app ends once storage has deleted it. Carol then announces a
/// snapshot that covers more than the reset, beside which the file could stand.
/// Ben starts over: he announces no file that he deleted.
#[tokio::test]
async fn a_file_that_a_device_gave_up_is_never_announced() {
    let (group, ana, ben, _) = after_a_whole_file().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    note(&ana, "b", &[&ben, &carol]).await;
    let (his, body, _) = uploaded(&group, &ben).await;
    let covers = note(&ana, "c", &[]).await;
    // The reset's announcement lands, and its entry doesn't.
    refuse_slot(&group, covers + 2).await;
    assert!(ana.operations.reset(Audience::Store).await.is_err());
    group
        .storage
        .set_faults(Faults {
            delete_failures: [(body.clone(), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    ben.operations.retry_pending_operation(his).await.unwrap();
    assert_eq!(ben.database().operations().await.unwrap().len(), 1, "the deletion is left to do");
    group.storage.set_faults(Faults::none()).await;
    // As if the app had ended between the deletion and the journal's next step.
    group.storage.delete(&body).await.unwrap();
    let ben = group.reopen(ben).await;
    carol.operations.pass().await.unwrap();
    carol.operations.snapshot(Audience::Store).await.unwrap();
    assert!(newest(&carol).await.1.covers > covers);

    ben.operations.retry_pending_operation(his).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_none());
    let (_, announced) = newest(&ben).await;
    assert!(announced.files().iter().any(|file| file.device == ben.device));
    assert_settled(&group, &ben).await;
    close([&ana, &ben, &carol]).await;
}

/// What makes the next file whole.
enum Whole {
    /// Files that would list more than two rows for each record.
    Rows,
    /// A whole file that is 90 days old.
    Age,
    /// A whole file that storage doesn't have.
    Missing,
    /// A later file that the file check found missing.
    LaterMissing,
}

/// Ana's next file is whole, and the announcement names it alone. She uploaded
/// the file before it herself, and knows that storage had it.
async fn the_next_file_is_whole(why: Whole) {
    let (group, ana, ben, whole) = after_a_whole_file().await;
    let edit = |title: &'static str| {
        ana.database().write(move |sql| {
            sql.execute("UPDATE notes SET title=?1", [title])?;
            Ok(())
        })
    };
    edit("first").await.unwrap();
    ana.operations.pass().await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    assert_eq!(slots_of(&newest(&ana).await.1).len(), 2);
    match why {
        Whole::Rows => {}
        Whole::Age => group.age_snapshot_files(),
        Whole::Missing => {
            let (_, announcement) = newest(&ana).await;
            let whole = announcement.id(&announcement.files()[0]);
            let path = coven_sync_objects::snapshot_object::path(group.store, &whole).unwrap();
            group.storage.delete(&path).await.unwrap();
        }
        Whole::LaterMissing => {
            let (_, announcement) = newest(&ana).await;
            let later = announcement.id(&announcement.files()[1]);
            ana.database().record_absent_snapshot(later).await.unwrap();
        }
    }
    let through = match why {
        Whole::Rows => {
            edit("second").await.unwrap();
            ana.operations.pass().await.unwrap();
            ana.database().applied_slot().await.unwrap()
        }
        // A new note adds to the records, so the rows alone make no whole file.
        _ => note(&ana, "b", &[]).await,
    };
    ana.operations.snapshot(Audience::Store).await.unwrap();
    assert!(through > whole);
    assert_eq!(slots_of(&newest(&ana).await.1), [(ana.device, 0, through)]);
    assert_settled(&group, &ana).await;
    close([&ana, &ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    the_next_file_is_whole;
    a_file_is_whole_once_the_files_list_two_rows_for_each_record(Whole::Rows);
    a_file_is_whole_once_the_whole_one_is_90_days_old(Whole::Age);
    a_file_is_whole_when_storage_lacks_the_whole_one(Whole::Missing);
    a_file_is_whole_when_storage_lacks_a_later_one(Whole::LaterMissing);
}

/// A failed request for the whole file's age fails the snapshot: the device
/// uploads no file, and takes the snapshot on its next try.
#[tokio::test]
async fn a_snapshot_waits_for_the_age_of_the_whole_file() {
    let (group, ana, ben, whole) = after_a_whole_file().await;
    let covers = note(&ana, "b", &[]).await;
    let (_, announcement) = newest(&ana).await;
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &announcement.id(&announcement.files()[0]),
    )
    .unwrap();
    group
        .storage
        .set_faults(Faults {
            status_failures: [(path, StorageFailure::ProviderUnavailable)].into(),
            ..Faults::none()
        })
        .await;
    let failed = ana.operations.snapshot(Audience::Store).await;
    assert!(
        matches!(&failed, Err(SyncError::Storage(error))
            if error.failure() == StorageFailure::ProviderUnavailable),
        "{failed:?}"
    );
    group.storage.set_faults(Faults::none()).await;
    let operation = ana.database().operations().await.unwrap()[0].id;
    ana.operations.retry_pending_operation(operation).await.unwrap();
    assert_eq!(
        slots_of(&newest(&ana).await.1),
        [(ana.device, 0, whole), (ana.device, whole, covers)]
    );
    close([&ana, &ben]).await;
}
