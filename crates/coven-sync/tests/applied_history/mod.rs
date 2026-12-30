//! What the tests of the comparison with the applied history share: the
//! other history that goes on alone, and what a refusal leaves behind.
use coven_database::StoreState;
use coven_format::admin::StoreChange;
use coven_format::snapshot_rows::KeptSlot;
use coven_foundation::id_source::{CircleId, KeyId};
use coven_merge::{slot, Audience};
use coven_storage::{
    test_utils::{Faults, MemoryRequest, MemoryStorage},
    ObjectPath, ObjectPrefix, Storage, StorageFailure,
};
use coven_sync::test_support::group::*;
use coven_sync::{PendingReason, PendingRecord, PendingSubject, Refusal, SyncError};
use coven_sync_objects::snapshot_object;
use std::time::{Duration, UNIX_EPOCH};

pub(crate) const EARLY: &str = "00000000-0000-4000-8000-000000000001";

pub(crate) const LATE: &str = "00000000-0000-4000-8000-000000000002";

/// A time at which what the store holds now is past its grace period.
pub(crate) fn past_grace() -> std::time::SystemTime {
    UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1)
}

pub(crate) async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

pub(crate) async fn applied(device: &Device) -> u64 {
    device.database().applied_slot().await.unwrap()
}

pub(crate) fn slot_path(group: &Group, number: u64) -> ObjectPath {
    ObjectPath::slot(group.store, slot(number).into())
}

/// Write notes on `device`, sending each, until it has applied slot `end`.
pub(crate) async fn write_to(device: &Device, end: u64) {
    while applied(device).await < end {
        let id = format!("written-{}", applied(device).await);
        device
            .database()
            .write(move |sql| {
                sql.execute("INSERT INTO notes VALUES(?1,'written')", [id])?;
                Ok(())
            })
            .await
            .unwrap();
        device.sync.pass().await.unwrap();
    }
}

/// Write entries of `device`'s own until it has applied slot `end`. History
/// takes an entry of a member it removed as a refused one, and a write that a
/// member made after their removal stops a load by itself.
pub(crate) async fn enter_to(device: &Device, end: u64) {
    while applied(device).await < end {
        let name = format!("Store {}", applied(device).await);
        device.sync.operations().administer(StoreChange::RenameStore { name }).await.unwrap();
    }
}

/// An empty storage on `group`'s clock, holding what `group`'s holds now.
pub(crate) async fn copy_of(group: &Group) -> MemoryStorage {
    let storage = MemoryStorage::builder().clock(group.clock.clone()).build().unwrap();
    storage.hold(&group.storage.copy().await).await;
    storage
}

/// `device`, and a copy of its installation that goes on alone over a copy of
/// the storage as it is now.
pub(crate) async fn parts_from(group: &Group, device: Device) -> (Device, Device) {
    let ring = device.ring();
    device.database().close().await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    coven_foundation::files::copy_tree(device._temp.path(), temp.path());
    let storage = copy_of(group).await;
    let identity = device.identity.clone();
    let here = group.open(device._temp, identity.clone()).await;
    let alone = group.open_with(temp, identity, Some(ring), storage).await;
    (here, alone)
}

/// Put what `from` holds in the place of what `group`'s storage holds, leaving
/// each object that both hold the same bytes of as it is.
pub(crate) async fn put_in_place(group: &Group, from: &MemoryStorage) {
    let all = ObjectPrefix::all(group.store);
    for object in group.storage.list(&all).await.unwrap() {
        if from.status(&object.path).await.unwrap().is_none() {
            group.storage.delete(&object.path).await.unwrap();
        }
    }
    for object in from.list(&all).await.unwrap() {
        put_object(group, from, &object.path).await;
    }
}

/// Put the object `from` holds at `path` in the place of the group's, unless
/// the group's has the same bytes.
pub(crate) async fn put_object(group: &Group, from: &MemoryStorage, path: &ObjectPath) {
    let bytes = from.read_object(path, None).await.unwrap().bytes;
    let same = group.storage.status(path).await.unwrap().is_some()
        && group.storage.read_object(path, None).await.unwrap().bytes == bytes;
    if !same {
        group.storage.plant(path, &bytes).await.unwrap();
    }
}

/// How many times `device` asked storage for the object at `path`.
pub(crate) fn asked_for(device: &Device, path: &ObjectPath) -> usize {
    device
        .storage
        .request_trace()
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Read(read, _) if *read == *path))
        .count()
}

/// What a refused history must leave as it was.
#[derive(Debug, PartialEq)]
pub(crate) struct Held {
    notes: Vec<(String, String)>,
    applied: u64,
    through: u64,
    state: StoreState,
    session: StoreState,
    kept: Vec<KeptSlot>,
    store_keys: Vec<KeyId>,
    unsent: usize,
}

pub(crate) async fn held(device: &Device) -> Held {
    Held {
        notes: rows(device.database()).await,
        applied: applied(device).await,
        through: device.through().await,
        state: device.database().store_state().await.unwrap(),
        session: device.history().await.state,
        kept: device.database().kept_slots().await.unwrap(),
        store_keys: device.ring().store_key_ids().collect(),
        unsent: device.database().test_queued_writes().await.unwrap().len(),
    }
}

/// The result is the refusal of the object at `path`, which belongs to a
/// history other than the applied one.
pub(crate) fn assert_refused<T: std::fmt::Debug>(result: &Result<T, SyncError>, path: &ObjectPath) {
    assert!(
        matches!(result, Err(SyncError::Damaged(object))
            if object.path == path.as_str()
                && matches!(object.failure, Refusal::WrongIdentity { .. })),
        "{path:?}: {result:?}"
    );
}

/// The path of the store snapshot that `device`'s history names, the slot
/// that announced it and the last slot it covers.
pub(crate) async fn store_snapshot(group: &Group, device: &Device) -> (ObjectPath, u64, u64) {
    let history = device.history().await;
    let (at, announcement) = history
        .announcements
        .iter()
        .rev()
        .find(|(_, announcement)| announcement.audience == Audience::Store)
        .expect("a store snapshot");
    let path =
        snapshot_object::path(group.store, &coven_format::test_utils::newest_file(announcement))
            .unwrap();
    (path, at.get(), announcement.covers)
}

/// `writer`'s floor: its slots go on past `through`, its snapshot covers them,
/// and its retention deletes what that snapshot covers.
pub(crate) async fn floor_past(group: &Group, writer: &Device, through: u64) {
    write_to(writer, through + 2).await;
    writer.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(past_grace());
    writer.retain_sequence().await.unwrap();
}

pub(crate) async fn audiences_waiting(device: &Device) -> Vec<Audience> {
    device.database().rebuilds_waiting().await.unwrap().into_keys().collect()
}

/// `circle` waits for the refusal of a slot that differs from the applied one.
pub(crate) async fn assert_kept_for_a_slot(device: &Device, circle: CircleId) {
    let subject = PendingSubject::Audience(Audience::Circle(circle));
    let records = device.database().pending::<PendingRecord>().await.unwrap();
    let kept = records.into_iter().find(|record| record.subject == subject);
    assert!(
        matches!(
            &kept,
            Some(PendingRecord {
                reason: PendingReason::Refused(Refusal::WrongIdentity { .. }),
                ..
            })
        ),
        "{kept:?}"
    );
}

/// Journal a reload on `device`: its read of `snapshot` fails.
pub(crate) async fn journal_reload(device: &Device, snapshot: ObjectPath) {
    let read_failures = [(snapshot, StorageFailure::PermissionDenied)].into();
    device.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    assert!(device.sync.sequence().reload_from_snapshot().await.is_err());
    device.storage.set_faults(Faults::none()).await;
}
