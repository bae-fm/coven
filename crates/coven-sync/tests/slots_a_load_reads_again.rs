//! A load or a rebuild that reads an applied slot again, and finds another
//! one there: it forgets what it read, and a slot that storage no longer has
//! is no refusal (§16.4, §19.1).
#![cfg(feature = "test-utils")]
mod applied_history;

use applied_history::*;
use coven_database::BuildId;
use coven_format::admin::StoreChange;
use coven_merge::{slot, Audience};
use coven_storage::{test_utils::MemoryRequest, Storage, StorageFailure};
use coven_sync::test_support::group::*;
use coven_sync::SyncError;
use std::time::Duration;

/// Ana adds Ben to Garden, whose snapshot covers less than he has applied: the
/// load that the addition requires reads a replaced slot, while a replaced slot
/// past the addition is read ahead. Ben stops at the addition and changes
/// nothing. With the store's slots back and another build, he has what Ana has.
#[tokio::test]
async fn a_circle_addition_whose_load_reads_a_replaced_slot_stops_until_another_build() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    ben.sync.pass().await.unwrap();
    // The other history's slot at the number of Ana's next entry.
    let (ana, alone) = parts_from(&group, ana).await;
    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    let number = applied(&ana).await;
    ben.sync.pass().await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    let addition = applied(&ana).await;
    insert(ana.database(), LATE, "after the addition").await;
    ana.sync.pass().await.unwrap();
    write_to(&alone, addition + 1).await;
    let own = copy_of(&group).await;
    for replaced in [number, addition + 1] {
        put_object(&group, &alone.storage, &slot_path(&group, replaced)).await;
    }
    ben.database().forget_slot_inputs_below(slot(addition)).await.unwrap();

    let result = ben.sync.pass().await;
    assert_refused(&result, &slot_path(&group, number));
    assert!(applied(&ben).await < addition);
    assert!(pins(ben.database()).await.is_empty());

    put_in_place(&group, &own).await;
    assert!(ben.sync.pass().await.is_err(), "the same build keeps the refusal");
    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    assert_eq!(pins(ben.database()).await, pins(ana.database()).await);
    close(&[&ana, &ben, &alone]).await;
}

/// Ben reads a replaced slot, and by his second read the store's own slot is
/// back, an object of another size: the reload fails as a read, and the next
/// one completes.
#[tokio::test]
async fn a_reload_whose_second_read_meets_the_stores_slot_again_fails_as_a_read() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let (ana, alone) = parts_from(&group, ana).await;
    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    let number = applied(&ana).await;
    enter_to(&alone, number).await;
    ben.sync.pass().await.unwrap();
    ben.database().forget_slot_inputs_below(slot(applied(&ben).await + 1)).await.unwrap();
    let own = copy_of(&group).await;
    let path = slot_path(&group, number);
    put_object(&group, &alone.storage, &path).await;

    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let read = MemoryRequest::Read(path.clone(), None);
    ben.storage.hold_next_request_of(read.clone(), entered, resumed).await;
    let during = async {
        entering.await.unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (resume_second, resumed) = tokio::sync::oneshot::channel();
        ben.storage.hold_next_request_of(read, entered, resumed).await;
        resume.send(()).unwrap();
        entering.await.unwrap();
        put_object(&group, &own, &path).await;
        resume_second.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ben.sync.sequence().reload_from_snapshot(), during);
    assert!(
        matches!(&result, Err(SyncError::Storage(error))
            if error.failure() == StorageFailure::Corrupted),
        "{result:?}"
    );
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    close(&[&ana, &ben, &alone]).await;
}

/// The other history replaces the store key and seals what follows under it,
/// which Ben doesn't have: his reload refuses the slot, and waits for no key.
#[tokio::test]
async fn a_reload_over_a_slot_under_another_key_changes_nothing() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let (ana, alone) = parts_from(&group, ana).await;
    alone.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let number = applied(&alone).await + 1;
    enter_to(&alone, number).await;
    enter_to(&ana, number).await;
    ben.sync.pass().await.unwrap();
    let target = applied(&ben).await;
    assert!(number <= target);
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();
    let own = copy_of(&group).await;
    put_object(&group, &alone.storage, &slot_path(&group, number)).await;

    let before = held(&ben).await;
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert_refused(&result, &slot_path(&group, number));
    assert_eq!(held(&ben).await, before);

    put_in_place(&group, &own).await;
    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    close(&[&ana, &ben, &alone]).await;
}

/// Garden is ahead of the store, so Ben's rebuild loads the store alone, from
/// its snapshot, and then Garden from the start of the sequence. The slot that
/// differs lies below that snapshot's coverage: its copy is forgotten with the
/// rest, and Garden rebuilds once the store's own slot is back.
#[tokio::test]
async fn a_rebuild_that_reads_below_its_first_load_forgets_the_replaced_slot() {
    use std::sync::atomic::Ordering::SeqCst;
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    // The other history's slot at the number of Ana's next entry.
    let (ana, alone) = parts_from(&group, ana).await;
    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    let number = applied(&ana).await;
    enter_to(&alone, number).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let (_, _, covers) = store_snapshot(&group, &ana).await;
    assert!(number <= covers);
    ben.sync.pass().await.unwrap();
    group.version.store(2, SeqCst);
    let ana = group.reopen(ana).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    group.version.store(4, SeqCst);
    group.raises.store(true, SeqCst);
    let ben = group.reopen(ben).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    // He applies the addition, then sends and reads back his marker.
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(garden)]);

    let own = copy_of(&group).await;
    let path = slot_path(&group, number);
    put_object(&group, &alone.storage, &path).await;
    ben.database().forget_slot_inputs_below(slot(applied(&ben).await + 1)).await.unwrap();
    let asked = asked_for(&ben, &path);
    ben.sync.pass().await.unwrap();
    assert!(asked_for(&ben, &path) > asked);
    assert_kept_for_a_slot(&ben, garden).await;

    put_object(&group, &own, &path).await;
    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    for _ in 0..6 {
        ben.sync.pass().await.unwrap();
    }
    assert_eq!(audiences_waiting(&ben).await, []);
    close(&[&ana, &ben, &alone]).await;
}

/// Retention deletes a slot that Ben's reload is reading, and a claim that
/// lost it lands at the free number later: the reload ends for the deleted
/// slots, and refuses nothing.
#[tokio::test]
async fn a_reload_that_meets_a_slot_written_at_a_deleted_number_refuses_nothing() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    // The other history's slot at the number of Ana's next entry.
    let (ana, alone) = parts_from(&group, ana).await;
    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    let number = applied(&ana).await;
    write_to(&alone, number).await;
    ben.sync.pass().await.unwrap();
    let target = applied(&ben).await;
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();

    let path = slot_path(&group, number);
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage
        .hold_next_request_of(MemoryRequest::Read(path.clone(), None), entered, resumed)
        .await;
    let during = async {
        entering.await.unwrap();
        floor_past(&group, &ana, target).await;
        assert!(group.storage.status(&path).await.unwrap().is_none());
        put_object(&group, &alone.storage, &path).await;
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ben.sync.sequence().reload_from_snapshot(), during);
    assert!(
        matches!(&result, Err(SyncError::Storage(error))
            if error.failure() == StorageFailure::NotFound),
        "{result:?}"
    );
    let operations = ben.database().operations().await.unwrap();
    assert!(operations.iter().all(|record| record.kind != "sequence-reload"), "{operations:?}");
    ben.sync.pass().await.unwrap();
    close(&[&ana, &ben, &alone]).await;
}

/// The same while a resumed reload reads the history of a floor past its
/// target, with a slot at the deleted number (`late`) or none: it refuses
/// nothing, and the reload ends for the deleted slots.
async fn resumed_reload_over_a_deleted_slot(late: bool) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let (snapshot, _, covers) = store_snapshot(&group, &ana).await;
    // The other history's slot at the number of Ana's next entry.
    let (ana, alone) = parts_from(&group, ana).await;
    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    let number = applied(&ana).await;
    write_to(&alone, number).await;
    ben.sync.pass().await.unwrap();
    let target = applied(&ben).await;
    journal_reload(&ben, snapshot).await;
    write_to(&ana, target + 1).await;
    group.clock.set(past_grace());
    ana.retain_sequence().await.unwrap();
    let floor = ana.stored_floor().await;
    assert!(covers < number && number <= target);
    assert!(floor.header.first.get() <= covers + 1 && floor.header.at > target);
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();

    let path = slot_path(&group, number);
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage
        .hold_next_request_of(MemoryRequest::Read(path.clone(), None), entered, resumed)
        .await;
    let during = async {
        entering.await.unwrap();
        write_to(&ana, floor.header.at + 2).await;
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        group.clock.set(past_grace() + coven_sync_base::GRACE + Duration::from_secs(1));
        ana.retain_sequence().await.unwrap();
        assert!(group.storage.status(&path).await.unwrap().is_none());
        if late {
            put_object(&group, &alone.storage, &path).await;
        }
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ben.sync.sequence().reload_from_snapshot(), during);
    let deleted = |result: &Result<(), SyncError>| {
        matches!(result, Err(SyncError::Storage(error))
            if error.failure() == StorageFailure::NotFound)
    };
    assert!(deleted(&result), "{result:?}");
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(deleted(&result), "{result:?}");
    let operations = ben.database().operations().await.unwrap();
    assert!(operations.iter().all(|record| record.kind != "sequence-reload"), "{operations:?}");
    ben.sync.pass().await.unwrap();
    assert!(applied(&ben).await >= floor.header.at);
    close(&[&ana, &ben, &alone]).await;
}

#[tokio::test]
async fn a_resumed_reload_that_meets_a_slot_written_at_a_deleted_number_refuses_nothing() {
    resumed_reload_over_a_deleted_slot(true).await;
}

#[tokio::test]
async fn a_resumed_reload_that_meets_a_deleted_slot_refuses_nothing() {
    resumed_reload_over_a_deleted_slot(false).await;
}
