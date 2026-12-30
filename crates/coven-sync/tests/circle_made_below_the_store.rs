//! A circle whose creation lands after the store's raise past the base it
//! recorded starts at the store's version. The history a rebuild of it would
//! read can be deleted before the circle is made, so no device rebuilds it
//! (§15.5, §18.3).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_foundation::clock::Clock;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, StorageFailure};
use coven_sync::test_support::{group::*, operations::admit_as_admin, sequence::MadeStores};
use coven_sync_base::{PendingReason, PendingRecord};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering::SeqCst;

const PIN: &str = "00000000-0000-4000-8000-000000000001";

/// The time `graces` grace periods after the test clock's start, when a
/// snapshot announced a grace period earlier moves the floor's `first`.
fn after_grace(graces: u32) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + graces * coven_sync_base::GRACE + std::time::Duration::from_secs(1)
}

/// A group whose devices keep their keys in files, so a key that a device made
/// is still there after its app reopens.
fn group_keeping_keys() -> Group {
    let mut group = Group::new();
    group.custody = Custody::Passphrase;
    group
}

/// `ana` snapshots the store and her own circle and writes a floor over them.
async fn publish_floor(group: &Group, ana: &Device, graces: u32) {
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let own = Audience::Circle(private_circle(ana).await);
    ana.sync.operations().snapshot(own).await.unwrap();
    group.clock.set(after_grace(graces));
    ana.retain_sequence().await.unwrap();
}

/// Ana's app updates to version 2, raises the store and her circle, and
/// publishes a floor that deletes the slots of version 1.
async fn delete_version_1(group: &Group, ana: Device) -> Device {
    group.version.store(2, SeqCst);
    let ana = group.reopen(ana).await;
    for _ in 0..3 {
        ana.sync.pass().await.unwrap();
    }
    assert_eq!(ana.database().store_state().await.unwrap().reached(&Audience::Store), 2);
    publish_floor(group, &ana, 1).await;
    assert!(ana.stored_floor().await.header.first.get() > 1);
    ana
}

/// Ana's and Ben's installations at version 2 once Garden is made below the
/// store (`make_below_the_store`): copies of the ones this test process made.
/// No snapshot of Garden that Ben takes can upload, so no raise of it lands.
async fn made_below_the_store(group: &Group) -> (Device, Device, CircleId) {
    static MADE: MadeStores<CircleId> = MadeStores::new();
    let ([ana, ben], garden) = MADE
        .copy_into(group, |storage| async move {
            let mut group = Group::on(storage);
            group.custody = Custody::Passphrase;
            let (ana, ben, garden) = make_below_the_store(&group).await;
            group.made([&ana, &ben], garden).await
        })
        .await;
    group.raises.store(true, SeqCst);
    group.version.store(2, SeqCst);
    group.clock.set(after_grace(1));
    let ana = group.open_copy(ana).await;
    let ben = group.open_copy(ben).await;
    group.storage.set_faults(refuse_snapshots(group, &ben, &[Audience::Circle(garden)])).await;
    (ana, ben, garden)
}

/// Ben, on version 1, prepares Garden's creation, which storage refuses. It
/// lands after his app updates, once Ana has raised the store and deleted the
/// history of version 1.
async fn make_below_the_store(group: &Group) -> (Device, Device, CircleId) {
    group.raises.store(true, SeqCst);
    let (ana, ben) = group.admitted().await;
    let own = private_circle(&ben).await;
    ben.sync.operations().administer(StoreChange::DeleteCircle { circle: own }).await.unwrap();
    ben.sync.pass().await.unwrap();
    ben.storage.set_faults(Faults { refuse_writes: true, ..Faults::none() }).await;
    let steps = ben.invites().operation_steps();
    let (garden, creation) = ben
        .database()
        .write_as(move |sql| steps.create_circle(&sql, "Garden".into()))
        .await
        .unwrap();
    // The pass prepares the entry at version 1 and can't claim its slot, which
    // the creation's record keeps.
    ben.sync.pass().await.unwrap();
    let refused =
        ben.database().operation_pending::<PendingRecord>(creation).await.unwrap().unwrap();
    assert!(
        matches!(refused.reason, PendingReason::Storage { failure: StorageFailure::Network, .. }),
        "{refused:?}"
    );
    ben.storage.set_faults(Faults::none()).await;
    let ana = delete_version_1(group, ana).await;
    let applied = ben.database().applied_slot().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > applied + 1);
    let faults = refuse_snapshots(group, &ben, &[Audience::Circle(garden)]);
    ben.storage.set_faults(faults).await;
    let ben = group.reopen(ben).await;
    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    assert!(ben.database().store_state().await.unwrap().circles.contains_key(&garden));
    (ana, ben, garden)
}

/// Run passes of `device`, and count the markers it queued for rebuilds.
async fn markers_over_passes(device: &Device) -> usize {
    let mut markers = BTreeSet::new();
    for _ in 0..6 {
        device.sync.pass().await.unwrap();
        markers.extend(
            device
                .database()
                .rebuilds_waiting()
                .await
                .unwrap()
                .into_values()
                .filter_map(|wait| wait.marker),
        );
    }
    markers.len()
}

/// `device` holds `circle` at version 2, waiting for nothing, with no marker
/// sent to get there.
async fn holds_without_a_rebuild(device: &Device, circle: CircleId) {
    assert_eq!(markers_over_passes(device).await, 0);
    assert!(device.database().rebuilds_waiting().await.unwrap().is_empty());
    let state = device.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(circle)), 2);
}

/// A new installation of `member`'s, registered from the floor.
async fn new_device(group: &Group, member: &Device) -> Device {
    group.joining.store(true, SeqCst);
    let device = group.laptop(member).await;
    group.joining.store(false, SeqCst);
    device
}

async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Dan asked to join from the app at version 1, updated, and Ana admits him:
/// the version his request named is below the store's, so his circle starts at
/// the store's, and he reads and writes it.
#[tokio::test]
async fn a_person_admitted_at_a_base_below_the_store_reads_and_writes_their_circle() {
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let ana = group.created().await;
    let ana = delete_version_1(&group, ana).await;
    group.joining.store(true, SeqCst);
    let dan = group.device(4).await;
    group.joining.store(false, SeqCst);
    admit_as_admin(&group, ana.sync.operations(), &dan, &dan.identity).await;
    publish_floor(&group, &ana, 2).await;
    dan.sync.pass().await.unwrap();
    let own = private_circle(&dan).await;
    holds_without_a_rebuild(&dan, own).await;
    pin(dan.database(), PIN, own, "Dan's").await;
    assert_eq!(markers_over_passes(&dan).await, 0);
    assert_eq!(pins(dan.database()).await, [(PIN.to_string(), "Dan's".to_string())]);
    assert!(dan.database().lost_values().await.unwrap().is_empty());
    close(&[&ana, &dan]).await;
}

/// Ben's new device loads a floor written after Garden's creation, and reads
/// the row his updated app wrote into Garden, though his first device never
/// raised it.
#[tokio::test]
async fn a_new_device_reads_a_circle_whose_creation_was_prepared_before_the_update() {
    let group = group_keeping_keys();
    let (ana, ben, garden) = made_below_the_store(&group).await;
    ana.sync.pass().await.unwrap();
    let made = ana.database().applied_slot().await.unwrap();
    // Garden holds no row yet: a floor passes its creation with no snapshot
    // of it.
    publish_floor(&group, &ana, 2).await;
    assert!(ana.stored_floor().await.header.at >= made);
    pin(ben.database(), PIN, garden, "Ben's").await;
    ben.sync.pass().await.unwrap();
    let laptop = new_device(&group, &ben).await;
    holds_without_a_rebuild(&laptop, garden).await;
    assert_eq!(pins(laptop.database()).await, [(PIN.to_string(), "Ben's".to_string())]);
    close(&[&ana, &ben, &laptop]).await;
}

/// Ana reads Garden's creation while she can't read Garden, and applies the
/// slot that adds her as the next one.
#[tokio::test]
async fn a_member_added_to_such_a_circle_reads_it() {
    let group = group_keeping_keys();
    let (ana, ben, garden) = made_below_the_store(&group).await;
    ana.sync.pass().await.unwrap();
    pin(ben.database(), PIN, garden, "Ben's").await;
    ben.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: garden, member: ana.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    holds_without_a_rebuild(&ana, garden).await;
    assert_eq!(pins(ana.database()).await, [(PIN.to_string(), "Ben's".to_string())]);
    close(&[&ana, &ben]).await;
}

/// A device reopens with a wait recorded for Garden, which it holds no part
/// of since the wait passes them unread: the wait ends, and the parts load.
#[tokio::test]
async fn a_wait_recorded_for_such_a_circle_ends() {
    let group = group_keeping_keys();
    let (ana, ben, garden) = made_below_the_store(&group).await;
    publish_floor(&group, &ana, 2).await;
    let laptop = new_device(&group, &ben).await;
    laptop.sync.pass().await.unwrap();
    laptop
        .database()
        .rebuild_wait_fixture::<PendingRecord>(Audience::Circle(garden), group.clock.now())
        .unwrap();
    let recorded = laptop.database().rebuilds_waiting().await.unwrap()[&Audience::Circle(garden)];
    assert!(recorded.marker.is_some());
    pin(ben.database(), PIN, garden, "Ben's").await;
    ben.sync.pass().await.unwrap();
    let laptop = group.reopen(laptop).await;
    // The wait's own marker was queued when it was recorded; no other is.
    for _ in 0..4 {
        laptop.sync.pass().await.unwrap();
        let waiting = laptop.database().rebuilds_waiting().await.unwrap();
        assert!(waiting.values().all(|marker| *marker == recorded), "{waiting:?}");
    }
    holds_without_a_rebuild(&laptop, garden).await;
    assert_eq!(pins(laptop.database()).await, [(PIN.to_string(), "Ben's".to_string())]);
    close(&[&ana, &ben, &laptop]).await;
}

/// The store's history goes on being deleted while such a circle has no raise.
#[tokio::test]
async fn the_floor_advances_past_a_circle_made_below_the_store() {
    let group = group_keeping_keys();
    let (ana, ben, _garden) = made_below_the_store(&group).await;
    ana.sync.pass().await.unwrap();
    let made = ana.database().applied_slot().await.unwrap();
    publish_floor(&group, &ana, 2).await;
    publish_floor(&group, &ana, 4).await;
    let first = ana.stored_floor().await.header.first.get();
    assert!(first > made, "first {first} holds below slot {made}");
    close(&[&ana, &ben]).await;
}
