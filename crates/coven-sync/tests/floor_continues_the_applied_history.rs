//! A floor's history, a load and a rebuild go on from the history the device
//! applied: they have each admin change, admission and key copy that it has
//! through its applied slot (§16.4, §16.5, §18.3).
#![cfg(feature = "test-utils")]
mod applied_history;

use applied_history::*;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::BuildId;
use coven_format::{
    admin::StoreChange,
    sealed_slot::{BoundedSlot, SlotKind, SlotObjectPrefix},
    sequence::{SlotFrame, SlotHeader, SnapshotAnnouncement},
};
use coven_foundation::id_source::{DeviceId, IdSource, KeyId, MemberId};
use coven_merge::{slot, Audience};
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::*;
use coven_sync::SequenceStatus;
use coven_sync_objects::slot_object;
use std::time::Duration;

/// The D9 kind bytes of the slots that are compared (format.md D9).
const ADMIN: u8 = 0;
const KEY_COPY: u8 = 2;
const ADMISSION: u8 = 4;

/// Ana, Ben and Carol in a store with a snapshot of it, after Ana removed
/// Carol, and Carol's installation as it was before that, going on alone.
struct Removed {
    group: Group,
    ana: Device,
    ben: Device,
    /// Carol's installation, over a copy of the storage from before her
    /// removal.
    alone: Device,
    /// The slot of her removal, which Ben has applied.
    removal: u64,
    /// The last slot the snapshot from before her removal covers.
    covers: u64,
}

async fn carol_removed() -> Removed {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    // The large note makes the snapshot large, so the slots after it ask for
    // no other one (§16.2).
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    for device in [&ben, &carol, &ana] {
        device.sync.pass().await.unwrap();
    }
    let (_, _, covers) = store_snapshot(&group, &ana).await;
    let (carol, alone) = parts_from(&group, carol).await;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: carol.identity.member() })
        .await
        .unwrap();
    for device in [&ana, &ben, &ana, &ben] {
        device.sync.pass().await.unwrap();
    }
    let removal = ana.history().await.removal(carol.device_id()).unwrap().0.get();
    assert!(covers < removal && removal <= applied(&ben).await);
    carol.database().close().await.unwrap();
    Removed { group, ana, ben, alone, removal, covers }
}

/// Carol, removed, writes a floor from her own branch of the sequence in the
/// place of the store's objects: Ben's pass refuses it for its path and
/// changes nothing, and with the store's own objects back his write goes out.
#[tokio::test]
async fn a_floor_that_undoes_a_removal_changes_nothing() {
    let Removed { group, ana, ben, alone, .. } = carol_removed().await;
    let through = applied(&ben).await;
    floor_past(&group, &alone, through).await;
    insert(ben.database(), "local", "unsent").await;
    let floor = alone.stored_floor().await;
    let (_, _, covers) = store_snapshot(&group, &alone).await;
    assert!(floor.header.first.get() > through + 1, "{:?}", floor.header);
    assert!(covers >= floor.header.first.get() - 1 && floor.header.at >= covers);
    let own = copy_of(&group).await;
    put_in_place(&group, &alone.storage).await;

    let before = held(&ben).await;
    let result = ben.sync.pass().await;
    assert_refused(&result, &ObjectPath::floor(group.store));
    assert_eq!(held(&ben).await, before);

    put_in_place(&group, &own).await;
    assert!(matches!(ben.sync.pass().await.unwrap(), SequenceStatus::Synced { .. }));
    ana.sync.pass().await.unwrap();
    assert!(rows(ana.database()).await.iter().any(|(id, _)| id == "local"));
    close(&[&ana, &ben, &alone]).await;
}

/// Another history of a store with the same id and first key, made by another
/// person who admits Ben, is refused at its floor, and with the store's own
/// objects back his write goes out.
#[tokio::test]
async fn a_floor_of_another_history_changes_nothing() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert(ana.database(), "a", "of this store").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let through = applied(&ben).await;

    let other = Group::new();
    assert_eq!(other.store, group.store);
    // The other store's installations and members take other ids.
    for _ in 0..16 {
        other.ids.new_id();
    }
    let creator = other.device(4).await;
    other.create(&creator).await;
    let (temp, _) = other.directory();
    let admitted = other.open(temp, ben.identity.clone()).await;
    other.admit(&creator, &admitted).await;
    floor_past(&other, &creator, through).await;
    assert!(creator.stored_floor().await.header.first.get() > through + 1);
    insert(ben.database(), "local", "unsent").await;
    let own = copy_of(&group).await;
    put_in_place(&group, &other.storage).await;

    let before = held(&ben).await;
    let result = ben.sync.pass().await;
    assert_refused(&result, &ObjectPath::floor(group.store));
    assert_eq!(held(&ben).await, before);

    put_in_place(&group, &own).await;
    assert!(matches!(ben.sync.pass().await.unwrap(), SequenceStatus::Synced { .. }));
    ana.sync.pass().await.unwrap();
    assert!(rows(ana.database()).await.iter().any(|(id, _)| id == "local"));
    close(&[&ana, &ben, &creator, &admitted]).await;
}

/// Ben's reload is journaled with the store snapshot from before the removal.
/// Carol's floor names that snapshot, and her branch parts from the applied
/// history after it: the slot of the removal, which storage supplies, is
/// refused.
#[tokio::test]
async fn a_later_floor_that_parts_after_its_snapshot_is_refused() {
    let Removed { group, ana, ben, alone, removal, covers } = carol_removed().await;
    let (snapshot, _, _) = store_snapshot(&group, &ana).await;
    journal_reload(&ben, snapshot).await;
    let target = applied(&ben).await;

    write_to(&alone, target + 1).await;
    group.clock.set(past_grace());
    alone.retain_sequence().await.unwrap();
    let floor = alone.stored_floor().await;
    let (_, announced, named) = store_snapshot(&group, &alone).await;
    assert_eq!(named, covers);
    assert_eq!(floor.header.snapshots[0].get(), announced);
    assert!(floor.header.first.get() <= covers + 1 && floor.header.at > target);
    put_in_place(&group, &alone.storage).await;
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();

    let before = held(&ben).await;
    let asked = asked_for(&ben, &slot_path(&group, removal));
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert_refused(&result, &slot_path(&group, removal));
    assert!(asked_for(&ben, &slot_path(&group, removal)) > asked);
    assert_eq!(held(&ben).await, before);
    close(&[&ana, &ben, &alone]).await;
}

/// Slots of Carol's branch replace the slots from her removal on, and no floor
/// is planted: Ben's reload refuses the removal's slot and keeps no copy of
/// what it read, so it completes once the store's own slots are back.
#[tokio::test]
async fn a_reload_over_replaced_slots_changes_nothing() {
    let Removed { group, ana, ben, alone, removal, .. } = carol_removed().await;
    let target = applied(&ben).await;
    // Her write at the removal's slot, made before any slot took her out, and
    // her entries after it.
    insert(alone.database(), "c", "after the removal").await;
    alone.sync.pass().await.unwrap();
    enter_to(&alone, target).await;
    let own = copy_of(&group).await;
    for number in removal..=target {
        put_object(&group, &alone.storage, &slot_path(&group, number)).await;
    }
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();

    let before = held(&ben).await;
    let asked = asked_for(&ben, &slot_path(&group, removal));
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert_refused(&result, &slot_path(&group, removal));
    assert!(asked_for(&ben, &slot_path(&group, removal)) > asked);
    assert_eq!(held(&ben).await, before);

    for number in removal..=target {
        put_object(&group, &own, &slot_path(&group, number)).await;
    }
    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(held(&ben).await, before);
    close(&[&ana, &ben, &alone]).await;
}

/// The same slots are replaced under the rebuild of Garden, which reads them.
/// Garden waits with the refusal of the removal's slot and no snapshot of it
/// is announced, and it rebuilds once the store's own slots are back.
#[tokio::test]
async fn a_rebuild_over_replaced_slots_keeps_its_audience_back() {
    use std::sync::atomic::Ordering::SeqCst;
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: carol.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    pin(ana.database(), EARLY, garden, "before the removal").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    for device in [&ben, &carol, &ana] {
        device.sync.pass().await.unwrap();
    }
    let (carol, alone) = parts_from(&group, carol).await;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: carol.identity.member() })
        .await
        .unwrap();
    for device in [&ana, &ben, &ana, &ben] {
        device.sync.pass().await.unwrap();
    }
    let removal = ana.history().await.removal(carol.device_id()).unwrap().0.get();
    carol.database().close().await.unwrap();
    // Her write goes to the removal's slot, made before any slot took her
    // out, and is stamped before Ben's marker.
    pin(alone.database(), LATE, garden, "after the removal").await;
    alone.sync.pass().await.unwrap();
    group.version.store(2, SeqCst);
    let ben = group.reopen(ben).await;
    let add = StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    // He applies the addition, then sends and reads back his marker.
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(garden)]);

    let target = applied(&ben).await;
    enter_to(&alone, target).await;
    let own = copy_of(&group).await;
    for number in removal..=target {
        put_object(&group, &alone.storage, &slot_path(&group, number)).await;
    }
    ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();

    let announced = ben.history().await.announcements;
    let asked = asked_for(&ben, &slot_path(&group, removal));
    ben.sync.pass().await.unwrap();
    assert!(asked_for(&ben, &slot_path(&group, removal)) > asked);
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(garden)]);
    assert_kept_for_a_slot(&ben, garden).await;
    assert_eq!(ben.history().await.announcements, announced);

    for number in removal..=target {
        put_object(&group, &own, &slot_path(&group, number)).await;
    }
    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    for _ in 0..4 {
        ben.sync.pass().await.unwrap();
    }
    assert_eq!(audiences_waiting(&ben).await, []);
    assert_eq!(pins(ben.database()).await, [(EARLY.to_string(), "before the removal".to_string())]);
    close(&[&ana, &ben, &alone]).await;
}

/// Seal `frame` at the slot `number` of `group`'s storage, as `signer`'s
/// member on `signer`'s device claiming its number `claim`, under `key`.
async fn plant_slot(
    group: &Group,
    signer: &Device,
    number: u64,
    claim: u64,
    key: KeyId,
    ring: &StoreKeyring,
    kind: SlotKind,
    frame: SlotFrame,
) {
    let identity: &MemberIdentity = &signer.identity;
    let path = slot_path(group, number);
    let header = SlotHeader {
        device: signer.device_id(),
        claim,
        author: identity.member(),
        after: number - 1,
    };
    let prefix = SlotObjectPrefix { format: coven_format::FormatVersion::CURRENT, key, kind };
    let bytes = slot_object::seal_bounded(&path, &header, &frame, prefix, ring, identity).unwrap();
    group.storage.plant(&path, &bytes).await.unwrap();
}

/// The store key `device` seals what it sends under, and its keyring.
async fn sending(device: &Device, member: MemberId) -> (KeyId, StoreKeyring) {
    let ring = device.ring();
    let key = device.history().await.sending_key(&ring, member, &Audience::Store).unwrap();
    (key, ring)
}

/// Carol, still a member, announces a store snapshot whose body comes from a
/// branch without the removal of Dan, and Ben applies the announcement. His
/// reload refuses the snapshot.
#[tokio::test]
async fn a_reload_from_a_snapshot_that_leaves_out_a_removal_changes_nothing() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let dan = group.device(4).await;
    group.admit(&ana, &dan).await;
    // A snapshot large enough that the slots after it ask for no other one.
    insert_large_note(ana.database(), "a").await;
    for device in [&ana, &ben, &carol, &ana] {
        device.sync.pass().await.unwrap();
    }
    let (carol, alone) = parts_from(&group, carol).await;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: dan.identity.member() })
        .await
        .unwrap();
    for device in [&ana, &ben, &ana, &ben] {
        device.sync.pass().await.unwrap();
    }
    let removal = ana.history().await.removal(dan.device_id()).unwrap().0.get();

    write_to(&alone, removal + 1).await;
    alone.sync.operations().snapshot(Audience::Store).await.unwrap();
    let (snapshot, branch_slot, covers) = store_snapshot(&group, &alone).await;
    let announcement: SnapshotAnnouncement =
        alone.history().await.announcements[&slot(branch_slot)].clone();
    write_to(&ana, covers).await;
    ben.sync.pass().await.unwrap();
    let number = applied(&ana).await + 1;
    assert_eq!(applied(&ben).await + 1, number);
    assert!(removal <= covers && covers < number);
    put_object(&group, &alone.storage, &snapshot).await;
    let original =
        alone.storage.read_object(&slot_path(&group, branch_slot), None).await.unwrap().bytes;
    let sealed = BoundedSlot::decode(&original).unwrap();
    let (header, _) =
        slot_object::bounded_plaintext(&original, &slot_path(&group, branch_slot), &alone.ring())
            .unwrap();
    plant_slot(
        &group,
        &carol,
        number,
        header.claim,
        sealed.prefix.key,
        &alone.ring(),
        SlotKind::Announcement,
        SlotFrame::Announcement(announcement.clone()),
    )
    .await;
    ben.sync.pass().await.unwrap();
    assert_eq!(ben.history().await.announcements[&slot(number)], announcement);

    let before = held(&ben).await;
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert_refused(&result, &snapshot);
    assert_eq!(held(&ben).await, before);
    close(&[&ana, &ben, &carol, &dan, &alone]).await;
}

/// Cy's app, past a raise of the store no one made, keeps the store back for
/// its rebuild after loading a floor, and loads a second floor while it waits.
#[tokio::test]
async fn a_device_that_keeps_the_store_back_loads_a_second_floor() {
    use std::sync::atomic::Ordering::SeqCst;
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let (ana, cy) = group.admitted().await;
    let first_applied = applied(&cy).await;
    group.version.store(2, SeqCst);
    let cy = group.reopen(cy).await;
    insert(ana.database(), EARLY, "before").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    insert(ana.database(), "b", "more").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(past_grace());
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > first_applied + 1);
    cy.read_forward().await;
    assert!(audiences_waiting(&cy).await.contains(&Audience::Store));

    let rename = StoreChange::RenameStore { name: "Household".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    cy.read_forward().await;
    let through = applied(&cy).await;
    insert(ana.database(), LATE, "after").await;
    ana.sync.pass().await.unwrap();
    write_to(&ana, through + 2).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(past_grace() + coven_sync_base::GRACE + Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    let second = ana.stored_floor().await;
    assert!(second.header.first.get() > through + 1, "{:?}", second.header);
    cy.read_forward().await;
    assert!(applied(&cy).await >= second.header.at);
    assert!(audiences_waiting(&cy).await.contains(&Audience::Store));
    for _ in 0..6 {
        cy.sync.pass().await.unwrap();
    }
    assert_eq!(audiences_waiting(&cy).await, []);
    // Ana, on the old app, reads nothing past Cy's raise.
    assert_eq!(rows(cy.database()).await, rows(ana.database()).await);
    close(&[&ana, &cy]).await;
}

/// The slot kinds of the originals `device` keeps after slot `after`, each
/// with its slot.
async fn kinds_after(device: &Device, after: u64) -> Vec<(u64, u8)> {
    device
        .database()
        .kept_slots()
        .await
        .unwrap()
        .into_iter()
        .map(|kept| kept.into_original())
        .filter(|original| original.slot.get() > after)
        .map(|original| {
            let kind = BoundedSlot::decode(&original.object).unwrap().prefix.kind.tag();
            (original.slot.get(), kind)
        })
        .collect()
}

async fn keeps(device: &Device, number: u64) -> bool {
    let kept = device.database().kept_slots().await.unwrap();
    kept.iter().any(|kept| kept.original().slot.get() == number)
}

/// Ben loads a floor, applies an admission, a key copy, a refused admin entry
/// and a refused announcement, and returns to a second floor whose writer has
/// forgotten an announcement that he still has.
#[tokio::test]
async fn a_device_loads_a_second_floor_after_the_first() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert(ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let (_, forgotten, _) = store_snapshot(&group, &ana).await;
    let through = applied(&ben).await;
    floor_past(&group, &ana, forgotten).await;
    assert!(ana.stored_floor().await.header.first.get() > through + 1);
    ben.read_forward().await;
    assert!(keeps(&ben, forgotten).await);
    let loaded = applied(&ben).await;
    ana.sync.pass().await.unwrap();

    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    for device in [&ana, &carol, &ana] {
        device.sync.pass().await.unwrap();
    }
    let ana_member = ana.identity.member();
    let (key, ring) = sending(&ana, ana_member).await;
    let refused_entry = applied(&ana).await + 1;
    plant_slot(
        &group,
        &carol,
        refused_entry,
        1000,
        key,
        &ring,
        SlotKind::Admin,
        SlotFrame::Admin(StoreChange::RemoveDevice { device: DeviceId(9999) }),
    )
    .await;
    ana.sync.pass().await.unwrap();
    let (_, at, _) = store_snapshot(&group, &ana).await;
    let mut stale = ana.history().await.announcements[&slot(at)].clone();
    stale.covers = 1;
    let mut file = stale.files()[0].clone();
    (file.device, file.after, file.through) = (carol.device_id(), 0, 1);
    stale.content = coven_format::sequence::SnapshotContent::Ordinary(vec![file]);
    let refused_announcement = applied(&ana).await + 1;
    plant_slot(
        &group,
        &carol,
        refused_announcement,
        1001,
        key,
        &ring,
        SlotKind::Announcement,
        SlotFrame::Announcement(stale),
    )
    .await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    assert!(applied(&ben).await >= refused_announcement);
    let kinds = kinds_after(&ben, loaded).await;
    assert!(kinds.iter().any(|(_, kind)| *kind == ADMISSION), "an admission: {kinds:?}");
    assert!(kinds.iter().any(|(_, kind)| *kind == KEY_COPY), "a key copy: {kinds:?}");
    assert!(kinds.contains(&(refused_entry, ADMIN)), "{kinds:?}");
    assert!(!keeps(&ben, refused_announcement).await);

    let through = applied(&ben).await;
    write_to(&ana, through + 2).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(past_grace() + coven_sync_base::GRACE + Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    ana.sync.pass().await.unwrap();
    let second = ana.stored_floor().await;
    assert!(second.header.first.get() > through + 1, "{:?}", second.header);
    assert!(!keeps(&ana, forgotten).await, "the writer forgot the announcement");
    assert!(keeps(&ben, forgotten).await, "the returning device still has it");

    ben.sync.pass().await.unwrap();
    assert!(applied(&ben).await >= second.header.at);
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    close(&[&ana, &ben, &carol]).await;
}

/// Ben's reload is journaled, admin and key-copy slots lie between the
/// snapshot it selected and his applied slot, and a later floor names that
/// snapshot: the reload completes over his kept copies of those slots, or
/// over the slots from storage once he has forgotten them.
async fn reload_under_a_later_floor(forget: bool) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    insert_large_note(ana.database(), "a").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let (snapshot, _, covers) = store_snapshot(&group, &ana).await;
    // A circle's creation, a member added to it and a replaced key of it, all
    // after the snapshot. A replaced store key would hold the floor back until
    // the next store snapshot (§16.4).
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: carol.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    ana.sync.keys().rotate_key(Audience::Circle(garden)).await.unwrap();
    for device in [&ana, &carol, &ana, &ben] {
        device.sync.pass().await.unwrap();
    }
    let target = applied(&ben).await;
    let kinds = kinds_after(&ben, covers).await;
    assert!(kinds.iter().any(|(_, kind)| *kind == ADMIN), "an admin entry: {kinds:?}");
    assert!(kinds.iter().any(|(_, kind)| *kind == KEY_COPY), "a key copy: {kinds:?}");
    journal_reload(&ben, snapshot).await;

    write_to(&ana, target + 1).await;
    group.clock.set(past_grace());
    ana.retain_sequence().await.unwrap();
    let floor = ana.stored_floor().await;
    let (_, _, named) = store_snapshot(&group, &ana).await;
    assert_eq!(named, covers);
    assert!(floor.header.first.get() <= covers + 1 && floor.header.at > target);
    if forget {
        ben.database().forget_slot_inputs_below(slot(target + 1)).await.unwrap();
    }
    // The first slot after the snapshot, which the reload reads.
    let first_after = slot_path(&group, covers + 1);
    let asked = asked_for(&ben, &first_after);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(asked_for(&ben, &first_after) > asked, forget);
    assert_eq!(applied(&ben).await, target);
    assert!(ben
        .database()
        .operations()
        .await
        .unwrap()
        .iter()
        .all(|record| record.kind != "sequence-reload"));
    close(&[&ana, &ben, &carol]).await;
}

#[tokio::test]
async fn a_reload_takes_a_later_floor_whose_snapshot_covers_less() {
    reload_under_a_later_floor(false).await;
}

#[tokio::test]
async fn a_reload_that_forgot_its_slots_takes_a_later_floor_whose_snapshot_covers_less() {
    reload_under_a_later_floor(true).await;
}
