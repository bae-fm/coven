//! What a restore or an unlock answers past a floor (§12.3, §13.1): a
//! replaced pair fails as replaced and a removed member as removed, whether
//! it reads the slots or a floor written past the change, and a member who
//! is still in the store goes on.

#![cfg(feature = "test-utils")]
use coven_crypto::MemberIdentity;
use coven_foundation::clock::Clock;
use coven_foundation::id_source::KeyId;
use coven_merge::Audience;
use coven_sync::test_support::group::{insert, Device, Group};
use coven_sync::SyncError;

/// §12.3 and §13.1: Ana replaces her own pair, and her store's history
/// ages until retention writes a floor past the replacement. A restore from
/// her old code reads that floor, whose copies for her are sealed to her new
/// pair only, and fails as replaced, as it does when it reads the slots
/// from the first and finds the replacement there.
#[tokio::test]
async fn a_replaced_pair_restores_as_replaced_past_a_floor() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let old = ana.identity.clone();
    ana.sync.keys().replace_member_keys().await.unwrap();
    for day in 1..=3 {
        group.clock.set(
            std::time::UNIX_EPOCH
                + coven_sync_base::GRACE * day
                + std::time::Duration::from_secs(1),
        );
        ana.sync.pass().await.unwrap();
    }
    let floor = coven_storage::ObjectPath::floor(group.store);
    assert!(
        coven_storage::Storage::status(&group.storage, &floor).await.unwrap().is_some(),
        "retention wrote a floor"
    );
    let laptop = group.newcomer(old.clone(), group.storage.for_device()).await;
    let restored = laptop.sync.sequence().unlock().await;
    assert!(
        matches!(&restored, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == old.member()),
        "{restored:?}"
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// §13.1: a phone holds Ben's member id with a pair history never bound, and
/// the store's floor was written before Ana admitted Ben, so only the slot of
/// his admission names him. Each scan of the phone reports the replacement.
#[tokio::test]
async fn a_second_scan_reports_a_replacement_only_a_slot_above_the_floor_shows() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    // A day past the grace period, retention writes the store's first floor.
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let ben = group.device(2).await;
    // The admission alone, with no pass after it to write a later floor.
    coven_sync::test_support::operations::admit_as_admin(
        &group,
        ana.sync.operations(),
        &ben,
        &ben.identity,
    )
    .await;
    let other = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    let phone = group.newcomer(other.clone(), group.storage.for_device()).await;
    for identity in [&ben.identity, &other] {
        let routing = coven_sync_objects::floor_object::routed_keys(
            phone.database(),
            &phone.storage,
            &coven_storage::ObjectPath::floor(group.store),
            identity,
        )
        .await
        .unwrap()
        .expect("retention wrote a floor");
        assert!(routing.keys.is_empty() && !routing.naming.other_pair, "the floor names Ben");
    }
    for scan in ["first", "second"] {
        let unlocked = phone.sync.sequence().unlock().await;
        assert!(
            matches!(&unlocked, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == other.member()),
            "{scan} scan: {unlocked:?}"
        );
    }
    for device in [&ana, &ben, &phone] {
        device.database().close().await.unwrap();
    }
}

/// `device`'s installation, with what it applied, opened again with store
/// custody that holds no key (§12.4).
async fn without_store_keys(group: &Group, device: Device) -> Device {
    device.database().close().await.unwrap();
    group.open_with(device._temp, device.identity, None, group.storage.for_device()).await
}

/// The newest store key `device` applied.
async fn store_key(device: &Device) -> KeyId {
    let history = device.history().await;
    let newest = history.introductions.iter().rev().find(|intro| intro.audience == Audience::Store);
    newest.expect("creation introduced a store key").key
}

/// What the stored floor routes to `member`.
async fn floor_routing(
    group: &Group,
    reader: &Device,
    member: &MemberIdentity,
) -> coven_sync_objects::floor_object::FloorRouting {
    coven_sync_objects::floor_object::routed_keys(
        reader.database(),
        &group.storage,
        &coven_storage::ObjectPath::floor(group.store),
        member,
    )
    .await
    .unwrap()
    .expect("retention wrote a floor")
}

/// Whether storage still holds slot `number`.
async fn kept(group: &Group, number: u64) -> bool {
    let path = coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    coven_storage::Storage::status(&group.storage, &path).await.unwrap().is_some()
}

/// The keys the kept slots through `head` seal copies of to `pair`.
async fn kept_copies(group: &Group, head: u64, pair: &MemberIdentity) -> Vec<KeyId> {
    use coven_format::sealed_slot::SlotObjectPrefix;
    let mut keys = Vec::new();
    for number in 1..=head {
        if !kept(group, number).await {
            continue;
        }
        let path = coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
        let bytes = coven_storage::Storage::read(&group.storage, &path).await.unwrap();
        let length = SlotObjectPrefix::length(&bytes).unwrap();
        let prefix = SlotObjectPrefix::decode(&bytes[..length]).unwrap();
        let copies = prefix.kind.boxes().filter(|(_, copy)| copy.routing.held_by(pair));
        keys.extend(copies.map(|(_, copy)| copy.routing.key));
    }
    keys
}

/// Ana removes `member`, and her next pass rotates the store key past them.
async fn remove(ana: &Device, member: coven_foundation::id_source::MemberId) {
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::RemoveMember { member })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
}

/// Ana snapshots the store, and her next pass writes a floor naming the
/// snapshot, sealed with her newest store key.
async fn snapshot_into_a_floor(group: &Group, ana: &Device) -> KeyId {
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    let key = store_key(ana).await;
    assert_eq!(floor_routing(group, ana, &ana.identity).await.key, key);
    key
}

/// Move the group's clock past the grace period, and run the pass that
/// writes the floor and deletes what it covers.
async fn age(group: &Group, ana: &Device) {
    group.clock.set(group.clock.now() + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
}

/// §13.1: Ana removes Ben and the floor is sealed with the key that follows,
/// while every slot is still kept. Ben's phone, which lost its store keys,
/// opens the older key from his admission's slot and lacks the floor's. No
/// copy of the floor's key names Ben, so the unlock fails as removed.
#[tokio::test]
async fn a_removed_member_unlocks_as_removed_while_the_removal_is_kept() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let first_key = store_key(&ana).await;
    let applied = ben.through().await;
    remove(&ana, ben.identity.member()).await;
    assert_ne!(snapshot_into_a_floor(&group, &ana).await, first_key);
    assert!(kept(&group, applied + 1).await, "no time passed");
    let phone = without_store_keys(&group, ben).await;
    let unlocked = phone.sync.sequence().unlock().await;
    assert!(
        matches!(&unlocked, Err(SyncError::Removed(coven_database::Removal::Member))),
        "{unlocked:?}"
    );
    for device in [&ana, &phone] {
        device.database().close().await.unwrap();
    }
}

/// How Ben's phone loses its place while it is away.
#[derive(Clone, Copy)]
enum Left {
    Removed,
    Replaced,
}

/// §13.1: Ben's phone applies the store, then stays away while retention
/// deletes the slot after the last one it applied, the store key rotates to
/// K2 with a copy for Ben, he leaves, and the store key rotates to K3, which
/// seals the floor. A kept slot still carries the K2 copy, so the unlock
/// opens K2 and lacks K3. It answers from the copies of K3: none names a
/// removed Ben, and the one for a replaced Ben names his new pair.
async fn unlocks_with_an_older_key_in_a_kept_slot(left: Left) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let applied = ben.through().await;
    let pair = ben.identity.clone();
    insert(ana.database(), "a", "after Ben's last pass").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    age(&group, &ana).await;
    assert!(!kept(&group, applied + 1).await, "retention deleted it");
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let second = store_key(&ana).await;
    match left {
        Left::Removed => remove(&ana, pair.member()).await,
        Left::Replaced => {
            let new = coven_format::test_utils::keys_from_seed(12);
            ana.invites().replace_member_keys_for(pair.member(), new.public_keys()).await.unwrap();
        }
    }
    let third = snapshot_into_a_floor(&group, &ana).await;
    assert_ne!(third, second);
    assert!(kept_copies(&group, ana.through().await, &pair).await.contains(&second));
    let phone = without_store_keys(&group, ben).await;
    let unlocked = phone.sync.sequence().unlock().await;
    let answered = match left {
        Left::Removed => {
            matches!(&unlocked, Err(SyncError::Removed(coven_database::Removal::Member)))
        }
        Left::Replaced => matches!(&unlocked,
            Err(SyncError::MemberKeysReplaced { member, by: None }) if *member == pair.member()),
    };
    assert!(answered, "{unlocked:?}");
    for device in [&ana, &phone] {
        device.database().close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    unlocks_with_an_older_key_in_a_kept_slot;
    a_removed_member_unlocks_as_removed_with_an_older_key_in_a_kept_slot(Left::Removed);
    a_replaced_pair_unlocks_as_replaced_with_an_older_key_in_a_kept_slot(Left::Replaced);
}

/// §13.1: Ben is removed and the floor is sealed with the key that follows.
/// Carol is still a member: a copy of that key names her, so her phone, which
/// lost its store keys, unlocks and reads to the end.
#[tokio::test]
async fn a_member_in_the_store_unlocks_past_a_floor_under_a_rotated_key() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let first_key = store_key(&ana).await;
    remove(&ana, ben.identity.member()).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    age(&group, &ana).await;
    assert!(!kept(&group, 1).await, "retention deleted the first slot");
    assert_ne!(floor_routing(&group, &ana, &carol.identity).await.key, first_key);
    let phone = without_store_keys(&group, carol).await;
    phone.sync.sequence().unlock().await.unwrap();
    assert_eq!(phone.through().await, ana.through().await);
    for device in [&ana, &ben, &phone] {
        device.database().close().await.unwrap();
    }
}

/// §13.1: the floor was written before Ana admitted Ben, so no copy in it
/// names him. The slot of his admission is kept, and his phone, which applied
/// it and lost its store keys, scans through it and unlocks.
#[tokio::test]
async fn a_member_admitted_after_the_floor_unlocks_from_a_kept_slot() {
    let group = Group::new();
    let ana = group.created().await;
    age(&group, &ana).await;
    let ben = group.device(2).await;
    coven_sync::test_support::operations::admit_as_admin(
        &group,
        ana.sync.operations(),
        &ben,
        &ben.identity,
    )
    .await;
    // He reads his admission and sends nothing, so no later floor is written.
    ben.read_forward().await;
    let routing = floor_routing(&group, &ana, &ben.identity).await;
    assert!(routing.keys.is_empty() && !routing.naming.other_pair, "the floor names Ben");
    let phone = without_store_keys(&group, ben).await;
    phone.sync.sequence().unlock().await.unwrap();
    for device in [&ana, &phone] {
        device.database().close().await.unwrap();
    }
}

/// §13.1: retention moves the floor while Ben's phone scans. The phone has
/// read a floor written before Ana admitted him, and the floor written next
/// deletes the slot of his admission before the phone gets there. The miss
/// makes it read the floor again, which carries his copy, and it unlocks.
#[tokio::test]
async fn a_floor_that_passes_the_admission_during_the_scan_is_read_again() {
    let group = Group::new();
    let ana = group.created().await;
    age(&group, &ana).await;
    let ben = group.device(2).await;
    coven_sync::test_support::operations::admit_as_admin(
        &group,
        ana.sync.operations(),
        &ben,
        &ben.identity,
    )
    .await;
    ben.read_forward().await;
    let admission = ben.through().await;
    let (writer, number) = ana.stored_floor().await.body();
    let first_floor = coven_storage::ObjectPath::floor_body(group.store, writer, number.into());
    let phone = without_store_keys(&group, ben).await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    phone.storage.hold_next_read(first_floor, started, held).await;
    let moving = async {
        observed.await.unwrap();
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        age(&group, &ana).await;
        assert!(!kept(&group, admission).await, "retention deleted the admission");
        release.send(()).unwrap();
    };
    let (unlocked, ()) = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
        tokio::join!(phone.sync.sequence().unlock(), moving)
    })
    .await
    .unwrap();
    unlocked.unwrap();
    for device in [&ana, &phone] {
        device.database().close().await.unwrap();
    }
}

/// §13.1: Ben's old code on an empty laptop, after his keys were replaced and
/// then he was removed. Kept slots carry a copy of one older store key for
/// his old pair and of a later one for his new pair, and the floor's key
/// names him with no pair. The laptop applied no history that names him, so
/// it reports the key it lacks, and a second scan on the same installation,
/// which starts past those slots, answers the same.
#[tokio::test]
async fn a_removed_members_code_on_an_empty_installation_lacks_the_key() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let old = ben.identity.clone();
    let new = MemberIdentity::new(old.member(), coven_format::test_utils::keys_from_seed(12));
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    age(&group, &ana).await;
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let second = store_key(&ana).await;
    ana.invites().replace_member_keys_for(old.member(), new.keys().public_keys()).await.unwrap();
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let third = store_key(&ana).await;
    remove(&ana, old.member()).await;
    let fourth = snapshot_into_a_floor(&group, &ana).await;
    let head = ana.through().await;
    assert!(kept_copies(&group, head, &old).await.contains(&second));
    assert!(kept_copies(&group, head, &new).await.contains(&third));
    let laptop = group.newcomer(old, group.storage.for_device()).await;
    for scan in ["first", "second"] {
        let unlocked = laptop.sync.sequence().unlock().await;
        assert!(
            matches!(&unlocked, Err(SyncError::KeyUnavailable { key, .. }) if *key == fourth),
            "{scan} scan: {unlocked:?}"
        );
    }
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}
