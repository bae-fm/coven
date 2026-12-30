//! A waiting join's scan of the sequence and its check of the request, after
//! retention deleted the slots below a floor, when storage refuses a read and
//! with key copies for another pair of the joining member, against the Lean
//! model's `JoinScan` (§13.2).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_foundation::clock::FixedClock;
use coven_merge::Audience;
use coven_storage::{
    test_utils::MemoryStorage, CloudProvider, ObjectPath, Storage, StorageFailure,
};
use coven_sync::test_support::group::*;
use coven_sync::test_support::group_invites::{invite, join, Joining, CAROL};
use coven_sync::{InviteAccess, InviteLifetime, JoinOutcome};
use coven_sync_base::test_support::{assert_lean_agrees, LeanCase};
use coven_sync_objects::floor_object::FloorObject;
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn now() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_790_000_000)
}

/// A clock ahead of `now` by more than the grace period.
fn past_grace() -> SystemTime {
    now() + coven_sync_base::GRACE + Duration::from_secs(1)
}

/// A group on Dropbox whose provider reads `provider`'s time and whose own
/// clock reads `deleting`.
fn clocks(provider: SystemTime, deleting: SystemTime) -> Group {
    let mut group = Group::shared();
    group.clock.set(deleting);
    group.storage = MemoryStorage::builder()
        .provider(CloudProvider::Dropbox)
        .clock(Arc::new(FixedClock::new(provider)))
        .build()
        .unwrap();
    group
}

/// Ana's invite for Carol, who joins with it and waits for the approval.
async fn waiting(group: &Group) -> (Device, Joining) {
    let ana = group.device(1).await;
    group.create(&ana).await;
    // The whole pass publishes the floor the scan checks against.
    ana.sync.pass().await.unwrap();
    let invite = invite(&ana).await;
    let mut carol = join(group, &invite).await;
    assert_eq!(
        carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Waiting
    );
    (ana, carol)
}

/// The first checked request among Ana's open invites.
async fn request_of(ana: &Device) -> coven_sync::JoinRequest {
    let open = ana.database().read(coven_sync::Invite::list).await.unwrap();
    open.into_iter().next().unwrap().shown_request().cloned().unwrap()
}

async fn floor(group: &Group, ana: &Device) -> FloorObject {
    FloorObject::read(
        ana.database(),
        &group.storage,
        &ObjectPath::floor(group.store),
        None,
        &mut ana.keys.read().unwrap().unwrap(),
        &ana.identity,
    )
    .await
    .unwrap()
    .unwrap()
}

async fn retained_prefix(group: &Group, ana: &Device) {
    while ana.database().applied_slot().await.unwrap() < 12 {
        ana.sync
            .operations()
            .administer(StoreChange::RenameStore {
                name: format!("Household {}", ana.database().applied_slot().await.unwrap() + 1),
            })
            .await
            .unwrap();
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 4.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    // Every slot is past grace, so the pass also snapshots slot 13, the
    // announcement, before its floor write names that newer snapshot.
    assert_eq!(floor(group, ana).await.header.first.get(), 14);
}

async fn approved_with_retention(
    provider: SystemTime,
    deleting: SystemTime,
    deleted_copy: bool,
) -> LeanCase {
    let group = clocks(provider, deleting);
    let (ana, mut carol) = waiting(&group).await;
    let scanned = carol.device.scanned().await;
    retained_prefix(&group, &ana).await;
    let request = request_of(&ana).await;
    if !deleted_copy {
        // The pass that approves also retains every slot past grace; by the
        // provider's time none is, so Carol's copies stay in the sequence.
        group.clock.set(provider);
    }
    ana.invites().approve_join_request(&request).await.unwrap();
    group.clock.set(deleting);
    let copies: Vec<_> = ana
        .history()
        .await
        .copies
        .iter()
        .filter(|copy| {
            copy.route().audience == Audience::Store && copy.route().held_by(&carol.device.identity)
        })
        .map(|copy| copy.path.slot_number().unwrap().get())
        .collect();
    assert!(!copies.is_empty());
    if deleted_copy {
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ana.sync.pass().await.unwrap();
    }
    let current = floor(&group, &ana).await;
    for copy in &copies {
        assert_eq!(*copy < current.header.first.get(), deleted_copy);
        assert_eq!(
            group
                .storage
                .status(&ObjectPath::slot(group.store, (*copy).try_into().unwrap()))
                .await
                .unwrap()
                .is_none(),
            deleted_copy
        );
        assert_eq!(
            current.copies.iter().any(|original| original.slot.get() == *copy),
            deleted_copy
        );
    }
    assert!(!carol.request.pending(&carol.device.storage).await.unwrap());
    let outcome = carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap();
    assert_eq!(outcome, JoinOutcome::Admitted);
    let input = serde_json::json!({"kind":"joinScan", "first":current.header.first.get(),
        "head":ana.database().applied_slot().await.unwrap(), "captured_at":current.header.at,
        "copies":copies, "others":[], "scanned":scanned.get(), "pending":false,
        "reach":true});
    // The admission registered Carol's phone; it registers nothing itself.
    carol.device.sync.pass().await.unwrap();
    let state = carol.device.database().store_state().await.unwrap();
    assert!(state.devices.contains_key(&carol.device.device_id()));
    for device in [&ana, &carol.device] {
        device.database().close().await.unwrap();
    }
    LeanCase::new(input, serde_json::json!(format!("{outcome:?}")))
}

coven_foundation::test_cases! {
    tokio::test;
    approved_with_retention;
    provider_time_in_1970_does_not_decline_a_joiner_whose_copies_stay(UNIX_EPOCH, now(), false);
    provider_time_in_1970_does_not_decline_a_joiner_whose_copies_are_deleted(UNIX_EPOCH, now(), true);
    a_fast_deleting_clock_does_not_decline_a_joiner_whose_copies_stay(now(), past_grace(), false);
    a_fast_deleting_clock_does_not_decline_a_joiner_whose_copies_are_deleted(now(), past_grace(), true);
}

/// Ana's invite that adds a device to `first`'s member, and Carol's new
/// device that asks with it.
async fn asks_for_another_device(group: &Group, ana: &Device, first: &Joining) -> Joining {
    let invite = ana
        .invites()
        .add_device_for(
            first.request.identity().member(),
            InviteAccess::ProviderAccount { email: CAROL.into() },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
    let second = join(group, &invite).await;
    ana.sync.pass().await.unwrap();
    second
}

/// Ana approves the one request that waits for her.
async fn approve(ana: &Device) {
    ana.sync.pass().await.unwrap();
    ana.invites().approve_join_request(&request_of(ana).await).await.unwrap();
}

/// The model's input for `joining`'s next check, over the floor, if any, and
/// the history Ana's phone reads: the copies for its pair of the floor's
/// sealing key, or of any store key before a floor, and the slots with a copy
/// for another pair of its member.
async fn scan_input(
    group: &Group,
    ana: &Device,
    joining: &Joining,
    pending: bool,
) -> serde_json::Value {
    let identity = &joining.device.identity;
    let path = ObjectPath::floor(group.store);
    let routing = coven_sync_objects::floor_object::routed_keys(
        ana.database(),
        &group.storage,
        &path,
        identity,
    )
    .await
    .unwrap();
    let (first, captured_at) = match routing {
        Some(_) => {
            let current = floor(group, ana).await;
            (current.header.first.get(), current.header.at)
        }
        None => (1, 0),
    };
    let mut own = BTreeSet::new();
    let mut others = BTreeSet::new();
    for copy in &ana.history().await.copies {
        let slot = copy.path.slot_number().unwrap().get();
        if copy.route().held_by(identity) {
            let floors = routing.as_ref().is_none_or(|floor| copy.route().key == floor.key);
            if copy.route().audience == Audience::Store && floors {
                own.insert(slot);
            }
        } else if copy.route().member == identity.member() {
            others.insert(slot);
        }
    }
    assert!(!others.is_empty());
    serde_json::json!({"kind":"joinScan", "first":first,
        "head":ana.database().applied_slot().await.unwrap(), "captured_at":captured_at,
        "copies":own, "others":others, "scanned":joining.device.scanned().await.get(),
        "pending":pending, "reach":true})
}

/// The check `input` describes ends as `expected`.
async fn checks(
    joining: &mut Joining,
    input: serde_json::Value,
    expected: JoinOutcome,
) -> LeanCase {
    let invites = joining.device.sync.invites();
    let outcome = invites.join_outcome(&mut joining.request).await.unwrap();
    assert_eq!(outcome, expected);
    LeanCase::new(input, serde_json::json!(format!("{outcome:?}")))
}

/// The store key rotates while Carol's new device waits, sealing a copy to
/// the pair her first device holds: the new one waits on, and ends as
/// declined once Ana declines it.
async fn a_rotation_while_another_device_waits(declined: bool) -> LeanCase {
    let group = clocks(UNIX_EPOCH, now());
    let (ana, first) = waiting(&group).await;
    approve(&ana).await;
    let mut second = asks_for_another_device(&group, &ana, &first).await;
    let invites = second.device.sync.invites();
    let outcome = invites.join_outcome(&mut second.request).await.unwrap();
    assert_eq!(outcome, JoinOutcome::Waiting);
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let expected = if declined {
        ana.invites().decline_join_request(&request_of(&ana).await).await.unwrap();
        JoinOutcome::Declined
    } else {
        ana.sync.pass().await.unwrap();
        JoinOutcome::Waiting
    };
    let input = scan_input(&group, &ana, &second, !declined).await;
    let case = checks(&mut second, input, expected).await;
    for device in [&ana, &first.device, &second.device] {
        device.database().close().await.unwrap();
    }
    case
}

/// Ana approves Carol's join and then a join for another device of hers
/// before the first looks. While the first admission's slot is kept, the
/// first device opens its copy from it; once retention has moved the floor
/// past both admissions, storage carries no copy for its pair.
async fn replaced_before_it_looks(past_the_floor: bool) -> LeanCase {
    // A provider time in 1970 puts every slot past grace, so the passes
    // delete the admissions; at the deleting clock's own time, none is.
    let provider = if past_the_floor { UNIX_EPOCH } else { now() };
    let group = clocks(provider, now());
    let (ana, mut first) = waiting(&group).await;
    approve(&ana).await;
    let second = asks_for_another_device(&group, &ana, &first).await;
    approve(&ana).await;
    // The pass after the replacement rotates the store key.
    ana.sync.pass().await.unwrap();
    let expected = if past_the_floor {
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ana.sync.pass().await.unwrap();
        JoinOutcome::Declined
    } else {
        JoinOutcome::Admitted
    };
    let input = scan_input(&group, &ana, &first, false).await;
    assert_eq!(input["copies"].as_array().unwrap().is_empty(), past_the_floor, "{input}");
    let case = checks(&mut first, input, expected).await;
    for device in [&ana, &first.device, &second.device] {
        device.database().close().await.unwrap();
    }
    case
}

coven_foundation::test_cases! {
    tokio::test;
    a_rotation_while_another_device_waits;
    a_rotation_leaves_another_devices_join_waiting(false);
    a_declined_join_of_another_device_ends_declined_after_a_rotation(true);
}

coven_foundation::test_cases! {
    tokio::test;
    replaced_before_it_looks;
    a_replaced_joins_kept_admission_admits_it(false);
    a_replaced_join_past_the_floor_ends_declined(true);
}

async fn rotation_matches_lean(declined: bool) {
    assert_lean_agrees(vec![a_rotation_while_another_device_waits(declined).await]);
}

async fn replaced_matches_lean(past_the_floor: bool) {
    assert_lean_agrees(vec![replaced_before_it_looks(past_the_floor).await]);
}

coven_sync_base::lean_test_cases! {
    async join_scan_waiting_past_a_rotation_matches_lean(false) => rotation_matches_lean;
    join_scan_declined_past_a_rotation_matches_lean(true) => rotation_matches_lean;
    join_scan_kept_admission_matches_lean(false) => replaced_matches_lean;
    join_scan_replaced_past_the_floor_matches_lean(true) => replaced_matches_lean;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn join_scan_retention_matches_lean() {
    let mut cases = Vec::new();
    for deleted_copy in [false, true] {
        cases.push(approved_with_retention(UNIX_EPOCH, now(), deleted_copy).await);
    }
    cases.push(declined_with_retention().await);
    assert_lean_agrees(cases);
}

async fn declined_with_retention() -> LeanCase {
    let group = clocks(UNIX_EPOCH, now());
    let (ana, mut carol) = waiting(&group).await;
    let scanned = carol.device.scanned().await;
    retained_prefix(&group, &ana).await;
    let request = request_of(&ana).await;
    ana.invites().decline_join_request(&request).await.unwrap();
    // Read the deleted request before the next pass takes back provider access.
    let outcome = carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap();
    assert_eq!(outcome, JoinOutcome::Declined);
    let current = floor(&group, &ana).await;
    let input = serde_json::json!({"kind":"joinScan", "first":current.header.first.get(),
        "head":ana.database().applied_slot().await.unwrap(), "captured_at":current.header.at,
        "copies":[], "others":[], "scanned":scanned.get(), "pending":false,
        "reach":true});
    ana.sync.pass().await.unwrap();
    for device in [&ana, &carol.device] {
        device.database().close().await.unwrap();
    }
    LeanCase::new(input, serde_json::json!(format!("{outcome:?}")))
}

/// A waiting join's next check meets `failure` reading the path `at` names:
/// it could not reach the shared location, so it ends as declined, as the
/// model's `outcome` with no reach (`JoinScan.lost_access_ends`).
async fn losing_access(
    group: &Group,
    at: impl FnOnce(&Group, coven_merge::Slot, &Joining) -> ObjectPath,
    failure: StorageFailure,
) -> LeanCase {
    let (ana, mut carol) = waiting(group).await;
    let scanned = carol.device.scanned().await;
    let current = floor(group, &ana).await;
    group
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            read_failures: [(at(group, scanned, &carol), failure)].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    let outcome = carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap();
    assert_eq!(outcome, JoinOutcome::Declined);
    let input = serde_json::json!({"kind":"joinScan", "first":current.header.first.get(),
        "head":ana.database().applied_slot().await.unwrap(), "captured_at":current.header.at,
        "copies":[], "others":[], "scanned":scanned.get(), "pending":true, "reach":false});
    for device in [&ana, &carol.device] {
        device.database().close().await.unwrap();
    }
    LeanCase::new(input, serde_json::json!(format!("{outcome:?}")))
}

coven_foundation::test_cases! {
    tokio::test;
    losing_access;
    a_check_that_cannot_read_the_request_declines(
        &clocks(UNIX_EPOCH, now()),
        |_, _, carol| carol.request.path().clone(),
        StorageFailure::PermissionDenied
    );
    a_check_that_cannot_read_the_approvers_marker_declines(
        &clocks(UNIX_EPOCH, now()),
        |group, _, carol| ObjectPath::device_gone(group.store, carol.request.approver()),
        StorageFailure::ContainerNotFound
    );
    a_check_that_cannot_read_the_slots_declines(
        &clocks(UNIX_EPOCH, now()),
        |group, scanned, _| ObjectPath::slot(group.store, scanned.into()),
        StorageFailure::PermissionDenied
    );
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn join_scan_lost_access_matches_lean() {
    let case = losing_access(
        &clocks(UNIX_EPOCH, now()),
        |_, _, carol| carol.request.path().clone(),
        StorageFailure::PermissionDenied,
    )
    .await;
    assert_lean_agrees(vec![case]);
}

#[tokio::test]
async fn a_real_decline_still_reports_declined_after_retention() {
    declined_with_retention().await;
}

#[tokio::test]
async fn retention_between_the_miss_and_floor_read_cannot_end_an_approved_join() {
    let group = clocks(UNIX_EPOCH, now());
    let (ana, mut carol) = waiting(&group).await;
    let scanned = carol.device.scanned().await;
    let (missed, miss) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    carol
        .device
        .storage
        .hold_next_read(ObjectPath::slot(group.store, scanned.into()), missed, held)
        .await;
    let polling =
        async { carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap() };
    let retention = async {
        miss.await.unwrap();
        retained_prefix(&group, &ana).await;
        let request = request_of(&ana).await;
        ana.invites().approve_join_request(&request).await.unwrap();
        let (observed, floor_read) = tokio::sync::oneshot::channel();
        let (resume_floor, held_floor) = tokio::sync::oneshot::channel();
        carol
            .device
            .storage
            .hold_next_read(ObjectPath::floor(group.store), observed, held_floor)
            .await;
        resume.send(()).unwrap();
        floor_read.await.unwrap();
        // The first floor lacks the copy. Before that reply reaches the
        // joiner, a second floor captures it and deletes its sequence slot.
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ana.sync.pass().await.unwrap();
        resume_floor.send(()).unwrap();
    };
    let (outcome, ()) = tokio::join!(polling, retention);
    assert_eq!(outcome, JoinOutcome::Admitted);
    for device in [&ana, &carol.device] {
        device.database().close().await.unwrap();
    }
}
