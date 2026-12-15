//! A waiting join's scan of the sequence and its check of the request, after
//! retention deleted the slots below a floor and when storage refuses a read,
//! against the Lean model's `JoinScan` (§13.2).
#![cfg(feature = "test-utils")]
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::clock::FixedClock;
use coven_foundation::files::StoreDirAccess;
use coven_merge::Audience;
use coven_storage::{
    test_utils::MemoryStorage, CloudProvider, InviteStorage, ObjectPath, Storage, StorageFailure,
};
use coven_sync::test_support::group::*;
use coven_sync::{read_invite_code, InviteAccess, InviteLifetime, JoinOutcome, JoiningIdentity};
use coven_sync_base::test_support::{assert_lean_agrees, LeanCase};
use coven_sync_objects::floor_object::FloorObject;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// A joining device for an account invite, its request prepared and sent.
struct Joining {
    device: Device,
    request: JoiningIdentity,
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
    let invitation = ana
        .sync
        .invites()
        .create_invite(
            MemberRole::Member,
            InviteAccess::ProviderAccount { email: "Carol@example.org".into() },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
    let code = read_invite_code(invitation.shown_code()).unwrap();
    let InviteStorage::Account(share) = InviteStorage::decode(code.storage.as_bytes()).unwrap()
    else {
        panic!("an account invite");
    };
    let (temp, directory) = group.directory();
    let request = JoiningIdentity::prepare_for_test(
        &directory,
        &code,
        directory.settings().unwrap().device_id,
        "Carol's phone",
        Some("Carol".into()),
    )
    .unwrap();
    let storage = MemoryStorage::for_recipient(&group.storage, "carol@example.org").unwrap();
    let device = group.open_with(temp, request.identity(), None, storage).await;
    device.sync.invites().accept_join(&share).await.unwrap();
    assert!(device.sync.invites().submit_join(&request).await.unwrap(), "the invite is open");
    let mut carol = Joining { device, request };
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
        &mut group.ring.clone(),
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
    ana.sync.invites().approve_join_request(&request).await.unwrap();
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
        "copies":copies, "scanned":scanned.get(), "pending":false,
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

#[tokio::test]
async fn provider_time_in_1970_does_not_decline_an_approved_joiner() {
    let now = UNIX_EPOCH + Duration::from_secs(1_790_000_000);
    for deleted_copy in [false, true] {
        approved_with_retention(UNIX_EPOCH, now, deleted_copy).await;
    }
}

#[tokio::test]
async fn a_fast_deleting_clock_does_not_decline_an_approved_joiner() {
    let now = UNIX_EPOCH + Duration::from_secs(1_790_000_000);
    let fast = now + coven_sync_base::GRACE + Duration::from_secs(1);
    for deleted_copy in [false, true] {
        approved_with_retention(now, fast, deleted_copy).await;
    }
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn join_scan_retention_matches_lean() {
    let now = UNIX_EPOCH + Duration::from_secs(1_790_000_000);
    let mut cases = Vec::new();
    for deleted_copy in [false, true] {
        cases.push(approved_with_retention(UNIX_EPOCH, now, deleted_copy).await);
    }
    cases.push(declined_with_retention().await);
    assert_lean_agrees(cases);
}

async fn declined_with_retention() -> LeanCase {
    let group = clocks(UNIX_EPOCH, UNIX_EPOCH + Duration::from_secs(1_790_000_000));
    let (ana, mut carol) = waiting(&group).await;
    let scanned = carol.device.scanned().await;
    retained_prefix(&group, &ana).await;
    let request = request_of(&ana).await;
    ana.sync.invites().decline_join_request(&request).await.unwrap();
    // Read the deleted request before the next pass takes back provider access.
    let outcome = carol.device.sync.invites().join_outcome(&mut carol.request).await.unwrap();
    assert_eq!(outcome, JoinOutcome::Declined);
    let current = floor(&group, &ana).await;
    let input = serde_json::json!({"kind":"joinScan", "first":current.header.first.get(),
        "head":ana.database().applied_slot().await.unwrap(), "captured_at":current.header.at,
        "copies":[], "scanned":scanned.get(), "pending":false,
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
        "copies":[], "scanned":scanned.get(), "pending":true, "reach":false});
    for device in [&ana, &carol.device] {
        device.database().close().await.unwrap();
    }
    LeanCase::new(input, serde_json::json!(format!("{outcome:?}")))
}

#[tokio::test]
async fn a_check_that_cannot_read_the_request_marker_or_slots_declines() {
    use coven_storage::StorageFailure::{ContainerNotFound, PermissionDenied};
    let now = UNIX_EPOCH + Duration::from_secs(1_790_000_000);
    losing_access(
        &clocks(UNIX_EPOCH, now),
        |_, _, carol| carol.request.path().clone(),
        PermissionDenied,
    )
    .await;
    let group = clocks(UNIX_EPOCH, now);
    losing_access(
        &group,
        |group, _, carol| ObjectPath::device_gone(group.store, carol.request.approver()),
        ContainerNotFound,
    )
    .await;
    let group = clocks(UNIX_EPOCH, now);
    losing_access(
        &group,
        |group, scanned, _| ObjectPath::slot(group.store, scanned.into()),
        PermissionDenied,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn join_scan_lost_access_matches_lean() {
    let case = losing_access(
        &clocks(UNIX_EPOCH, UNIX_EPOCH + Duration::from_secs(1_790_000_000)),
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
    let group = clocks(UNIX_EPOCH, UNIX_EPOCH + Duration::from_secs(1_790_000_000));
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
        ana.sync.invites().approve_join_request(&request).await.unwrap();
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
