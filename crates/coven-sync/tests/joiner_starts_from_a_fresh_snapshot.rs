//! A joiner admitted soon after a snapshot starts from it, with no slot
//! deleted and no grace passed (§16.4).
#![cfg(feature = "test-utils")]
use coven_merge::Audience;
use coven_storage::ObjectPath;
use coven_sync::test_support::group::*;
use coven_sync::test_support::group_invites::{invite, join, Joining};
use coven_sync::JoinOutcome;
use coven_sync_objects::floor_object::FloorObject;

/// A joiner admitted soon after a snapshot starts from it, with no slot
/// deleted and no grace passed: the floor names the snapshot at once and
/// carries the joiner's copy, so the joiner reads only the slots after the
/// snapshot's coverage (§16.4).
#[tokio::test]
async fn an_admitted_joiner_starts_from_a_fresh_snapshot_without_waiting_for_grace() {
    let group = Group::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert_large_note(ana.database(), "large").await;
    let invite = invite(&ana).await;
    let Joining { device: carol, mut request } = join(&group, &invite).await;
    assert_eq!(
        carol.sync.invites().join_outcome(&mut request).await.unwrap(),
        JoinOutcome::Waiting
    );
    for (id, title) in [("a", "one"), ("b", "two"), ("c", "three")] {
        insert(ana.database(), id, title).await;
        ana.sync.pass().await.unwrap();
    }
    let open = ana.database().read(coven_sync::Invite::list).await.unwrap();
    let checked = open.into_iter().next().unwrap().shown_request().cloned().unwrap();
    ana.invites().approve_join_request(&checked).await.unwrap();
    let announced = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let covers = ana.history().await.announcements[&announced].covers;
    insert(ana.database(), "d", "after the snapshot").await;
    ana.sync.pass().await.unwrap();
    let current = FloorObject::read(
        ana.database(),
        &group.storage,
        &ObjectPath::floor(group.store),
        None,
        &mut group.ring.clone(),
        &ana.identity,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(current.header.first.get(), 1, "nothing is deleted yet");
    assert_eq!(current.header.snapshots, [announced]);
    let before = carol.storage.request_trace().len();
    assert_eq!(
        carol.sync.invites().join_outcome(&mut request).await.unwrap(),
        JoinOutcome::Admitted
    );
    // The store the join publishes loads in its first pass.
    carol.sync.pass().await.unwrap();
    assert_eq!(rows(carol.database()).await, rows(ana.database()).await);
    let read: Vec<_> = carol.storage.request_trace()[before..]
        .iter()
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, _) => path.slot_number(),
            _ => None,
        })
        .collect();
    assert!(
        read.iter().all(|slot| slot.get() > covers),
        "read {read:?} at or below coverage {covers}"
    );
    for device in [&ana, &carol] {
        device.database().close().await.unwrap();
    }
}
