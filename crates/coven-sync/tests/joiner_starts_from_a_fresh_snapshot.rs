//! A joiner admitted soon after a snapshot starts from it, with no slot
//! deleted and no grace passed (§16.4).
#![cfg(feature = "test-utils")]
use coven_format::admin::MemberRole;
use coven_foundation::files::StoreDirAccess;
use coven_merge::Audience;
use coven_storage::{test_utils::MemoryStorage, InviteStorage, ObjectPath};
use coven_sync::test_support::group::*;
use coven_sync::{read_invite_code, InviteAccess, InviteLifetime, JoinOutcome, JoiningIdentity};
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
    let mut request = JoiningIdentity::prepare_for_test(
        &directory,
        &code,
        directory.settings().unwrap().device_id,
        "Carol's phone",
        Some("Carol".into()),
    )
    .unwrap();
    let storage = MemoryStorage::for_recipient(&group.storage, "carol@example.org").unwrap();
    let carol = group.open_with(temp, request.identity(), None, storage).await;
    carol.sync.invites().accept_join(&share).await.unwrap();
    assert!(carol.sync.invites().submit_join(&request).await.unwrap(), "the invite is open");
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
    ana.sync.invites().approve_join_request(&checked).await.unwrap();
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
