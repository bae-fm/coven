//! A member removed from a circle takes no more snapshots of it (§15.8).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::test_utils::MemoryRequest;
use coven_sync::test_support::group::*;

/// Once Ben reads his removal from Gifts, his device no longer takes a
/// snapshot of it; it still snapshots the circle he stays in (§15.8).
#[tokio::test]
async fn a_member_removed_from_a_circle_no_longer_snapshots_it() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    for circle in [gifts, garden] {
        ana.sync
            .operations()
            .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
            .await
            .unwrap();
    }
    // A circle holding no part asks for no snapshot, so each holds one.
    pin(ana.database(), "00000000-0000-4000-8000-0000000000c1", gifts, "gift").await;
    pin(ana.database(), "00000000-0000-4000-8000-0000000000c2", garden, "plant").await;
    ana.sync.pass().await.unwrap();
    ana.sync.keys().remove_circle_member(gifts, ben.identity.member()).await.unwrap();
    ben.sync.pass().await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ben.sync.pass().await.unwrap();
    // The history keeps no announcement from a member outside its circle, so
    // Ben's own uploads show which snapshots he takes.
    let uploaded = |audience: Audience| {
        ben.storage.request_trace().into_iter().any(|request| {
            matches!(request, MemoryRequest::Create(path)
            if path.snapshot_file_id().is_some_and(|snapshot| {
                snapshot.device == ben.device_id() && snapshot.audience == audience
            }))
        })
    };
    assert!(uploaded(Audience::Circle(garden)), "Ben snapshots Garden");
    assert!(!uploaded(Audience::Circle(gifts)), "Ben no longer snapshots Gifts");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
