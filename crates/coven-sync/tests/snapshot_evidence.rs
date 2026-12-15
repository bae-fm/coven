//! A snapshot's signed prefix and author are checked against its announcement
//! and the history at its coverage (§16.2, format.md D9).
#![cfg(feature = "test-utils")]
use coven_format::sequence::Purpose;
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync::*;
use coven_sync_objects::history::History;

/// A snapshot's signed prefix states the coverage and purpose its announcement
/// names; one that states others is refused as the wrong identity before its
/// body loads (§16.2, format.md D9).
#[tokio::test]
async fn a_snapshot_whose_prefix_differs_from_its_announcement_is_refused() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let announced = ana.history().await.announcements[&slot].clone();
    ana.snapshot_prefix(&announced).await.unwrap();

    let altered = [
        SnapshotAnnouncement { covers: announced.covers - 1, ..announced.clone() },
        SnapshotAnnouncement { purpose: Purpose::Reset, ..announced.clone() },
    ];
    for altered in altered {
        let result = ana.snapshot_prefix(&altered).await.map(drop);
        assert!(
            matches!(
                &result,
                Err(SyncError::Damaged(damaged))
                    if matches!(damaged.failure, Refusal::WrongIdentity { .. })
            ),
            "{result:?}"
        );
    }
    ana.database().close().await.unwrap();
}

/// A snapshot's author is resolved at its coverage from a history that holds
/// every admin slot through it, so an author that history doesn't hold there
/// can't appear later: the snapshot is damaged, not waiting (format.md D9).
/// Ben's store snapshot authenticates against Ana's history, and is refused
/// against her history cut before Ben's admission, the one slot that added
/// his member and his device (§13.2).
#[tokio::test]
async fn a_snapshot_whose_author_its_history_lacks_at_its_coverage_is_damaged() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let slot = ben.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    let history = ana.history().await;
    let announced = history.announcements[&slot].clone();
    let added = history.added(ben.device_id()).unwrap();
    let before: Vec<_> = ana
        .database()
        .original_slots()
        .await
        .unwrap()
        .into_iter()
        .filter(|original| original.slot.get() < added)
        .collect();
    let mut short_ring = ana.ring();
    let short = History::restore(&before, group.store, &mut short_ring, &ana.identity).unwrap();
    assert!(!short.belonged(&Audience::Store, &ben.identity.member(), added - 1));
    let [whole, cut] =
        ana.snapshot_authors(announced, &[&history, &short]).await.unwrap().try_into().unwrap();
    assert_eq!(whole.unwrap(), ben.identity.member());
    let result = cut;
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(damaged)) if matches!(damaged.failure, Refusal::NotAuthorized)
        ),
        "{result:?}"
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
