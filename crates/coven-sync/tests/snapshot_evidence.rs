//! A snapshot's signed prefix and author are checked against its announcement
//! and the history at its coverage (§16.2, format.md D9).
#![cfg(feature = "test-utils")]
use coven_format::{
    admin::{SnapshotFileId, StoreChange},
    floor::OriginalSlot,
    sealed_slot::{SlotKind, SlotObjectPrefix},
    sequence::{Purpose, SlotFrame, SlotHeader, SnapshotAnnouncement, SnapshotContent},
    snapshot_rows::{AdminSlot, KeptSlot},
    test_utils::{announced, with_newest_file},
};
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync::*;
use coven_sync_objects::{history::History, slot_object};

/// A snapshot's signed prefix states the coverage and purpose its announcement
/// names; one that states others is refused as the wrong identity before its
/// body loads (§16.2, format.md D9).
async fn a_prefix_that_differs_is_refused(
    altered: fn(SnapshotAnnouncement) -> SnapshotAnnouncement,
) {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let announced = ana.history().await.announcements[&slot].clone();
    ana.snapshot_prefix(&announced).await.unwrap();

    let result = ana.snapshot_prefix(&altered(announced)).await.map(drop);
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(damaged))
                if matches!(damaged.failure, Refusal::WrongIdentity { .. })
        ),
        "{result:?}"
    );
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_prefix_that_differs_is_refused;
    a_file_of_other_slots_than_announced_is_refused(
        |announced| with_newest_file(announced, |file| file.through -= 1)
    );
    a_file_for_another_purpose_than_announced_is_refused(|announced| SnapshotAnnouncement {
        content: SnapshotContent::Reset(announced.files()[0].clone()),
        ..announced
    });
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
        .kept_slots()
        .await
        .unwrap()
        .into_iter()
        .filter(|kept| kept.original().slot.get() < added)
        .collect();
    let mut short_ring = ana.ring();
    let short = History::restore(&before, group.store, &mut short_ring, &ana.identity).unwrap();
    assert!(!short.belonged(&Audience::Store, &ben.identity.member(), added - 1));
    let [whole, cut] =
        ana.snapshot_authors(announced, &[&history, &short]).await.unwrap().try_into().unwrap();
    whole.unwrap();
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

/// The slot at `number`, which Ana's device claimed with `frame`.
fn sealed(group: &Group, ana: &Device, number: u64, frame: &SlotFrame) -> OriginalSlot {
    let path = coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    let header = SlotHeader {
        device: ana.device_id(),
        claim: number,
        author: ana.identity.member(),
        after: number - 1,
    };
    let kind = match frame {
        SlotFrame::Announcement(_) => SlotKind::Announcement,
        _ => SlotKind::Admin,
    };
    let prefix = SlotObjectPrefix {
        format: coven_format::FormatVersion::CURRENT,
        key: group.ring.store_key_ids().next().unwrap(),
        kind,
    };
    let object =
        slot_object::seal_bounded(&path, &header, frame, prefix, &group.ring, &ana.identity)
            .unwrap();
    OriginalSlot { slot: coven_merge::Slot::new(number).unwrap(), object }
}

/// A reset names a preparation, and an ordinary announcement between the two
/// covers more, so each device refused the reset. A device that has forgotten
/// the ordinary one takes the refusal that is stored beside the entry. Judged
/// again, the reset would apply (§16.1).
#[tokio::test]
async fn a_refused_reset_stays_refused_once_the_announcement_that_decided_it_is_forgotten() {
    let group = Group::new();
    let ana = group.created().await;
    let mut kept = ana.database().kept_slots().await.unwrap();
    let last = kept.last().unwrap().original().slot.get();
    let announcement = |number, covers, purpose| {
        let id = SnapshotFileId { audience: Audience::Store, device: ana.device_id(), number };
        SlotFrame::Announcement(announced(id, covers, purpose))
    };
    let at = last + 1;
    let prepared = sealed(&group, &ana, at, &announcement(1, last, Purpose::Reset));
    let ordinary = sealed(&group, &ana, at + 1, &announcement(2, at, Purpose::Ordinary));
    let change = StoreChange::Reset { announcement: coven_merge::Slot::new(at).unwrap() };
    let entry = sealed(&group, &ana, at + 2, &SlotFrame::Admin(change));
    let reset = |applied| KeptSlot::Admin(AdminSlot { original: entry.clone(), applied });
    let restore = |kept: &[KeptSlot]| {
        History::restore(kept, group.store, &mut ana.ring(), &ana.identity).map(|h| h.boundaries)
    };

    kept.push(KeptSlot::Announcement(prepared));
    let before = kept.clone();
    kept.extend([KeptSlot::Announcement(ordinary), reset(false)]);
    assert!(restore(&kept).unwrap().is_empty());
    let forgot = [before.clone(), vec![reset(false)]].concat();
    assert!(restore(&forgot).unwrap().is_empty());
    // The stored answer decides, whichever it is.
    let applied = [before, vec![reset(true)]].concat();
    assert_eq!(restore(&applied).unwrap().len(), 1);
    ana.database().close().await.unwrap();
}

/// Any other entry's answer follows from the slots before it, so a stored
/// answer that differs is damage (format.md D7.6).
#[tokio::test]
async fn a_stored_answer_that_the_history_contradicts_is_damage() {
    let group = Group::new();
    let ana = group.created().await;
    let mut kept = ana.database().kept_slots().await.unwrap();
    let KeptSlot::Admin(creation) = &mut kept[0] else { panic!("slot 1 creates the store") };
    assert!(creation.applied);
    creation.applied = false;
    let restored = History::restore(&kept, group.store, &mut ana.ring(), &ana.identity);
    assert!(
        matches!(&restored, Err(SyncError::Damaged(damaged)) if matches!(damaged.failure, Refusal::Parse { .. })),
        "{:?}",
        restored.err()
    );
    ana.database().close().await.unwrap();
}
