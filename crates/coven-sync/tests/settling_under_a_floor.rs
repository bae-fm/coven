//! A claim lost to another device's snapshot settles against the floor that
//! device wrote, and a floor proposal over a lost slot reports it damaged
//! (§5.2, §5.3, §6.1, §16.6).

#![cfg(feature = "test-utils")]
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{insert, Device, Group};
use coven_sync::SyncError;

/// A claim of Ana's lost under a floor of Ben's, and her pass that settles it.
struct SettledUnderFloor {
    group: Group,
    ana: Device,
    ben: Device,
    /// The slot Ana had applied when she claimed the next one.
    applied: u64,
    /// Ana's pass.
    result: Result<coven_sync_base::SequenceStatus, SyncError>,
    /// Whether the lost slot is at or below the floor's `at`.
    fits: bool,
    /// The floor check's `floorCheck` input.
    input: serde_json::Value,
}

impl SettledUnderFloor {
    async fn close(self) {
        for device in [&self.ana, &self.ben] {
            device.database().close().await.unwrap();
        }
    }
}

/// Ana's create of the slot after hers is held while Ben's snapshot takes
/// it. Ben writes `later` slots after it and writes a floor; with `compacted`,
/// he writes another, snapshots again and writes a floor whose first kept slot
/// has passed Ana's claim. With `lost`, the slot `offset` after Ana's claim
/// slot is then gone, when it is at or below the floor's `at`. Ana's pass then
/// settles her claim against that floor.
async fn settle_under_floor(later: usize, compacted: bool, lost: Option<u64>) -> SettledUnderFloor {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let applied = ana.database().applied_slot().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), applied);
    insert(ana.database(), "ana", "waiting").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let grace = coven_sync_base::GRACE;
    let second = std::time::Duration::from_secs(1);
    let retention = async {
        observed.await.unwrap();
        ben.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
        for id in &["later-0", "later-1"][..later] {
            insert(ben.database(), id, "after the snapshot").await;
            ben.sync.pass().await.unwrap();
        }
        group.clock.set(std::time::UNIX_EPOCH + grace + second);
        ben.sync.pass().await.unwrap();
        if compacted {
            insert(ben.database(), "past", "the claim").await;
            ben.sync.pass().await.unwrap();
            ben.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
            group.clock.set(std::time::UNIX_EPOCH + grace * 2 + second * 3);
            ben.sync.pass().await.unwrap();
        }
        let floor = ben.stored_floor().await;
        let covers = ben
            .history()
            .await
            .announcements
            .get(&floor.announcements[0].slot)
            .expect("floor's store announcement")
            .covers;
        assert_eq!(floor.header.first.get() > applied + 1, compacted, "{:?}", floor.header);
        let lost = lost.map(|offset| applied + 1 + offset);
        let fits = lost.is_none_or(|slot| slot <= floor.header.at);
        if let Some(slot) = lost.filter(|_| fits) {
            group
                .storage
                .delete(&ObjectPath::slot(group.store, slot.try_into().unwrap()))
                .await
                .unwrap();
        }
        let mut missing = Vec::new();
        for slot in 1..=floor.header.at {
            let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
            if group.storage.status(&path).await.unwrap().is_none() {
                missing.push(slot);
            }
        }
        resume.send(()).unwrap();
        let named: Vec<u64> =
            floor.announcements.iter().map(|original| original.slot.get()).collect();
        let input = serde_json::json!({"kind":"floorCheck","applied":applied,"covers":covers,
            "floor":{"first":floor.header.first.get(),"at":floor.header.at,"named":named},
            "missing":missing});
        (fits, input)
    };
    let (result, (fits, input)) = tokio::join!(ana.sync.pass(), retention);
    SettledUnderFloor { group, ana, ben, applied, result, fits, input }
}

/// Ana's settle under Ben's floor, as `settle_under_floor` sets it up: what
/// it reports, with the `floorCheck` input the model answers; none when the
/// lost slot is past the floor's `at`.
async fn compare_settle_floor(
    later: usize,
    compacted: bool,
    lost: Option<u64>,
) -> Option<coven_sync_base::test_support::LeanCase> {
    let settled = settle_under_floor(later, compacted, lost).await;
    let SettledUnderFloor { group, ana, applied, result, fits, input, .. } = &settled;
    let mut case = None;
    if *fits {
        // Once the floor checks, the claim settles and the pass moves on, to
        // a later slot's claim or to work that can meet the lost slot; only
        // a claim still unsettled at its slot shows the check's own failure.
        let contested = ObjectPath::slot(group.store, (*applied + 1).try_into().unwrap());
        let unsettled =
            ana.database().current_claim().await.unwrap().is_some_and(|claim| {
                claim.attempts.last() == Some(&contested)
                    && claim.settlement == coven_database::ClaimSettlement::Unknown
            });
        let actual = match &result {
            _ if !unsettled => serde_json::json!("accepted"),
            Ok(_) => panic!("an unsettled claim after a successful pass; {input}"),
            Err(SyncError::Damaged(object))
                if object.path == ObjectPath::floor(group.store).as_str() =>
            {
                serde_json::json!("floorDamaged")
            }
            Err(SyncError::Damaged(object)) => {
                let slot = (1..)
                    .find(|slot: &u64| {
                        object.path
                            == ObjectPath::slot(group.store, (*slot).try_into().unwrap()).as_str()
                    })
                    .expect("a slot's path");
                serde_json::json!({"stops":slot})
            }
            Err(error) => panic!("{error:?}; {input}"),
        };
        case = Some(coven_sync_base::test_support::LeanCase::new(input.clone(), actual));
    }
    settled.close().await;
    case
}

/// Ana's claim is lost under a floor of Ben's whose first kept slot has passed
/// it, and slot 9 is then lost from storage: kept, below the slots Ana applies,
/// and the slot of an announcement her history holds. Settling reads past it
/// from the floor's store snapshot; retention's floor proposal reads the
/// announcement's publication time, finds the slot missing and reports it as
/// damaged, as a read of a kept slot does (§6.1, §16.6).
#[tokio::test]
async fn a_floor_proposal_reports_a_missing_kept_announcement_slot_damaged() {
    let settled = settle_under_floor(0, true, Some(3)).await;
    assert!(settled.fits);
    let lost = ObjectPath::slot(settled.group.store, (settled.applied + 4).try_into().unwrap());
    assert!(
        matches!(&settled.result, Err(SyncError::Damaged(object)) if object.path == lost.as_str()),
        "{:?}; {}",
        settled.result,
        settled.input
    );
    settled.close().await;
}

/// A claim lost to Ben's snapshot, under floors whose `at` is past the slots
/// Ana has applied, whose first kept slot has passed her claim or not, with
/// one slot after her claim gone or none (§5.2, §5.3, `FloorCheck.check`).
#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_settle_floor_matches_lean() {
    let mut cases = Vec::new();
    for later in 0..=2 {
        for compacted in [false, true] {
            for lost in [None, Some(1), Some(2), Some(3), Some(4), Some(5)] {
                cases.extend(
                    compare_settle_floor(later, compacted, lost)
                        .await
                        .map(|case| (compacted, case)),
                );
            }
        }
    }
    let mut reports = std::collections::BTreeMap::new();
    for (compacted, case) in &cases {
        let kind = if case.actual.get("stops").is_some() { "stops" } else { "accepted" };
        *reports.entry((*compacted, kind)).or_insert(0) += 1;
    }
    eprintln!("settle floor: {reports:?}");
    // Each floor, compacting Ana's claim slot or not, is accepted in some
    // cases and stopped at a lost slot in others.
    for compacted in [false, true] {
        for kind in ["accepted", "stops"] {
            assert!(reports.contains_key(&(compacted, kind)), "{reports:?}");
        }
    }
    coven_sync_base::test_support::assert_lean_agrees(
        cases.into_iter().map(|(_, case)| case).collect(),
    );
}
