//! The read pass over lost and damaged slots, against the Lean model's
//! `ReadPass.pass` (§6.1).

#![cfg(feature = "test-utils")]
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{insert, insert_large_note, Group};
use coven_sync::{PendingSubject, SyncError};

/// Where the lost slot lies against the floor in a read-pass comparison.
#[derive(Clone, Copy, Debug)]
enum Lost {
    /// No snapshot, so no floor.
    NoFloor,
    /// At or below the floor's `at`.
    BelowAt,
    /// In slots written after the floor.
    AfterFloor,
}

/// Ben, caught up, misses or can't open slot `applied + offset` of Ana's
/// next slots. The real pass's applied slot and report against `readPass`;
/// none when the slot doesn't lie where `lost` says.
async fn compare_read_pass(
    writes: usize,
    offset: u64,
    lost: Lost,
    corrupt: bool,
) -> Option<coven_sync_base::test_support::LeanCase> {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(ana.database(), "large").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    for id in &["a", "b", "c", "d"][..writes] {
        insert(ana.database(), id, "written").await;
        ana.sync.pass().await.unwrap();
    }
    if !matches!(lost, Lost::NoFloor) {
        ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
        ana.sync.pass().await.unwrap();
    }
    let floor = ben.read_floor().await;
    if matches!(lost, Lost::AfterFloor) {
        for id in ["g", "h"] {
            insert(ana.database(), id, "after the floor").await;
            ana.sync.pass().await.unwrap();
        }
    }
    let end = ana.database().applied_slot().await.unwrap();
    let stop = applied + offset;
    let fits = stop <= end
        && match (&floor, lost) {
            (None, Lost::NoFloor) => true,
            (Some(floor), Lost::BelowAt) => stop <= floor.header.at,
            (Some(floor), Lost::AfterFloor) => stop > floor.header.at,
            _ => panic!("{lost:?} with a floor present: {}", floor.is_some()),
        };
    if !fits {
        for device in [&ana, &ben] {
            device.database().close().await.unwrap();
        }
        return None;
    }
    let path = ObjectPath::slot(group.store, stop.try_into().unwrap());
    if corrupt {
        group.storage.corrupt_byte(&path, 0).await.unwrap();
    } else {
        group.storage.delete(&path).await.unwrap();
    }
    let floor = floor.map_or(serde_json::Value::Null, |floor| {
        let named: Vec<u64> =
            floor.announcements.iter().map(|original| original.slot.get()).collect();
        serde_json::json!({"first":floor.header.first.get(),"at":floor.header.at,"named":named})
    });
    let input = serde_json::json!({"kind":"readPass","applied":applied,"stop":stop,
        "why":if corrupt {"fault"} else {"missing"},"known":stop - 1,"floor":floor});

    let result = ben.sync.pass().await;
    let through = ben.database().applied_slot().await.unwrap();
    let blocked = ben.blocked().await;
    let actual = match (&result, blocked) {
        (Ok(_), None) => serde_json::json!({"synced":through}),
        (Err(SyncError::Damaged(object)), Some(record)) => {
            let PendingSubject::Slot(slot) = record.subject else {
                panic!("blocked on {:?}; {input}", record.subject)
            };
            assert_eq!(object.path, path.as_str(), "{input}");
            assert_eq!(through, slot.get() - 1, "{input}");
            serde_json::json!({"stops":slot.get()})
        }
        (Err(SyncError::Damaged(object)), None)
            if object.path == ObjectPath::floor(group.store).as_str() =>
        {
            serde_json::json!("floorDamaged")
        }
        (result, blocked) => panic!("{result:?} {blocked:?}; {input}"),
    };
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
    Some(coven_sync_base::test_support::LeanCase::new(input, actual))
}

/// Ana's slots past Ben's, with one lost or damaged, a floor whose `at` is
/// past it, one written before it, or none (§6.1, `ReadPass.pass`).
async fn read_passes(writes: usize) {
    let mut cases = Vec::new();
    for offset in 1..=writes as u64 + 3 {
        for lost in [Lost::NoFloor, Lost::BelowAt, Lost::AfterFloor] {
            for corrupt in [false, true] {
                cases.extend(compare_read_pass(writes, offset, lost, corrupt).await);
            }
        }
    }
    eprintln!("read pass: {} cases of {writes} writes", cases.len());
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_read_pass_1_write_matches_lean() {
    read_passes(1).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_read_pass_2_writes_matches_lean() {
    read_passes(2).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_read_pass_3_writes_matches_lean() {
    read_passes(3).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_read_pass_4_writes_matches_lean() {
    read_passes(4).await;
}
