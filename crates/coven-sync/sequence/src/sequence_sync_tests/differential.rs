//! Rust and Lean agree on what a read pass does around a published floor.

use crate::sequence_sync::tests::*;
use crate::SequenceSync;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync_base::SyncError;
use serde_json::json;

async fn compare(
    count: usize,
    already: usize,
    publish: bool,
) -> coven_sync_base::test_support::LeanCase {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    for i in 0..count {
        ana.sync
            .history
            .database
            .write(move |sql| {
                sql.execute(
                    "INSERT INTO notes VALUES(?1,?2)",
                    (i.to_string(), format!("note {i}")),
                )?;
                Ok(())
            })
            .await
            .unwrap();
        ana.sync.pass().await.unwrap();
        if i < already {
            ben.sync.pass().await.unwrap();
        }
    }
    let covers = ana.sync.history.database.applied_slot().await.unwrap();
    let announcement = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let last = ana.sync.history.database.applied_slot().await.unwrap();
    if already > count {
        ben.sync.pass().await.unwrap();
    }
    let applied = ben.sync.history.database.applied_slot().await.unwrap();
    let snapshot =
        ana.sync.history.lock().await.history().announcements[&announcement].snapshot.clone();
    let snapshot_path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    let fetched: Vec<_> = (applied + 1..=last).collect();
    let input = json!({"kind":"read","stopped":false,"applied":applied,"fetched":fetched,
        "first_kept":if publish {covers+1} else {1}});
    // Hold the last input while another device publishes a floor. Losing the
    // floor reply leaves every old slot available, so existence alone cannot
    // tell the reader that its fetched prefix must be discarded.
    let retention = async {
        if publish {
            group.clock.set(
                std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1),
            );
            ana.storage
                .set_faults(Faults {
                    lose_reply_at: [ObjectPath::floor(group.store)].into(),
                    ..Faults::none()
                })
                .await;
            let mut session = ana.sync.history.lock().await;
            ana.sync
                .retention()
                .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
                .await
                .unwrap();
            drop(session);
            assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some());
            for n in &fetched {
                assert!(group
                    .storage
                    .status(&ObjectPath::slot(group.store, (*n).try_into().unwrap()))
                    .await
                    .unwrap()
                    .is_some());
            }
            // A missing required snapshot exposes the reload branch before
            // it can install a replacement prefix. Ordinary forward reading
            // never opens an announcement's body.
            group.storage.delete(&snapshot_path).await.unwrap();
        }
    };
    let read = async {
        let mut session = ben.sync.history.lock().await;
        let mut ring = group.ring.clone();
        ben.sync.sequence().read_forward(&mut session, &mut ring, &ben.identity).await
    };
    let result = if fetched.is_empty() {
        retention.await;
        read.await
    } else {
        let (stalled, observed) = tokio::sync::oneshot::channel();
        let (resume, held) = tokio::sync::oneshot::channel();
        group
            .storage
            .hold_body_at(ObjectPath::slot(group.store, last.try_into().unwrap()), 1, stalled, held)
            .await;
        let publish_after_read = async {
            observed.await.unwrap();
            retention.await;
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(read, publish_after_read);
        result
    };
    let reload = match result {
        Ok(()) => false,
        Err(SyncError::Storage(error)) if error.failure() == StorageFailure::NotFound => true,
        Err(error) => panic!("unexpected read error: {error:?}; {input}"),
    };
    let through = ben.sync.history.database.applied_slot().await.unwrap();
    for device in [&ana, &ben] {
        device.sync.history.database.close().await.unwrap();
    }
    coven_sync_base::test_support::LeanCase::new(
        input,
        json!({"reload":reload,"apply":(applied+1..=through).collect::<Vec<_>>()}),
    )
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_floor_exhaustive_matches_lean() {
    let mut cases = Vec::new();
    for count in 0..=4 {
        for already in 0..=count + 1 {
            for publish in [false, true] {
                cases.push(compare(count, already, publish).await);
            }
        }
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_floor_seeded_matches_lean() {
    let mut cases = Vec::new();
    let mut rng = 0x51eade_u64;
    for _ in 0..24 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let count = (rng % 12) as usize;
        cases.push(compare(count, ((rng >> 8) as usize) % (count + 2), (rng >> 16) & 1 == 1).await);
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}
