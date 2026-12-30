use super::FIRST_SNAPSHOT_BYTES;
use crate::test_support::*;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};

/// Ana's insert lands in a writes slot that Ben applies. Once he applies
/// her ordinary store snapshot covering it, that slot counts nothing toward
/// the store's next snapshot, from any coverage: he keeps no size for it.
/// The admin, key-copy and announcement slots it covers he keeps whole for
/// the store's snapshots anyway.
#[tokio::test]
async fn an_applied_snapshot_announcement_stops_counting_the_slots_it_covers() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let store = coven_merge::Audience::Store;
    let covered = ana.database.applied_slot().await.unwrap();
    let inserted = sealed(&group, covered - 1, covered).await;
    let below = || async {
        ben.database.snapshot_slot_bytes(store.clone(), 0).await.unwrap()
            - ben.database.snapshot_slot_bytes(store.clone(), covered).await.unwrap()
    };
    let before = below().await;
    ana.operations.snapshot(store.clone()).await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(below().await, before - inserted);
    ana.database.close().await.unwrap();
    ben.database.close().await.unwrap();
}

#[tokio::test]
async fn sealed_slot_growth_requests_a_snapshot_and_an_idle_pass_reuses_its_size() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    let title = "x".repeat(1_048_577);
    ana.database
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES('large',?1)", [title])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    let session = ana.history.lock().await;
    let (_, announcement) =
        session.history().announcements.last_key_value().expect("growth requests a snapshot");
    assert_eq!(announcement.covers, 3);
    drop(session);
    // The same pass wrote the floor naming the snapshot; the next pass reads
    // that floor's bytes once.
    ana.retention.pass().await.unwrap();
    assert_idle_work(&ana).await;
    ana.database.close().await.unwrap();
}

#[tokio::test]
async fn aged_history_requests_missing_coverage_below_the_growth_threshold() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "old", "retention needs this prefix").await;
    ana.retention.pass().await.unwrap();
    assert!(ana.history.lock().await.history().announcements.is_empty());
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retention.pass().await.unwrap();
    assert_eq!(
        ana.history.lock().await.history().announcements.last_key_value().unwrap().1.covers,
        3
    );
    ana.database.close().await.unwrap();
}

/// The sealed bytes of the slots after `after` through `through`, as a new
/// device reads them.
async fn sealed(group: &RetentionGroup, after: u64, through: u64) -> u64 {
    let mut bytes = 0;
    for slot in after + 1..=through {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        bytes += group.storage.status(&path).await.unwrap().unwrap().size;
    }
    bytes
}

/// The newest announcement's slot, coverage and snapshot.
async fn newest(
    device: &RetentionDevice,
) -> Option<(coven_merge::Slot, u64, coven_format::admin::SnapshotFileId)> {
    let session = device.history.lock().await;
    let (slot, announcement) = session.history().announcements.last_key_value()?;
    Some((*slot, announcement.covers, coven_format::test_utils::newest_file(announcement)))
}

/// Move the clock past grace of every slot written so far.
fn pass_grace(group: &RetentionGroup) {
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
}

/// The step to the snapshot after one of `size` bytes is `step` bytes of slots.
fn the_next_snapshot_follows(size: u64, step: u64) {
    assert_eq!(super::step_after(size), step);
}

coven_foundation::test_cases! {
    test;
    the_next_snapshot_follows;
    a_snapshot_follows_a_mebibyte_of_slots(0, 1 << 20);
    a_snapshot_of_400_mebibytes_is_followed_after_one(400 << 20, 1 << 20);
    a_larger_snapshot_is_followed_after_a_four_hundredth(4000 << 20, 10 << 20);
}

/// Write a note of `length` bytes in a slot of its own.
async fn write_note(ana: &RetentionDevice, id: &'static str, length: usize) {
    let title = "x".repeat(length);
    ana.database
        .write(move |sql| {
            sql.execute("INSERT INTO notes(id,title) VALUES(?1,?2)", (id, title))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// The slots after the last snapshot request the next one once they reach the
/// step together. One note of more than half of it requests none. The next note
/// does, and the file has the two notes alone.
#[tokio::test]
async fn slots_after_the_last_announcement_request_the_next_snapshot() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    write_note(&ana, "a", 1).await;
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let taken = newest(&ana).await.unwrap();
    let (_, covers, _) = &taken;

    let half = super::FIRST_SNAPSHOT_BYTES as usize / 2;
    write_note(&ana, "b", half).await;
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(newest(&ana).await.unwrap(), taken);

    write_note(&ana, "c", half).await;
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    let session = ana.history.lock().await;
    let (_, next) = session.history().newest_usable(&coven_merge::Audience::Store).unwrap();
    let files: Vec<_> = next.files().iter().map(|file| (file.after, file.rows)).collect();
    assert_eq!(files, [(0, 1), (*covers, 2)]);
    drop(session);
    ana.database.close().await.unwrap();
}

/// A young store of small writes. Each write seals to more bytes than its
/// parts hold: its header, roots and signatures, and its slot's envelope. A
/// new device reads those sealed bytes, so they request the first snapshot:
/// this store's slots reach 1 MiB while its parts are still below it.
#[tokio::test]
async fn sealed_slot_bytes_request_the_first_snapshot_while_the_parts_are_below_it() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    let mut written = 0;
    let mut before;
    let covers = loop {
        before = sealed(&group, 0, ana.database.applied_slot().await.unwrap()).await;
        assert!(before < FIRST_SNAPSHOT_BYTES, "no snapshot after {before} bytes of slots");
        for _ in 0..250 {
            let id = written.to_string();
            ana.database
                .write(move |sql| {
                    sql.execute("INSERT INTO notes VALUES(?1,?2)", (id, "x".repeat(900)))?;
                    Ok(())
                })
                .await
                .unwrap();
            written += 1;
        }
        ana.retention.pass().await.unwrap();
        if let Some((_, covers, _)) = newest(&ana).await {
            break covers;
        }
    };
    let covered = sealed(&group, 0, covers).await;
    assert!(
        covered >= FIRST_SNAPSHOT_BYTES,
        "a first snapshot covering {covered} bytes of slots, {before} before its pass"
    );
    // The rows themselves, about 0.9 KiB each, stay well below 1 MiB.
    assert!(written * 1000 < FIRST_SNAPSHOT_BYTES, "{written} writes");
    ana.database.close().await.unwrap();
}

/// A snapshot's claim stays open when its slot create fails. The pass goes on
/// and writes the floor, which claims no slot, while the app's rename waits
/// with no record of its own, and lands in the pass that ends the claim
/// (§11.4).
#[tokio::test]
async fn an_open_claim_holds_back_other_sequence_work_and_no_more() {
    use coven_merge::Audience;
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "published", "kept by snapshot").await;
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    let snapshot = ana
        .operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: Audience::Store,
                purpose: coven_format::sequence::Purpose::Ordinary,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    let rename = ana
        .operations
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    let next = ana.database.applied_slot().await.unwrap() + 1;
    let slot = ObjectPath::slot(group.store, next.try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(slot, (StorageFailure::Network, 500))].into(),
            ..Faults::none()
        })
        .await;
    let floor = ObjectPath::floor(group.store);
    assert!(group.storage.status(&floor).await.unwrap().is_none());
    // The second pass runs while the snapshot's backoff holds.
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
        let claim = ana.database.current_claim().await.unwrap().unwrap();
        assert_eq!(claim.work, coven_database::ClaimWork::Operation(snapshot));
        assert_eq!(
            ana.database.operation_pending::<coven_sync_base::PendingRecord>(rename).await.unwrap(),
            None
        );
    }
    assert!(group.storage.status(&floor).await.unwrap().is_some());

    group.storage.set_faults(Faults::none()).await;
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(120));
    ana.retention.pass().await.unwrap();
    assert!(matches!(
        ana.operations.outcome(rename).await,
        Some(coven_sync_base::ChangeOutcome::Landed(_))
    ));
    assert!(ana.database.current_claim().await.unwrap().is_none());
    ana.database.close().await.unwrap();
}

/// Ben's pass asks for a snapshot of Garden, and Ana deletes the circle while
/// its body uploads. The snapshot ends refused, and the pass goes on (§11.4).
#[tokio::test]
async fn work_a_pass_starts_that_ends_refused_leaves_the_pass_going() {
    use coven_format::admin::StoreChange;
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    ana.operations
        .administer(StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    // Enough to ask for Garden's first snapshot, sent without retention so
    // that the next pass asks for it.
    ben.database
        .write(move |sql| {
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001',?1,?2)",
                (garden.to_string(), "x".repeat(2 * 1024 * 1024)),
            )?;
            Ok(())
        })
        .await
        .unwrap();
    ben.operations.pass().await.unwrap();

    let (uploading, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), uploading, held)
        .await;
    let delete = async {
        observed.await.unwrap();
        ana.operations.administer(StoreChange::DeleteCircle { circle: garden }).await.unwrap();
        resume.send(()).unwrap();
    };
    let (passed, ()) = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
        tokio::join!(ben.retention.pass(), delete)
    })
    .await
    .unwrap();
    passed.unwrap();
    assert!(ben.database.operations().await.unwrap().is_empty());
    let created: Vec<_> = ben
        .storage
        .request_trace()
        .into_iter()
        .filter(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_file_id().is_some())
        })
        .collect();
    let [coven_storage::test_utils::MemoryRequest::Create(body)] = &created[..] else {
        panic!("the pass asked for Garden's snapshot: {created:?}");
    };
    assert!(group.storage.status(body).await.unwrap().is_none(), "the refusal was undone");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

#[path = "sequence_snapshots_tests/history_of_files.rs"]
mod history_of_files;
#[path = "sequence_snapshots_tests/published_snapshots.rs"]
mod published_snapshots;
#[path = "sequence_snapshots_tests/unraised_audiences.rs"]
mod unraised_audiences;
