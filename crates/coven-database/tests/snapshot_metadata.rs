//! The metadata a snapshot records for the writes it covers.
use coven_database::test_support::TestStore;
use coven_database::test_utils::{notes_migrations, notes_tables};
use coven_database_base::snapshot_error::SnapshotError;
use coven_database_base::sqlite::StoreSql;

use coven_database_base::store_call::StoreCall;
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::*;
use coven_format::snapshot::WriteSlots;
use coven_format::snapshot_rows::AppliedWrite;
use coven_foundation::id_source::DeviceId;
use coven_merge::{MergeError, Timestamp, WriteId, WriteOracle};
use std::collections::BTreeMap;

/// Write `number` of `device`, in `slot`, stamped at `milliseconds`, having
/// read through slot `through`.
fn write(device: u64, number: u64, slot: u64, through: u64, milliseconds: u64) -> AppliedWrite {
    AppliedWrite {
        id: WriteId { device: DeviceId(device), number },
        slot: coven_merge::slot(slot),
        timestamp: Timestamp::new(milliseconds, 0, DeviceId(device)).unwrap(),
        read_through: through,
        schema_version: 1,
    }
}

/// Stage `writes` as snapshot 1's on a store's writer, then run `check`.
async fn staged<T>(
    writes: &[AppliedWrite],
    check: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> T,
) -> T {
    let store = TestStore::new();
    let database = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    let checked = database.inspect_writer(|db, call| {
        coven_database_domains::history::snapshot_metadata::create_table(db).unwrap();
        let sql = &*db;
        let metadata = SnapshotMetadata::staged(sql, 1);
        for write in writes {
            metadata.stage(write).unwrap();
        }
        drop(metadata);
        check(db, call)
    });
    database.close().await.unwrap();
    checked
}

fn refused_as_causal(result: Result<(), DbError>) -> WriteId {
    match result {
        Err(DbError::Snapshot(SnapshotError::Format(coven_format::Error::Merge(
            MergeError::CausalTimestamp(id),
        )))) => id,
        other => panic!("expected a causal timestamp refusal, got {other:?}"),
    }
}

fn refused_as_uncovered(result: Result<(), DbError>) {
    match result {
        Err(DbError::Snapshot(SnapshotError::Inconsistent(
            "applied write is outside snapshot coverage",
        ))) => {}
        other => panic!("expected a coverage refusal, got {other:?}"),
    }
}

/// A write past the snapshot's coverage, or one having read through its own
/// slot, is refused.
async fn an_uncovered_write_is_refused(slot: u64, through: u64) {
    let writes = [write(1, 1, slot, through, 1_000), write(2, 1, 1, 0, 2_000)];
    refused_as_uncovered(
        staged(&writes, |db, _| SnapshotMetadata::staged(db, 1).validate(2)).await,
    );
}

coven_foundation::test_cases! {
    tokio::test;
    an_uncovered_write_is_refused;
    a_write_past_the_snapshots_coverage_is_refused(3, 1);
    a_write_that_read_through_its_own_slot_is_refused(2, 2);
}

/// Ben's write in slot 2 read Ana's in slot 1, yet is stamped before it.
#[tokio::test]
async fn a_write_stamped_before_one_it_read_is_refused() {
    let writes = [write(1, 1, 1, 0, 2_000), write(2, 1, 2, 1, 1_500)];
    let refused = refused_as_causal(
        staged(&writes, |db, _| SnapshotMetadata::staged(db, 1).validate(2)).await,
    );
    assert_eq!(refused, writes[1].id);
}

/// Ana's second write read no slot, but follows her first, which is stamped
/// after it.
#[tokio::test]
async fn a_write_stamped_before_its_devices_earlier_write_is_refused() {
    let writes = [write(1, 1, 1, 0, 2_000), write(1, 2, 2, 0, 1_500)];
    let refused = refused_as_causal(
        staged(&writes, |db, _| SnapshotMetadata::staged(db, 1).validate(2)).await,
    );
    assert_eq!(refused, writes[1].id);
}

/// Ben's write in slot 2 read no slot, so Ana's in slot 1 may be stamped
/// after it.
#[tokio::test]
async fn a_write_need_not_follow_an_earlier_slot_it_did_not_read() {
    let writes = [write(1, 1, 1, 0, 2_000), write(2, 1, 2, 0, 1_500)];
    staged(&writes, |db, _| SnapshotMetadata::staged(db, 1).validate(2)).await.unwrap();
}

/// Checking a snapshot's writes reads each write a bounded number of times,
/// however many there are. A library whose every upload wrote a slot holds
/// tens of thousands, and checking each against every other took most of a
/// restore.
#[tokio::test]
async fn checking_a_snapshots_writes_takes_steps_in_proportion_to_them() {
    const WRITES: u64 = 500;
    // Ten devices take turns, each write having read every slot before it.
    let writes: Vec<_> = (1..=WRITES)
        .map(|slot| write(slot % 10 + 1, slot / 10 + 1, slot, slot - 1, 1_000 + slot))
        .collect();
    let steps = staged(&writes, |db, _| {
        db.with_profile(|db| SnapshotMetadata::staged(db, 1).validate(WRITES)).unwrap();
        // Each statement's count is its total so far, so its last one counts.
        let mut steps: BTreeMap<String, i32> = BTreeMap::new();
        for statement in db.profiled_statements() {
            steps.insert(statement.sql, statement.vm_steps);
        }
        steps.values().map(|steps| i64::from(*steps)).sum::<i64>()
    })
    .await;
    assert!(steps < 50 * WRITES as i64, "{steps} steps checking {WRITES} writes");
}

/// A write named only as an identity has landed when its device has an applied
/// write numbered at or above it.
#[tokio::test]
async fn a_landed_write_is_known() {
    let writes = [write(1, 3, 1, 0, 1_000), write(1, 5, 2, 0, 2_000)];
    let named = [4, 1, 5, 6].map(|number| WriteId { device: DeviceId(1), number });
    let read = staged(&writes, |db, _| SnapshotMetadata::staged(db, 1).read_ahead([], named))
        .await
        .unwrap();
    assert_eq!(named.map(|id| read.landed(id).unwrap()), [true, true, true, false]);
}

/// No write of a device without an applied one has landed.
#[tokio::test]
async fn a_device_without_writes_has_landed_none() {
    let other = WriteId { device: DeviceId(2), number: 1 };
    let read = staged(&[write(1, 1, 1, 0, 1_000)], |db, _| {
        SnapshotMetadata::staged(db, 1).read_ahead([], [other])
    })
    .await
    .unwrap();
    assert!(!read.landed(other).unwrap());
}

/// The threads that check records read of a write what the connection does, and
/// that a write the snapshot lacks is missing.
#[tokio::test]
async fn writes_read_ahead_answer_as_the_connection_does() {
    let writes = [write(1, 1, 1, 0, 1_000), write(2, 1, 2, 1, 2_000)];
    let [first, second] = [writes[0].id, writes[1].id];
    let missing = WriteId { device: DeviceId(3), number: 1 };
    staged(&writes, |db, _| {
        let metadata = SnapshotMetadata::staged(db, 1);
        let read = metadata.read_ahead([first, second, missing], []).unwrap();
        for id in [first, second, missing] {
            assert_eq!(read.timestamp(id).unwrap(), metadata.timestamp(id).unwrap());
        }
        assert_eq!(read.slot(second).unwrap(), Some(writes[1].slot));
        assert_eq!(read.slot(missing).unwrap(), None);
        for (reader, earlier) in [(second, first), (first, second)] {
            let had_read = read.had_read(reader, earlier).unwrap();
            assert_eq!(had_read, metadata.had_read(reader, earlier).unwrap());
            assert_eq!(had_read, reader == second);
        }
    })
    .await;
}

/// A staged write whose metadata cannot be read fails with SQLite's error,
/// not as a write the snapshot lacks.
#[tokio::test]
async fn a_failed_read_of_a_staged_write_keeps_its_error() {
    let writes = [write(1, 1, 1, 0, 1_000)];
    let id = writes[0].id;
    staged(&writes, |db, _| {
        db.batch("DROP TABLE temp._coven_snapshot_writes").unwrap();
        let sql = &*db;
        let metadata = SnapshotMetadata::staged(sql, 1);
        for result in [
            metadata.timestamp(id).map(drop),
            metadata.had_read(id, id).map(drop),
            metadata.read_ahead([id], []).map(drop).map_err(MetadataFailure::from),
            metadata.read_ahead([], [id]).map(drop).map_err(MetadataFailure::from),
        ] {
            match result.map_err(MetadataFailure::snapshot) {
                Err(DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(..))) => {}
                other => panic!("expected SQLite's error, got {other:?}"),
            }
        }
        drop(metadata);
        coven_database_domains::history::snapshot_metadata::create_table(sql).unwrap();
    })
    .await;
}
