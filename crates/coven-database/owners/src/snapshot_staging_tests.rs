use crate::test_support::library::edited;
use crate::test_support::snapshots::{decode, frames, id, SnapshotFrames};
use crate::test_support::{notes, sql, NOTES};
use crate::test_support::{MadeStores, TestStore};
use crate::{SnapshotStaging, StoreDatabase};
use coven_database_base::snapshot_error::StagedDigest;
use coven_database_base::{DbError, SnapshotError};
use coven_database_domains::staging::snapshot_layout::staged_table_name;
use coven_format::snapshot::{section, SnapshotRecord};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::io::Cursor;

/// A store with one note, open, and its snapshot of the store audience.
async fn fixture() -> (TestStore, StoreDatabase, SnapshotFrames) {
    static MADE: MadeStores<1, SnapshotFrames> = MadeStores::new();
    let ([store], snapshot) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let db = store.schema(notes(), NOTES).await.unwrap();
            sql(&db, "INSERT INTO notes VALUES('n','kept','')").await.unwrap();
            let snapshot = frames(&db, Audience::Store).await;
            ([db], snapshot)
        })
        .await;
    let db = store.schema(notes(), NOTES).await.unwrap();
    (store, db, snapshot)
}

async fn staged(db: &StoreDatabase, snapshot: &SnapshotFrames) -> SnapshotStaging {
    crate::test_utils::stage_plaintext(
        db,
        id(Audience::Store),
        snapshot.prefix.clone(),
        Cursor::new(snapshot.concat()),
    )
    .await
    .unwrap()
}

fn reload(
    db: &StoreDatabase,
    covers: u64,
    snapshots: Vec<SnapshotStaging>,
) -> coven_database_transactions::SnapshotReload<
    SnapshotStaging,
    coven_database_transactions::DownloadedWriteStream<std::io::Empty>,
> {
    coven_database_transactions::SnapshotReload {
        target: covers,
        snapshots: snapshots
            .into_iter()
            .map(|snapshot| coven_database_transactions::SnapshotSource::Stored {
                id: id(Audience::Store),
                input: snapshot,
            })
            .collect(),
        slots: vec![],
        state: db.inspect_writer(|db, _| {
            coven_database_domains::store::store_state_tables::read(db).unwrap()
        }),
        reads: Default::default(),
        not_left: Default::default(),
        roles: Vec::new(),
        cutoffs: vec![],
        provider_access: Vec::new(),
        boundaries: vec![],
        operation: None,
        rebuilds: Vec::new(),
        member: crate::test_support::member(1),
        authorship: std::sync::Arc::new(crate::test_utils::TestAuthorship),
    }
}

/// Loading reads a staged snapshot once and removes its records with the
/// load's own commit (§16.2).
#[tokio::test]
async fn a_load_removes_the_records_it_staged() {
    let (_store, db, snapshot) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    db.load_snapshots::<crate::test_support::pending::Record, _>(
        reload(&db, snapshot.prefix.through, vec![staged]),
        None,
    )
    .await
    .unwrap();
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// Two stagings of one body put the same records in their tables in the same
/// order, so they have one digest (§16.2).
#[tokio::test]
async fn two_stagings_of_one_body_have_one_digest() {
    let (_store, db, _) = fixture().await;
    sql(&db, "INSERT INTO notes VALUES('m','more',''),('a','again','')").await.unwrap();
    sql(&db, "UPDATE notes SET body='edited' WHERE id='n'").await.unwrap();
    sql(&db, "DELETE FROM notes WHERE id='m'").await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let first = staged(&db, &snapshot).await;
    let second = staged(&db, &snapshot).await;
    assert_eq!(first.digest().await.unwrap(), second.digest().await.unwrap());
    drop((first, second));
    db.close().await.unwrap();
}

/// A creation that names a write one above its device's last is refused as it
/// stages, whether section 0 is in its batch, `together`, or in one before it,
/// whose device numbers this batch reads from the staged writes (§16.2).
async fn a_creation_by_a_write_that_never_landed_is_refused(together: bool) {
    use coven_format::snapshot::{SnapshotEncoder, SnapshotRecord};
    let (_store, db, snapshot) = fixture().await;
    let (header, mut records) = decode(&snapshot);
    let creation = records
        .iter()
        .position(|record| matches!(record, SnapshotRecord::Creation(_)))
        .expect("the note has a creation");
    let last = records
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Write(write) => Some(write.id),
            _ => None,
        })
        .max()
        .expect("the note's write landed");
    let SnapshotRecord::Creation(created) = &mut records[creation] else { unreachable!() };
    created.write = coven_merge::WriteId { number: last.number + 1, ..last };
    created.creator.write = created.write;
    let (mut encoder, mut bytes) = SnapshotEncoder::start(header).unwrap();
    let mut before = 0;
    for (n, record) in records.into_iter().enumerate() {
        if n == creation {
            before = bytes.len();
        }
        bytes.extend(encoder.record(record).unwrap());
    }
    bytes.extend(encoder.finish().unwrap());
    let mut staging =
        db.stage_snapshot(id(Audience::Store), snapshot.prefix.clone()).await.unwrap();
    if !together {
        staging.stage(bytes.drain(..before).collect()).await.unwrap();
    }
    let refused = staging.stage(bytes).await.unwrap_err();
    assert!(refused.to_string().contains("snapshot write coverage"), "{refused:?}");
    drop(staging);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_creation_by_a_write_that_never_landed_is_refused;
    a_creation_beside_its_devices_writes_is_checked(true);
    a_creation_in_a_later_batch_is_checked(false);
}

/// The digest of a staging of the store's one note, before and after `change`,
/// which gets the staging's id and returns a statement over its staged records.
async fn digests_around(change: impl FnOnce(i64) -> String + Send + 'static) -> [StagedDigest; 2] {
    let (_store, db, snapshot) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    let before = staged.digest().await.unwrap();
    let id = staged.id().unwrap();
    staged
        .database
        .call(move |inner| {
            inner.inputs.write(|db, _| {
                assert!(db.execute(&change(id), [])? > 0);
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    let after = staged.digest().await.unwrap();
    drop(staged);
    db.close().await.unwrap();
    [before, after]
}

#[tokio::test]
async fn a_staged_writes_schema_version_is_in_the_digest() {
    let [before, after] = digests_around(|id| {
        format!(
            "UPDATE temp._coven_snapshot_writes SET schema_version=schema_version+1 WHERE source={id}"
        )
    })
    .await;
    assert_ne!(before, after);
}

/// A text and a blob of the same bytes differ on the disk by one bit.
#[tokio::test]
async fn a_text_that_became_a_blob_changes_the_digest() {
    let [before, after] = digests_around(|id| {
        // `coven_v1` is the staged value of the note's second column.
        let rows = staged_table_name(id, "rows_notes");
        format!("UPDATE {rows} SET coven_v1=CAST(coven_v1 AS BLOB)")
    })
    .await;
    assert_ne!(before, after);
}

/// A staged snapshot whose records changed on this device since staging
/// ended, to records that are all valid, is not loaded: staging kept a digest
/// of its records and the load compares it first (§16.2). The load removes
/// the records as any failed load does.
#[tokio::test]
async fn a_load_of_a_staging_changed_since_it_ended_fails() {
    let (_store, db, snapshot) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    db.damage_next_staged_read(crate::StagedDamage::Row).await.unwrap();
    assert!(matches!(
        db.load_snapshots::<crate::test_support::pending::Record, _>(
            reload(&db, snapshot.prefix.through, vec![staged]),
            None
        )
        .await,
        Err(DbError::DamagedDatabase)
    ));
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// A failed load ends the operations that staged its snapshots: it removes
/// their records before it reports the failure.
#[tokio::test]
async fn a_failed_load_removes_the_records_it_staged() {
    let (_store, db, snapshot) = fixture().await;
    let first = staged(&db, &snapshot).await;
    let second = staged(&db, &snapshot).await;
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    assert!(matches!(
        db.load_snapshots::<crate::test_support::pending::Record, _>(
            reload(&db, snapshot.prefix.through, vec![first, second]),
            None
        )
        .await,
        Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(
            "reload repeats an audience"
        )))
    ));
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// A staging whose stream hasn't reached its end can't be loaded; the load
/// that refuses it removes its records.
#[tokio::test]
async fn an_unfinished_staging_does_not_load() {
    let (_store, db, snapshot) = fixture().await;
    let bytes = snapshot.concat();
    let mut staging =
        db.stage_snapshot(id(Audience::Store), snapshot.prefix.clone()).await.unwrap();
    staging.stage(bytes[..bytes.len() / 2].to_vec()).await.unwrap();
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    assert!(matches!(
        db.load_snapshots::<crate::test_support::pending::Record, _>(
            reload(&db, snapshot.prefix.through, vec![staging]),
            None
        )
        .await,
        Err(DbError::Snapshot(coven_database_base::SnapshotError::Body { error, .. }))
            if matches!(*error, DbError::Invariant { .. })
    ));
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// A batch that fails its checks ends the staging: no later batch stages,
/// and discarding removes what earlier batches committed.
#[tokio::test]
async fn a_failed_batch_ends_its_staging() {
    let (_store, db, snapshot) = fixture().await;
    let (first, rest) = snapshot.frames.split_at(snapshot.frames.len() / 2);
    let mut staging =
        db.stage_snapshot(id(Audience::Store), snapshot.prefix.clone()).await.unwrap();
    staging.stage(first.concat()).await.unwrap();
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    // A second header is no record.
    assert!(staging.stage(first[0].clone()).await.is_err());
    assert!(matches!(staging.stage(rest.concat()).await, Err(DbError::Invariant { .. })));
    staging.discard().await.unwrap();
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// A staging its caller abandoned, as a cancelled restore does, removes its
/// records as it drops.
#[tokio::test]
async fn an_abandoned_staging_removes_its_records() {
    let (_store, db, snapshot) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    drop(staged);
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, db.abandoned_stagings_removed())
        .await
        .expect("the abandoned staging's removal ends");
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}

/// Records staged on one store's input connection aren't another's to load;
/// the load that refuses them has their own store remove them.
#[tokio::test]
async fn another_store_cannot_load_a_staged_snapshot() {
    let (_store, db, snapshot) = fixture().await;
    let (_other, elsewhere, _) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    assert!(matches!(
        elsewhere
            .load_snapshots::<crate::test_support::pending::Record, _>(
                reload(&elsewhere, snapshot.prefix.through, vec![staged]),
                None
            )
            .await,
        Err(DbError::Invariant { .. })
    ));
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
    elsewhere.close().await.unwrap();
}

/// A load refused before it runs, whose staged records can't then be
/// removed, reports both failures (§16.2).
#[tokio::test]
async fn a_failed_load_whose_staging_cant_be_removed_keeps_both_failures() {
    let (_store, db, snapshot) = fixture().await;
    let (_other, elsewhere, _) = fixture().await;
    let staged = staged(&db, &snapshot).await;
    // Only the input database holds the staged records; making it read-only
    // refuses the removal of their tables.
    db.inspect_connections(|connection| {
        let file: String = connection
            .query_row("SELECT file FROM pragma_database_list WHERE name='main'", [], |r| r.get(0))
            .unwrap();
        if file.ends_with("inputs.db") {
            connection.batch("PRAGMA query_only=ON").unwrap();
        }
    });
    let refused = elsewhere
        .load_snapshots::<crate::test_support::pending::Record, _>(
            reload(&elsewhere, snapshot.prefix.through, vec![staged]),
            None,
        )
        .await;
    let Err(DbError::StagingCleanup { operation, cleanup }) = refused else {
        panic!("the refusal and the failed removal must both be reported")
    };
    assert!(matches!(*operation, DbError::Invariant { .. }), "{operation:?}");
    assert!(matches!(*cleanup, DbError::Sqlite(_)), "{cleanup:?}");
    db.close().await.unwrap();
    elsewhere.close().await.unwrap();
}

/// A snapshot lists each row that it has a record of (D7.1). One whose list
/// lacks a row is refused as damaged as its staging ends.
#[tokio::test]
async fn a_record_of_a_row_that_the_snapshot_does_not_list_is_refused() {
    let (_store, db, snapshot) = fixture().await;
    let unlisted = edited(&snapshot, |header, records| {
        records.retain(|record| !matches!(record, SnapshotRecord::Listed(_)));
        assert_eq!(header.counts[section::LISTED], 1);
        header.counts[section::LISTED] = 0;
    });
    let mut staging =
        db.stage_snapshot(id(Audience::Store), snapshot.prefix.clone()).await.unwrap();
    staging.stage(unlisted).await.unwrap();
    let refused = staging.finish().await;
    assert!(
        matches!(
            &refused,
            Err(DbError::Snapshot(SnapshotError::Inconsistent(reason)))
                if reason.contains("doesn't list")
        ),
        "{refused:?}"
    );
    staging.discard().await.unwrap();
    db.close().await.unwrap();
}

/// A snapshot of the changes after a slot isn't an audience's whole state, so
/// it is refused instead of loaded as one.
#[tokio::test]
async fn a_snapshot_of_the_changes_after_a_slot_is_refused() {
    let (_store, db, snapshot) = fixture().await;
    let mut prefix = snapshot.prefix.clone();
    (prefix.after, prefix.through) = (1, 2);
    let later = edited(&snapshot, |header, _| {
        (header.after, header.through) = (1, 2);
    });
    let mut staging = db.stage_snapshot(id(Audience::Store), prefix).await.unwrap();
    let staged = staging.stage(later).await;
    assert!(
        matches!(
            &staged,
            Err(DbError::Snapshot(SnapshotError::Inconsistent(reason)))
                if reason.contains("after a slot")
        ),
        "{staged:?}"
    );
    staging.discard().await.unwrap();
    db.close().await.unwrap();
}
