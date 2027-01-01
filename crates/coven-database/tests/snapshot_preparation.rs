//! Staging and installing a snapshot decode and check its records outside the application writer.
use coven_database::test_support::snapshots::{frames, id, load_one, load_staged, SnapshotFrames};
use coven_database::test_support::TestStore;
use coven_database::test_support::{notes, sql, NOTES};
use coven_database::test_utils::TestAuthorship;
use coven_foundation::clock::HANG_GUARD;
use coven_merge::Audience;
use std::io::Cursor;
use std::sync::Arc;

#[tokio::test]
async fn snapshot_installation_does_not_decode_prepared_records_under_the_writer() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','before','')").await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let counter = coven_foundation::test_work::Counter::new();
    let bytes = snapshot.concat();
    counter
        .run(load_one(&db, id(Audience::Store), snapshot.prefix, Cursor::new(bytes)))
        .await
        .unwrap();
    let counts = counter.take();
    assert!(counts.snapshot_decodes > 0);
    assert!(counts.decodes > 0, "the real snapshot decoder was measured");
    assert_eq!(counts.snapshot_decodes_with_writer, 0);
    db.close().await.unwrap();
}

/// Staging decodes each batch on the input connection and commits it there,
/// so the application can write between batches, before loading takes the
/// writer (§21.2).
#[tokio::test]
async fn staging_a_snapshot_leaves_the_application_writer_available() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','before','')").await.unwrap();
    let SnapshotFrames { prefix, frames } = frames(&db, Audience::Store).await;
    let bytes = frames.concat();
    let (first, rest) = bytes.split_at(bytes.len() / 2);
    let through = prefix.through;
    let begun = db.begin_load().await.unwrap();
    let mut staging = begun.stage_snapshot(id(Audience::Store), prefix).await.unwrap();
    staging.stage(first.to_vec()).await.unwrap();
    assert!(db.staged_snapshot_records().await.unwrap() > 0);
    tokio::time::timeout(HANG_GUARD, sql(&db, "UPDATE notes SET title='while staging'"))
        .await
        .expect("snapshot staging held the application writer")
        .unwrap();
    staging.stage(rest.to_vec()).await.unwrap();
    staging.finish().await.unwrap();
    load_staged(&db, id(Audience::Store), through, staging, Arc::new(TestAuthorship))
        .await
        .unwrap();
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    db.close().await.unwrap();
}
