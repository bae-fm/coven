//! What reading the upload queue's sending state costs.

use coven_database::test_support::files::namespaces;
use coven_database::test_support::TestStore;
use coven_database::test_utils::report_time;
use coven_database_base::{DbError, Provenance};
use coven_database_transactions::Migration;
use coven_foundation::id_source::{DeviceId, ObjectId};
use std::time::Duration;

/// Where an attempt starts, which the measured reads don't show.
const PROGRESS: coven_database_base::TransferProgress =
    coven_database_base::TransferProgress { bytes_transferred: 0, bytes_total: 1 };

/// A music library's queue: `files` tracks of 10 per release, every one
/// queued, and three of them being sent.
async fn queued_tracks(
    files: usize,
) -> (TestStore, coven_database::StoreDatabase, Vec<coven_database_base::Transferring>) {
    use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
    let store = TestStore::new();
    let db = store
        .builder(
            vec![SyncedTable::new("tracks", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file"))],
            vec![Migration::addition(
                1,
                "tracks",
                "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL,
                 file TEXT);
                 CREATE INDEX tracks_release ON tracks(release_id);
                 CREATE INDEX tracks_file ON tracks(file);",
            )],
        )
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    db.commit_writer(|writer, _| {
        writer
            .batch(&format!(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{files})
                   INSERT INTO tracks(id,release_id,file) SELECT 't' || i, 'r' || ((i-1)/10+1),
                       lower(printf('%08x-0000-4000-8000-%012x',i,i)) FROM n;"
            ))
            .unwrap();
        coven_database_domains::files::file_queue::queue_track_files(writer);
    });
    let sending = (1..=3)
        .map(|i| {
            let id = uuid::Uuid::from_u128(i * (files as u128 / 4));
            db.uploads_in_flight().start(DeviceId(0), ObjectId(id), Vec::new(), PROGRESS)
        })
        .collect();
    (store, db, sending)
}

/// What reading the queue's sending state costs at 10,000 and 20,000 queued
/// files: the whole queue counted, the `sending` column counted, and the
/// releases being sent, found from `coven_sending`.
pub(crate) async fn reading_what_is_being_sent() {
    for files in [10_000, 20_000] {
        let (_store, db, _sending) = queued_tracks(files).await;
        let mut timings = Vec::new();
        for (name, sql) in [
            ("whole queue", "SELECT count(*) FROM coven_uploads"),
            ("sending column", "SELECT count(*) FROM coven_uploads WHERE sending"),
            (
                "releases being sent",
                "SELECT count(DISTINCT t.release_id) FROM coven_sending AS s
                 JOIN tracks AS t ON t.file=s.file",
            ),
            (
                "one release's sending files",
                "SELECT count(*) FROM coven_sending AS s
                 JOIN tracks AS t ON t.file=s.file
                 WHERE t.release_id=(SELECT release_id FROM tracks
                                     WHERE rowid=(SELECT max(rowid)/4 FROM tracks))",
            ),
        ] {
            let mut best = Duration::MAX;
            let mut answer = 0;
            for _ in 0..5 {
                let started = std::time::Instant::now();
                answer = db
                    .read(move |read| {
                        Ok::<_, DbError>(read.query_row(sql, [], |r| r.get::<_, i64>(0))?)
                    })
                    .await
                    .unwrap();
                best = best.min(started.elapsed());
            }
            report_time(&format!("sending_state/{files}/{name}"), best);
            timings.push(format!("{name} {answer} in {best:?}"));
        }
        eprintln!("{files} queued: {}", timings.join("; "));
        db.close().await.unwrap();
    }
}
