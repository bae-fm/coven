use super::*;
use crate::test_support::TestStore;
use crate::write::tests::file_write::{complete_uploads, namespaces, open, stage, tables, SCHEMA};
use coven_database_base::{DbError, Namespace, Provenance, SchemaError};
use coven_database_transactions::Migration;
#[cfg(unix)]
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::{FileLease, LeasePlace};

/// A stored file of these bytes, referenced by row `7`.
pub(crate) async fn stored(db: &StoreDatabase, bytes: Vec<u8>) -> FileRef {
    let file = stage(db, bytes, true).await.unwrap();
    complete_uploads(db).await;
    db.file_ref(file).await.unwrap()
}

/// A whole cache file can't take a name the cache area still has in use:
/// a range being written, or bytes recorded for removal.
#[tokio::test]
async fn a_cache_reservation_refuses_a_name_the_cache_still_uses() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    let owner = FileDatabase::new(db.clone());
    for (table, name) in
        [("_coven_cache_writes(path)", "writing"), ("_coven_file_removals(area,path)", "removing")]
    {
        let values = if table.contains("area") { "('cache',?1)" } else { "(?1)" };
        db.commit_writer(|db, _| {
            db.execute(&format!("INSERT INTO {table} VALUES{values}"), [name]).unwrap()
        });
        assert!(
            matches!(
                owner.reserve_cache_file(&file, FileName::new(name).unwrap()).await,
                Err(DbError::FileNameReused { name: reused }) if reused.as_str() == name
            ),
            "{name}"
        );
    }
    drop(owner);
    db.close().await.ok();
}

#[tokio::test]
async fn reopen_waits_for_a_cache_reservation_after_its_database_owner_drops() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    let owner = FileDatabase::new(db.clone());
    let reservation =
        owner.reserve_cache_file(&file, FileName::new("reserved").unwrap()).await.unwrap();
    drop(db);
    drop(owner);
    // The reservation's copy is still being written: a reopen removing its
    // recorded name would delete bytes a live writer owns (Appendix C.3),
    // so the store stays closing until it drops, not live.
    let waits = store.when_open_waits();
    let mut reopen = Box::pin(open(&store, Provenance::AppProvided));
    crate::test_support::until_waiting(&mut reopen, waits).await;
    drop(reservation);
    let reopened = reopen.await;
    assert_eq!(local_count(&reopened, "_coven_file_removals"), 0);
    reopened.close().await.unwrap();
}

#[test]
fn cancelled_cache_reservations_drop_outside_a_runtime_and_record_cleanup_failures() {
    use crate::write::tests::file_write::local_count;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut panicked = Vec::new();
    for refuse_cleanup in [false, true] {
        let store = TestStore::new();
        let db = runtime.block_on(open(&store, Provenance::AppProvided));
        let file = runtime.block_on(stored(&db, vec![5; 3]));
        let owner = FileDatabase::new(db.clone());
        let name = FileName::new("reserved").unwrap();
        let reservation = runtime.block_on(owner.reserve_cache_file(&file, name.clone())).unwrap();
        let path = store.database_path().parent().unwrap().join("cache").join(name.as_str());
        if refuse_cleanup {
            std::fs::create_dir(&path).unwrap();
        } else {
            std::fs::write(&path, b"unclaimed").unwrap();
        }
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(reservation))).is_err() {
            panicked.push(refuse_cleanup);
        }
        assert_eq!(local_count(&db, "_coven_file_removals"), 1);
        runtime.block_on(db.close()).unwrap();
        let opened = runtime.block_on(
            store
                .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
                .namespaces(namespaces(Provenance::AppProvided))
                .open(),
        );
        let reopened = if refuse_cleanup {
            assert!(matches!(
                opened,
                Err(coven_database_base::OpenError::Database(DbError::FileCleanup { .. }))
            ));
            store.assert_writer_unlocked();
            let sql = sqlive::rusqlite::Connection::open(store.database_path()).unwrap();
            assert_eq!(
                sql.query_row("SELECT count(*) FROM _coven_file_removals", [], |r| r
                    .get::<_, u32>(0))
                    .unwrap(),
                1
            );
            drop(sql);
            std::fs::remove_dir(&path).unwrap();
            runtime.block_on(open(&store, Provenance::AppProvided))
        } else {
            opened.unwrap()
        };
        assert_eq!(local_count(&reopened, "_coven_file_removals"), 0);
        assert!(!path.exists());
        runtime.block_on(reopened.close()).unwrap();
    }
    assert!(panicked.is_empty(), "cancelling cache reservations needed a runtime: {panicked:?}");
}

/// Stage these bytes of either kind for row `7`, inserting or updating it.
async fn stage_kind(
    db: &StoreDatabase,
    kind: &Provenance,
    originals: &std::path::Path,
    bytes: Vec<u8>,
    insert: bool,
) -> Result<coven_foundation::id_source::FileId, DbError> {
    match kind {
        Provenance::AppProvided => stage(db, bytes, insert).await,
        Provenance::UserProvided => {
            let path = originals.join(format!("{}", bytes.len()));
            std::fs::write(&path, &bytes).unwrap();
            let prepared =
                coven_database_base::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
                    .await
                    .unwrap();
            db.write_as::<_, _, DbError>(move |sql| {
                let file =
                    sql.put_user_file("files", prepared, coven_database_base::Place::Cloud)?;
                sql.execute(
                    "INSERT INTO files(id,file) VALUES('7',?1)
                         ON CONFLICT(id) DO UPDATE SET file=excluded.file",
                    [file],
                )?;
                Ok(file)
            })
            .await
        }
    }
}

#[tokio::test]
async fn chunk_hashes_belong_to_the_queued_upload_whatever_its_rows_become() {
    use crate::write::tests::file_write::local_count;
    use coven_crypto::ContentHasher;
    use coven_format::chunks::CHUNK_SIZE;
    let hashes = |bytes: &[u8]| {
        bytes
            .chunks(CHUNK_SIZE)
            .map(|chunk| {
                let mut hash = ContentHasher::new();
                hash.update(chunk);
                hash.finish()
            })
            .collect::<Vec<_>>()
    };
    for provenance in [Provenance::UserProvided, Provenance::AppProvided] {
        for change in ["none", "retarget", "delete"] {
            let store = TestStore::new();
            let db = open(&store, provenance.clone()).await;
            let originals = tempfile::tempdir().unwrap();
            let first_bytes = vec![17; CHUNK_SIZE + 1];
            stage_kind(&db, &provenance, originals.path(), first_bytes.clone(), true)
                .await
                .unwrap();
            let first = FileDatabase::new(db.clone()).uploads().await.unwrap().remove(0);
            // One hash per chunk, recorded with the queue in the staging write.
            assert_eq!(local_count(&db, "_coven_file_chunks"), 2);
            let second_bytes = vec![18; CHUNK_SIZE * 2];
            match change {
                "retarget" => {
                    stage_kind(&db, &provenance, originals.path(), second_bytes.clone(), false)
                        .await
                        .unwrap();
                }
                "delete" => db
                    .write(|sql| {
                        sql.execute("DELETE FROM files", [])?;
                        Ok(())
                    })
                    .await
                    .unwrap(),
                _ => {}
            }
            // Crash recovery: the queue and its hashes survive reopening.
            db.close().await.unwrap();
            let db = open(&store, provenance.clone()).await;
            let owner = FileDatabase::new(db.clone());
            for (index, expected) in hashes(&first_bytes).into_iter().enumerate() {
                assert_eq!(
                    owner.upload_chunk_hash(&first.location, index as u64).await.unwrap(),
                    expected
                );
            }
            assert!(owner
                .open_upload_source(&first, LeasePlace::for_test().await)
                .await
                .unwrap()
                .is_some());
            if change == "retarget" {
                let second = owner
                    .uploads()
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|upload| upload.id != first.id)
                    .unwrap();
                assert_eq!(local_count(&db, "_coven_file_chunks"), 4);
                for (index, expected) in hashes(&second_bytes).into_iter().enumerate() {
                    assert_eq!(
                        owner.upload_chunk_hash(&second.location, index as u64).await.unwrap(),
                        expected
                    );
                }
            }
            owner.complete_upload(first.id, ()).await.unwrap();
            // Completing one upload cannot delete another's facts.
            assert_eq!(
                local_count(&db, "_coven_file_chunks"),
                if change == "retarget" { 2 } else { 0 }
            );
            assert!(matches!(
                owner.upload_chunk_hash(&first.location, 0).await,
                Err(DbError::DamagedDatabase)
            ));
            db.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn an_empty_file_queues_no_chunk_hash_and_a_missing_one_is_damage() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let owner = FileDatabase::new(db.clone());
    stage(&db, Vec::new(), true).await.unwrap();
    assert_eq!(local_count(&db, "_coven_file_chunks"), 0);
    assert_eq!(owner.uploads().await.unwrap().len(), 1);
    stage(&db, vec![5; 3], false).await.unwrap();
    // The empty file went with its last reference; its upload waits only
    // for retirement.
    let uploads = owner.uploads().await.unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(local_count(&db, "_coven_file_chunks"), 1);
    db.commit_writer(|db, _| coven_database_domains::files::file_queue::lose_chunk_hashes(db));
    assert!(matches!(
        owner.upload_chunk_hash(&uploads[0].location, 0).await,
        Err(DbError::DamagedDatabase)
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_damaged_queue_row_fails_the_query_instead_of_emptying_it() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let owner = FileDatabase::new(db.clone());
    stage(&db, vec![5; 3], true).await.unwrap();
    assert_eq!(owner.uploads().await.unwrap().len(), 1);
    // A stored time no decoder accepts: decoding stored facts finds damage.
    db.commit_writer(|db, _| coven_database_domains::files::file_queue::damage_queued_times(db));
    assert!(matches!(owner.uploads().await, Err(DbError::DamagedDatabase)));
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_staged_file_and_its_upload_commit_or_roll_back_together() {
    use crate::write::tests::file_write::{local_count, owned_paths};
    for provenance in [Provenance::AppProvided, Provenance::UserProvided] {
        let store = TestStore::new();
        let database = open(&store, provenance.clone()).await;
        let originals = tempfile::tempdir().unwrap();
        let owner = FileDatabase::new(database.clone());
        database.inspect_writer(|sql, _| {
            sql.fail_at(
                "_coven_refuse_upload",
                "BEFORE INSERT ON _coven_file_uploads",
                "queue unavailable",
            );
        });
        let rejected =
            stage_kind(&database, &provenance, originals.path(), b"source".to_vec(), true).await;
        assert!(matches!(rejected, Err(DbError::Sqlite(_))), "{rejected:?}");
        assert_eq!(local_count(&database, "files"), 0);
        assert_eq!(local_count(&database, "coven_files"), 0);
        assert_eq!(local_count(&database, "_coven_device_files"), 0);
        assert_eq!(local_count(&database, "_coven_user_files"), 0);
        assert_eq!(local_count(&database, "_coven_file_chunks"), 0);
        assert!(owned_paths(&store).is_empty());
        assert!(owner.uploads().await.unwrap().is_empty());
        database.inspect_writer(|sql, _| sql.batch("DROP TRIGGER _coven_refuse_upload").unwrap());
        let file = stage_kind(&database, &provenance, originals.path(), b"source".to_vec(), true)
            .await
            .unwrap();
        let reference = database.file_ref(file).await.unwrap();
        assert!(matches!(
            owner.open_local(&reference, LeasePlace::for_test().await).await.unwrap(),
            coven_database_domains::Located::Here(_)
        ));
        let queued = owner.uploads().await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].files, [file]);
        let queued_id = queued[0].id;
        database
            .write(|sql| {
                sql.execute("UPDATE files SET title='renamed'", [])?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(owner.uploads().await.unwrap().len(), 1);
        database.close().await.unwrap();
        let database = open(&store, provenance.clone()).await;
        let queued = FileDatabase::new(database.clone()).uploads().await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].id, queued_id);
        assert_eq!(queued[0].files, [file]);
        database.close().await.unwrap();
    }
}

/// One verified range is one cache file and one row; each chunk in it reads
/// back at its own offset. A range overlapping a published one is not
/// written, and a crash while writing one leaves bytes that opening removes
/// (Appendix C.3).
#[tokio::test]
async fn cache_ranges_publish_whole_and_never_overlap() {
    use crate::write::tests::file_write::local_count;
    const CHUNK: usize = 64 * 1024 + 16;
    let store = TestStore::new();
    let reopen = || open(&store, Provenance::AppProvided);
    let db = reopen().await;
    let file = stored(&db, vec![5; 2 * 64 * 1024 + 5]).await;
    let owner = FileDatabase::new(db.clone());
    let range: Vec<u8> = (0..2 * CHUNK + 21).map(|i| (i % 251) as u8).collect();
    owner.cache_range(&file, 0, 3, FileName::new("range").unwrap(), range.clone()).await.unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 1);
    assert_eq!(owner.cached(&file, 1).await.unwrap().unwrap(), range[CHUNK..2 * CHUNK]);
    assert_eq!(owner.cached(&file, 2).await.unwrap().unwrap(), range[2 * CHUNK..]);
    assert_eq!(owner.cached(&file, -1).await.unwrap(), None);
    owner
        .cache_range(
            &file,
            1,
            1,
            FileName::new("overlap").unwrap(),
            range[CHUNK..2 * CHUNK].to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 1);
    let cache = store.database_path().parent().unwrap().join("cache");
    assert!(!cache.join("overlap").exists());
    // A crash after the range's name was recorded and its bytes written.
    db.inspect_writer(|sql, _| {
        super::cache::tests::writing(sql, "interrupted");
    });
    std::fs::write(cache.join("interrupted"), b"bytes").unwrap();
    db.close().await.unwrap();
    let db = reopen().await;
    assert!(!cache.join("interrupted").exists());
    assert!(cache.join("range").exists());
    assert_eq!(local_count(&db, "_coven_cache_writes"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    db.close().await.unwrap();
}

/// Bytes written back over a cached chunk land in its place in its entry,
/// and change no record; with the entry evicted, there is nothing to write
/// back (§17.8).
#[tokio::test]
async fn bytes_written_back_land_in_their_chunks_place() {
    const CHUNK: usize = 64 * 1024 + 16;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 2 * 64 * 1024 + 5]).await;
    let owner = FileDatabase::new(db.clone());
    let range = vec![1; 2 * CHUNK + 21];
    owner.cache_range(&file, 0, 3, FileName::new("range").unwrap(), range.clone()).await.unwrap();
    owner.cache_range(&file, -1, 1, FileName::new("header").unwrap(), vec![1; 11]).await.unwrap();
    owner.repair_cached(&file, 1, vec![2; CHUNK]).await.unwrap();
    owner.repair_cached(&file, -1, vec![3; 11]).await.unwrap();
    assert_eq!(owner.cached(&file, 0).await.unwrap().unwrap(), range[..CHUNK]);
    assert_eq!(owner.cached(&file, 1).await.unwrap().unwrap(), vec![2; CHUNK]);
    assert_eq!(owner.cached(&file, 2).await.unwrap().unwrap(), range[2 * CHUNK..]);
    assert_eq!(owner.cached(&file, -1).await.unwrap().unwrap(), vec![3; 11]);
    assert!(owner.repair_cached(&file, 2, vec![2; CHUNK]).await.is_err(), "not chunk 2's length");
    let id = file.id();
    db.write(move |sql| sql.evict_file(id)).await.unwrap();
    owner.repair_cached(&file, 1, vec![2; CHUNK]).await.unwrap();
    assert_eq!(owner.cached(&file, 1).await.unwrap(), None);
    db.close().await.unwrap();
}

/// A cache file cut short on disk takes back the size its row records: the
/// bytes it kept read as they were, and those it lost as zeros (§17.8).
#[tokio::test]
async fn a_cache_file_cut_short_takes_back_its_size() {
    const CHUNK: usize = 64 * 1024 + 16;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 2 * 64 * 1024]).await;
    let owner = FileDatabase::new(db.clone());
    let name = FileName::new("range").unwrap();
    owner.cache_range(&file, 0, 2, name.clone(), vec![1; 2 * CHUNK]).await.unwrap();
    let path = store.database_path().parent().unwrap().join("cache").join(name.as_str());
    std::fs::write(&path, vec![1; CHUNK + 3]).unwrap();
    assert_eq!(owner.cached(&file, 0).await.unwrap().unwrap(), vec![1; CHUNK]);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 2 * CHUNK as u64);
    let lost = owner.cached(&file, 1).await.unwrap().unwrap();
    assert_eq!(lost[..3], [1; 3]);
    assert!(lost[3..].iter().all(|byte| *byte == 0));
    db.close().await.unwrap();
}

/// The write deleting the last record over a stored file's bytes takes their
/// cached copies, a pinned whole file included, and their bytes go once the
/// writer is free (§17.8, Appendix C.3).
#[tokio::test]
async fn cached_bytes_go_with_the_last_record_naming_them() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 2 * 64 * 1024]).await;
    let owner = FileDatabase::new(db.clone());
    owner.cache_range(&file, -1, 1, FileName::new("header").unwrap(), vec![1; 11]).await.unwrap();
    let reservation =
        owner.reserve_cache_file(&file, FileName::new("whole").unwrap()).await.unwrap();
    let cache = store.database_path().parent().unwrap().join("cache");
    std::fs::write(cache.join("whole"), b"whole file").unwrap();
    let prepared = owner.prepared_pin(vec![reservation], Vec::new()).unwrap();
    db.write(move |sql| sql.pin(prepared)).await.unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 1);
    assert_eq!(local_count(&db, "coven_pins"), 1);
    assert!(cache.join("whole").exists());
    db.write(|sql| {
        sql.execute("DELETE FROM files WHERE id='7'", [])?;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 0);
    assert_eq!(local_count(&db, "coven_pins"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    assert!(!cache.join("whole").exists());
    assert!(!cache.join("header").exists());
    db.close().await.unwrap();
}

#[cfg(unix)]
fn cache_path(store: &TestStore, name: &FileName) -> std::path::PathBuf {
    store.database_path().parent().unwrap().join("cache").join(name.as_str())
}

#[cfg(unix)]
fn fifo(path: &std::path::Path) {
    assert!(std::process::Command::new("mkfifo").arg(path).status().unwrap().success());
}

/// Let a write blocked opening the FIFO at `path` go on. A read end's open
/// returns once a write end is opening, and that write's open returns once a
/// read end has opened, so the write is on its way once this end opens; this
/// end then closes without reading. The write refuses a FIFO before writing a
/// byte, so there is nothing to read, and a read could wait forever: on macOS
/// a reader whose open overlaps the writer's can miss the writer's close and
/// stay blocked in `read` with no writer left.
#[cfg(unix)]
async fn release_fifo_writer(path: std::path::PathBuf) {
    let mut opening = tokio::task::spawn_blocking({
        let path = path.clone();
        move || drop(std::fs::File::open(path).unwrap())
    });
    if let Ok(opened) = tokio::time::timeout(HANG_GUARD, &mut opening).await {
        return opened.unwrap();
    }
    // A write end of our own, opened and closed, ends the open, so the test
    // fails here instead of its runtime waiting on the blocked open as it
    // drops.
    drop(std::fs::OpenOptions::new().write(true).open(&path));
    drop(opening.await);
    panic!("no write opened the FIFO: {}", path.display());
}

/// The release ends, and lets the write go on, however its open and the
/// write's overlap. Each round races a write's open against the release's:
/// the overlap that leaves a reading end blocked falls inside the two opens,
/// where no gate reaches, so the rounds go looking for it. Each round has a
/// FIFO of its own, as each stalled write does: a process another test starts
/// can hold a copy of an end for a moment, and an end left over from an
/// earlier round on the same FIFO would let one open pass without the other.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_released_fifo_writer_goes_on_however_the_opens_overlap() {
    const ROUNDS: usize = 20_000;
    let dir = tempfile::tempdir().unwrap();
    // One mkfifo makes a batch, its names short enough for one command line.
    for batch in (0..ROUNDS).collect::<Vec<_>>().chunks(10_000) {
        let made = std::process::Command::new("mkfifo")
            .current_dir(dir.path())
            .args(batch.iter().map(usize::to_string))
            .status()
            .unwrap();
        assert!(made.success());
    }
    for round in 0..ROUNDS {
        let path = dir.path().join(round.to_string());
        let writing = tokio::task::spawn_blocking({
            let path = path.clone();
            move || drop(std::fs::OpenOptions::new().write(true).open(path).unwrap())
        });
        release_fifo_writer(path).await;
        writing.await.unwrap();
    }
}

/// §21.2, Appendix C.3: a cache range's bytes are written with no writer held. A
/// FIFO at its recorded name stands in for a stalled disk: the range write
/// blocks opening it while an app write commits. Released, it is no regular
/// file, so the range publishes nothing and its name and bytes go.
#[cfg(unix)]
#[tokio::test]
async fn a_stalled_cache_range_write_holds_back_no_app_write() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    let owner = FileDatabase::new(db.clone());
    let name = FileName::new("range").unwrap();
    let path = cache_path(&store, &name);
    fifo(&path);
    let reached = coven_foundation::files::when_reached(&path);
    let writing = tokio::spawn({
        let name = name.clone();
        async move { owner.cache_range(&file, 0, 1, name, vec![1; 19]).await }
    });
    // The work reached the FIFO, whose open holds it until released.
    tokio::time::timeout(HANG_GUARD, reached)
        .await
        .expect("the work reaches the stalled file")
        .unwrap();
    assert!(!writing.is_finished(), "the range write is stalled");
    let written = tokio::time::timeout(
        HANG_GUARD,
        db.write(|sql| {
            sql.execute("UPDATE files SET title='while caching'", [])?;
            Ok(())
        }),
    )
    .await;
    assert_eq!(local_count(&db, "_coven_cache_writes"), 1);
    // Release the write before judging, so a held writer fails the test
    // instead of hanging it.
    release_fifo_writer(path.clone()).await;
    written.expect("an app write waited for a stalled cache range write").unwrap();
    assert!(writing.await.unwrap().is_err());
    assert_eq!(local_count(&db, "_coven_cache"), 0);
    assert_eq!(local_count(&db, "_coven_cache_writes"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    assert!(!path.exists());
    db.close().await.unwrap();
}

/// Appendix C.3: a read-only handle, as from another process, writes a recorded
/// range while the writer commits and removes the files its writes release.
/// That removal leaves the range being written alone: only its own writer,
/// or an open that finds it abandoned, removes it.
#[cfg(unix)]
#[tokio::test]
async fn another_handles_removals_leave_a_range_being_written() {
    use crate::write::tests::file_write::{local_count, owned_paths};
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    // A second file's upload keeps its copy until it completes.
    stage(&db, vec![6; 3], false).await.unwrap();
    let read_only = store
        .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open_read_only()
        .await
        .unwrap();
    let reader = FileDatabase::new(read_only.clone());
    let name = FileName::new("range").unwrap();
    let path = cache_path(&store, &name);
    fifo(&path);
    let reached = coven_foundation::files::when_reached(&path);
    let writing = tokio::spawn({
        let name = name.clone();
        async move { reader.cache_range(&file, 0, 1, name, vec![1; 19]).await }
    });
    // The work reached the FIFO, whose open holds it until released.
    tokio::time::timeout(HANG_GUARD, reached)
        .await
        .expect("the work reaches the stalled file")
        .unwrap();
    assert!(!writing.is_finished(), "the range write is stalled");
    // Completing the upload releases the queue's copy once no reset can
    // switch the file back (§17.11), and the writer removes it with every
    // other recorded removal.
    let completed = tokio::time::timeout(HANG_GUARD, async {
        complete_uploads(&db).await;
        db.test_past_every_reset().await;
    })
    .await;
    let left = path.exists();
    release_fifo_writer(path.clone()).await;
    completed.expect("completion waited for a stalled cache range write");
    assert!(owned_paths(&store).is_empty());
    assert!(left, "the writer removed a range another handle was writing");
    assert!(writing.await.unwrap().is_err());
    assert_eq!(local_count(&db, "_coven_cache_writes"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    assert!(!path.exists());
    read_only.close().await.unwrap();
    db.close().await.unwrap();
}

/// Appendix C.3: opening the writer while a read-only handle writes a recorded
/// range waits for that write to finish. A range still recorded as being
/// written once no handle writes it was abandoned by a crash: it becomes a
/// removal, and its bytes go.
#[cfg(unix)]
#[tokio::test]
async fn opening_waits_for_a_range_being_written_and_removes_abandoned_ones() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let reopen = || open(&store, Provenance::AppProvided);
    let db = reopen().await;
    let file = stored(&db, vec![5; 3]).await;
    let abandoned = cache_path(&store, &FileName::new("abandoned").unwrap());
    db.inspect_writer(|sql, _| {
        super::cache::tests::writing(sql, "abandoned");
    });
    std::fs::write(&abandoned, b"partial").unwrap();
    let read_only = store
        .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open_read_only()
        .await
        .unwrap();
    let reader = FileDatabase::new(read_only.clone());
    let name = FileName::new("live").unwrap();
    let live = cache_path(&store, &name);
    fifo(&live);
    let reached = coven_foundation::files::when_reached(&live);
    let writing =
        tokio::spawn(async move { reader.cache_range(&file, 0, 1, name, vec![1; 19]).await });
    // The work reached the FIFO, whose open holds it until released.
    tokio::time::timeout(HANG_GUARD, reached)
        .await
        .expect("the work reaches the stalled file")
        .unwrap();
    assert!(!writing.is_finished(), "the range write is stalled");
    db.close().await.unwrap();
    let lock = coven_foundation::files::cache_writes_lock(store.database_path().parent().unwrap());
    let waiting = coven_foundation::files::when_reached(&lock);
    let mut opening = Box::pin(reopen());
    // Opening finds the range write holding the cache-write lock and waits
    // for it, which only the write ending lets go.
    tokio::select! {
        _ = &mut opening => panic!("opening took a range another handle was writing"),
        waited = tokio::time::timeout(HANG_GUARD, waiting) => {
            waited.expect("opening reaches the range write's lock").unwrap();
        }
    }
    release_fifo_writer(live.clone()).await;
    let db = opening.await;
    assert!(writing.await.unwrap().is_err());
    assert!(!abandoned.exists());
    assert!(!live.exists());
    assert_eq!(local_count(&db, "_coven_cache_writes"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    read_only.close().await.unwrap();
    db.close().await.unwrap();
}

/// §21.2: a cached chunk's bytes are read with no writer held. A FIFO in
/// place of a published range stands in for a stalled disk: the read blocks
/// opening it while an app write commits. Released, it is no regular file,
/// so the read fails.
#[cfg(unix)]
#[tokio::test]
async fn a_stalled_cache_read_holds_back_no_app_write() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    let owner = FileDatabase::new(db.clone());
    let name = FileName::new("range").unwrap();
    owner.cache_range(&file, 0, 1, name.clone(), vec![1; 19]).await.unwrap();
    let path = cache_path(&store, &name);
    std::fs::remove_file(&path).unwrap();
    fifo(&path);
    let reached = coven_foundation::files::when_reached(&path);
    let reading = tokio::spawn(async move { owner.cached(&file, 0).await });
    // The work reached the FIFO, whose open holds it until released.
    tokio::time::timeout(HANG_GUARD, reached)
        .await
        .expect("the work reaches the stalled file")
        .unwrap();
    assert!(!reading.is_finished(), "the cache read is stalled");
    let written = tokio::time::timeout(
        HANG_GUARD,
        db.write(|sql| {
            sql.execute("UPDATE files SET title='while reading'", [])?;
            Ok(())
        }),
    )
    .await;
    // Release the read before judging, so a held writer fails the test
    // instead of hanging it.
    let release = path.clone();
    tokio::task::spawn_blocking(move || {
        drop(std::fs::OpenOptions::new().write(true).open(release))
    })
    .await
    .unwrap();
    written.expect("an app write waited for a stalled cache read").unwrap();
    assert!(reading.await.unwrap().is_err());
    assert_eq!(local_count(&db, "_coven_cache"), 1);
    db.close().await.unwrap();
}

/// §21.2: an upload's source is opened with no writer held. A FIFO in place of the queue's copy stands in for a
/// stalled disk: opening blocks while an app write commits. Released, it is
/// no regular file, so opening fails.
#[cfg(unix)]
#[tokio::test]
async fn a_stalled_upload_source_holds_back_no_app_write() {
    use crate::write::tests::file_write::owned_paths;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    stage(&db, vec![5; 3], true).await.unwrap();
    let owner = FileDatabase::new(db.clone());
    let upload = owner.uploads().await.unwrap().remove(0);
    let [path] = owned_paths(&store).try_into().unwrap();
    std::fs::remove_file(&path).unwrap();
    fifo(&path);
    let reached = coven_foundation::files::when_reached(&path);
    let opening = tokio::spawn(async move {
        owner.open_upload_source(&upload, LeasePlace::for_test().await).await
    });
    // The work reached the FIFO, whose open holds it until released.
    tokio::time::timeout(HANG_GUARD, reached)
        .await
        .expect("the work reaches the stalled file")
        .unwrap();
    assert!(!opening.is_finished(), "opening the source is stalled");
    let written = tokio::time::timeout(
        HANG_GUARD,
        db.write(|sql| {
            sql.execute("UPDATE files SET title='while uploading'", [])?;
            Ok(())
        }),
    )
    .await;
    // Release the open before judging, so a held writer fails the test
    // instead of hanging it.
    let release = path.clone();
    tokio::task::spawn_blocking(move || {
        drop(std::fs::OpenOptions::new().write(true).open(release))
    })
    .await
    .unwrap();
    written.expect("an app write waited for a stalled upload source").unwrap();
    assert!(opening.await.unwrap().is_err());
    db.close().await.unwrap();
}

/// E8: every namespace gets its budget where it is declared. A later set
/// budget survives reopening; an undeclared namespace has none.
#[tokio::test]
async fn a_namespace_has_the_budget_its_declaration_gives_until_set() {
    let store = TestStore::new();
    let open_with = |budget| {
        store
            .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
            .namespaces(vec![Namespace::new("files", Provenance::AppProvided, budget)])
            .open()
    };
    let db = open_with(100).await.unwrap();
    let owner = FileDatabase::new(db.clone());
    assert_eq!(owner.budget("files").await.unwrap(), 100);
    assert!(matches!(
        owner.budget("other").await,
        Err(DbError::UndeclaredNamespace { namespace }) if namespace == "other"
    ));
    assert!(matches!(
        db.write(|sql| sql.set_cache_budget("other", 1)).await,
        Err(DbError::UndeclaredNamespace { .. })
    ));
    db.write(|sql| sql.set_cache_budget("files", 50)).await.unwrap();
    db.close().await.unwrap();
    let db = open_with(100).await.unwrap();
    assert_eq!(FileDatabase::new(db.clone()).budget("files").await.unwrap(), 50);
    // The cache holds its budget: the older entry goes once the total exceeds it.
    let removed = db.inspect_writer(|sql, _| {
        for (path, read) in [("old", 1), ("new", 2)] {
            super::cache::tests::cached(sql, path, path, 30, read).unwrap();
        }
        coven_database_domains::files::cache_records::trim(sql, "files").unwrap()
    });
    assert_eq!(removed, ["old"]);
    db.close().await.unwrap();
}

/// Setting a budget is a step of the app's write (§17.8): the budget and
/// the eviction it makes commit with the app's row, and a write that fails
/// keeps neither.
#[tokio::test]
async fn a_budget_and_its_eviction_go_with_their_write() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    db.inspect_writer(|sql, _| {
        for (path, read) in [("old", 1), ("new", 2)] {
            super::cache::tests::cached(sql, path, path, 30, read).unwrap();
        }
    });
    let failed = db
        .write(|sql| {
            sql.set_cache_budget("files", 0)?;
            Err::<(), _>(DbError::Invariant { what: "the app gives up" })
        })
        .await;
    assert!(matches!(failed, Err(DbError::Invariant { .. })));
    assert_eq!(local_count(&db, "_coven_cache"), 2);
    db.write(|sql| {
        sql.execute("INSERT INTO files(id) VALUES('settings')", [])?;
        sql.set_cache_budget("files", 30)?;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(FileDatabase::new(db.clone()).budget("files").await.unwrap(), 30);
    let left = db.inspect_writer(|sql, _| {
        sql.query("SELECT path FROM _coven_cache", [], |r| r.get::<_, String>(0)).unwrap()
    });
    assert_eq!(left, ["new"]);
    db.close().await.unwrap();
}

/// Unpinning removes a file's copies from the device in the unpin's own
/// write, whatever room the budget has: the pinned whole copy goes, the
/// other files' entries stay, and the bytes go once it commits. A write that
/// fails keeps the pin and every entry (§17.8).
#[tokio::test]
async fn unpinning_removes_the_files_copies_in_its_write() {
    use crate::write::tests::file_write::local_count;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stored(&db, vec![5; 3]).await;
    let owner = FileDatabase::new(db.clone());
    let reservation =
        owner.reserve_cache_file(&file, FileName::new("whole").unwrap()).await.unwrap();
    let cache = store.database_path().parent().unwrap().join("cache");
    std::fs::write(cache.join("whole"), b"whole file").unwrap();
    let prepared = owner.prepared_pin(vec![reservation], Vec::new()).unwrap();
    db.write(move |sql| sql.pin(prepared)).await.unwrap();
    // Another file's cached range, which an unpin of this one leaves alone.
    let other = super::cache::tests::stored_second(&db, vec![6; 2 * 64 * 1024]).await;
    owner.cache_range(&other, 0, 1, FileName::new("range").unwrap(), vec![2; 30]).await.unwrap();
    db.write(|sql| sql.set_cache_budget("files", 1 << 30)).await.unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 2);
    assert_eq!(local_count(&db, "coven_pins"), 1);
    let id = file.id();
    let failed = db
        .write(move |sql| {
            sql.unpin(&[id])?;
            Err::<(), _>(DbError::Invariant { what: "the app gives up" })
        })
        .await;
    assert!(matches!(failed, Err(DbError::Invariant { .. })));
    assert_eq!(local_count(&db, "_coven_cache"), 2);
    assert_eq!(local_count(&db, "coven_pins"), 1);
    assert!(cache.join("whole").exists());
    db.write(move |sql| sql.unpin(&[id])).await.unwrap();
    assert_eq!(local_count(&db, "_coven_cache"), 1);
    assert_eq!(local_count(&db, "coven_pins"), 0);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    assert!(!cache.join("whole").exists());
    assert!(cache.join("range").exists());
    db.close().await.unwrap();
}

/// Evicting a file that still waits to upload leaves coven's copy of its
/// bytes and the upload queue's entry as they were, and records nothing to
/// remove (§17.8).
#[tokio::test]
async fn evicting_a_file_waiting_to_upload_leaves_its_copy_and_upload() {
    use crate::write::tests::file_write::{local_count, owned_paths};
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, vec![5; 3], true).await.unwrap();
    let owned = owned_paths(&store);
    assert_eq!(owned.len(), 1);
    assert_eq!(local_count(&db, "_coven_file_uploads"), 1);
    db.write(move |sql| sql.evict_file(file)).await.unwrap();
    assert_eq!(owned_paths(&store), owned);
    assert_eq!(local_count(&db, "_coven_file_uploads"), 1);
    assert_eq!(local_count(&db, "_coven_file_removals"), 0);
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_namespace_is_declared_once() {
    let store = TestStore::new();
    let opened = store
        .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
        .namespaces(vec![
            Namespace::new("files", Provenance::AppProvided, 1),
            Namespace::new("files", Provenance::UserProvided, 2),
        ])
        .open()
        .await;
    assert!(matches!(
        opened,
        Err(coven_database_base::OpenError::Database(DbError::Schema(SchemaError::DuplicateNamespace { namespace })))
            if namespace == "files"
    ));
}

/// Pin `file` from a whole cache copy reserved under `name`, in a write, as
/// a prepared pin's write does.
pub(crate) async fn pin_whole(
    db: &crate::StoreDatabase,
    file: &coven_database_domains::FileRef,
    name: &str,
) -> Result<(), DbError> {
    let owner = FileDatabase::new(db.clone());
    let reservation = owner.reserve_cache_file(file, FileName::new(name).unwrap()).await?;
    let prepared = owner.prepared_pin(vec![reservation], Vec::new())?;
    db.write(move |sql| sql.pin(prepared)).await
}

#[path = "file_database_tests/file_moves.rs"]
pub(crate) mod file_moves;

#[path = "file_database_tests/file_protection.rs"]
pub(crate) mod file_protection;

#[path = "file_database_tests/file_ref.rs"]
pub(crate) mod file_ref;

#[path = "file_database_tests/file_removals.rs"]
pub(crate) mod file_removals;

#[path = "file_database_tests/internal_schema_files.rs"]
pub(crate) mod internal_schema_files;

#[path = "file_database_tests/internal_schema_pending.rs"]
pub(crate) mod internal_schema_pending;

#[path = "file_database_tests/internal_schema_pins.rs"]
pub(crate) mod internal_schema_pins;

#[path = "file_database_tests/internal_schema_upload_queue.rs"]
pub(crate) mod internal_schema_upload_queue;

#[path = "file_database_tests/transfers_in_flight.rs"]
pub(crate) mod transfers_in_flight;
