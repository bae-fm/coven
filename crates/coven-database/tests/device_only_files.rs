//! Files staged on this device only (§17.3): their records say so, nothing
//! is uploaded, and this device keeps their bytes by file, the user's
//! original or coven's copy, while their records exist.

use coven_database::test_support::count;
use coven_database::test_support::files::{has_record, open, owned_paths};
use coven_database::test_support::{records, TestStore};
use coven_database_base::{DbError, Place, Provenance};
use coven_database_domains::{FilePlace, LocalFileError};
use coven_foundation::files::{FileLease, LeasePlace};
use coven_foundation::id_source::{FileId, SequentialIds};
use std::time::Duration;

/// Stage `source` in the `files` namespace for row `7`.
async fn stage_row(
    db: &coven_database::StoreDatabase,
    stage: impl FnOnce(&mut coven_database_base::WriteBatch<'_>) -> FileId + Send + 'static,
) -> FileId {
    db.staged_write::<_, _, _, _, DbError>(
        move |batch| Ok(stage(batch)),
        |sql, file| {
            sql.execute("INSERT INTO files(id,file) VALUES('7',?1)", [file])?;
            Ok(file)
        },
    )
    .await
    .unwrap()
}

/// Stage a user's original as row 7's file, in one write.
async fn original_row(
    db: &coven_database::StoreDatabase,
    original: coven_database_base::PreparedUserFile,
    place: coven_database_base::Place,
) -> FileId {
    db.staged_write::<_, _, _, _, coven_database_base::DbError>(
        move |batch| Ok(batch.put_user_file("files", original, place)),
        move |sql, file| {
            sql.execute("INSERT INTO files(id,file) VALUES('7',?1)", [file])?;
            Ok(file)
        },
    )
    .await
    .unwrap()
}

async fn read_local(
    db: &coven_database::StoreDatabase,
    file: FileId,
) -> Result<Vec<u8>, LocalFileError> {
    let reference = db.file_ref(file).await.unwrap();
    let coven_database_domains::Located::Here(stream) =
        db.open_local_file(&reference, LeasePlace::for_test().await).await?
    else {
        panic!("its bytes are here");
    };
    stream.read_at(0, reference.size()).await
}

/// A budget of one place, its watch, and the place a test takes for one open.
async fn one_place(
) -> (coven_foundation::files::FileBudgetWatch, coven_foundation::files::FileLease) {
    let budget = coven_foundation::files::FileBudget::new(std::num::NonZeroUsize::MIN);
    (budget.watch(), budget.lease(1).await.unwrap())
}

/// A stream of the user's original holds one place of the app's budget from
/// its opening until it drops, and no file stays open after.
#[tokio::test]
async fn a_stream_of_an_original_holds_its_place_until_its_last_read_ends() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let originals = tempfile::tempdir().unwrap();
    let original = originals.path().join("track.flac");
    std::fs::write(&original, b"local track").unwrap();
    let prepared =
        coven_database_base::prepare_user_file(&original, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let file = original_row(&db, prepared, Place::DeviceOnly).await;
    let reference = db.file_ref(file).await.unwrap();
    let (watch, lease) = one_place().await;
    let coven_database_domains::Located::Here(stream) =
        db.open_local_file(&reference, lease.place().await).await.unwrap()
    else {
        panic!("its original is here");
    };
    assert_eq!(watch.holding(), 1);
    assert_eq!(stream.read_at(0, reference.size()).await.unwrap(), b"local track");
    assert_eq!(watch.holding(), 1);
    drop(stream);
    assert_eq!((watch.holding(), watch.most_holding()), (0, 1));
    coven_foundation::files::assert_no_open_files_under(originals.path());
    db.close().await.unwrap();
}

/// A stream of coven's own copy of a file holds one place too, though the
/// copy is a file of coven's directory, and a pin's reading of the copy holds
/// none.
#[tokio::test]
async fn a_stream_of_the_store_copy_holds_a_place() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file =
        stage_row(&db, |batch| batch.put_file("files", b"local bytes".to_vec(), Place::DeviceOnly))
            .await;
    let reference = db.file_ref(file).await.unwrap();
    let (watch, lease) = one_place().await;
    let coven_database_domains::Located::Here(stream) =
        db.open_local_file(&reference, lease.place().await).await.unwrap()
    else {
        panic!("its bytes are here");
    };
    assert_eq!(watch.holding(), 1);
    assert_eq!(stream.read_at(0, reference.size()).await.unwrap(), b"local bytes");
    drop(stream);
    assert_eq!((watch.holding(), watch.most_holding()), (0, 1));
    db.close().await.unwrap();
}

/// An app file staged on this device only keeps coven's copy and queues no
/// upload. Another device reads the row with the file on this device only;
/// the last reference going deletes the copy.
#[tokio::test]
async fn an_app_file_staged_on_this_device_only_keeps_coven_copy_and_uploads_nothing() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let file =
        stage_row(&a, |batch| batch.put_file("files", b"local bytes".to_vec(), Place::DeviceOnly))
            .await;
    assert_eq!(count(&a, "_coven_file_uploads"), 0);
    assert_eq!(count(&a, "_coven_device_files"), 1);
    assert_eq!(owned_paths(&a_store).len(), 1);
    let device = a_store.device();
    assert_eq!(a.file_ref(file).await.unwrap().place(), FilePlace::DeviceOnly { device });
    assert_eq!(read_local(&a, file).await.unwrap(), b"local bytes");
    for record in records(&a) {
        b.receive(record.into()).await.unwrap();
    }
    assert_eq!(b.file_ref(file).await.unwrap().place(), FilePlace::DeviceOnly { device });
    // Only this device's own files are read from bytes here: the other
    // device's open finds the record naming this one.
    assert!(matches!(
        b.open_local_file(&b.file_ref(file).await.unwrap(), LeasePlace::for_test().await)
            .await
            .unwrap(),
        coven_database_domains::Located::Elsewhere(record)
            if record.place() == FilePlace::DeviceOnly { device }
    ));
    a.write(|sql| {
        sql.execute("DELETE FROM files", [])?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(!has_record(&a, file));
    // A reset may still bring the record back, and needs the copy (§17.11).
    assert_eq!(count(&a, "_coven_device_files"), 1);
    a.test_past_every_reset().await;
    assert_eq!(count(&a, "_coven_device_files"), 0);
    assert!(owned_paths(&a_store).is_empty());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A user's original staged on this device only: its path, size and
/// modification time are what `coven_user_files` lists, its reads return
/// what's on disk while those facts hold, and its last reference going
/// forgets it, with its hashes, without touching it.
#[tokio::test]
async fn an_original_staged_on_this_device_only_is_read_from_disk() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let original = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(original.path(), b"recorded original").unwrap();
    let prepared = coven_database_base::prepare_user_file(
        original.path(),
        &FileLease::for_test().await,
        |_| {},
    )
    .await
    .unwrap();
    let file = original_row(&db, prepared, coven_database_base::Place::DeviceOnly).await;
    assert_eq!(count(&db, "_coven_file_uploads"), 0);
    let (modified_seconds, modified_nanos) = coven_database_base::unix_seconds_and_nanos(
        std::fs::metadata(original.path()).unwrap().modified().unwrap(),
    );
    let listed = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT file,path,size,modified_seconds,modified_nanos FROM coven_user_files",
                [],
                |r| {
                    Ok((
                        r.get::<_, FileId>(0)?,
                        r.get::<_, Vec<u8>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, u32>(4)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        listed,
        [(
            file,
            coven_foundation::files::path_bytes(original.path()),
            17,
            modified_seconds,
            modified_nanos
        )]
    );
    assert_eq!(read_local(&db, file).await.unwrap(), b"recorded original");
    std::fs::write(original.path(), b"edited original!!").unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    std::fs::File::options()
        .write(true)
        .open(original.path())
        .unwrap()
        .set_modified(later)
        .unwrap();
    assert!(matches!(read_local(&db, file).await, Err(LocalFileError::UserFileChanged { .. })));
    db.write(|sql| {
        sql.execute("DELETE FROM files", [])?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(!has_record(&db, file));
    db.test_past_every_reset().await;
    assert_eq!(count(&db, "_coven_user_files"), 0);
    assert_eq!(count(&db, "_coven_user_chunks"), 0);
    assert_eq!(std::fs::read(original.path()).unwrap(), b"edited original!!");
    db.close().await.unwrap();
}

/// Staging an original on this device only reads it whole once, as staging
/// for the cloud does, reporting the bytes read as it goes, rising to the
/// size the prepared file records (E3). Its content hash
/// and the hash of each 64 KiB chunk come from that read and stay on this
/// device with the original, for a later move to check against. The file's
/// record still has no hash: it names no stored bytes (§17.3).
#[tokio::test]
async fn staging_an_original_on_this_device_only_records_its_hashes() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let chunk = coven_format::chunks::CHUNK_SIZE;
    let bytes: Vec<u8> = (0..chunk * 2 + 5).map(|i| (i % 251) as u8).collect();
    let original = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(original.path(), &bytes).unwrap();
    let read = std::sync::Mutex::new(Vec::new());
    let prepared = coven_database_base::prepare_user_file(
        original.path(),
        &FileLease::for_test().await,
        |bytes| read.lock().unwrap().push(bytes),
    )
    .await
    .unwrap();
    let read = read.into_inner().unwrap();
    assert!(read.len() > 1, "{read:?}");
    assert!(read.windows(2).all(|pair| pair[0] < pair[1]), "{read:?}");
    assert_eq!(read.last(), Some(&(bytes.len() as u64)));
    assert_eq!(prepared.size(), bytes.len() as u64);
    let file = original_row(&db, prepared, coven_database_base::Place::DeviceOnly).await;
    let hash = |bytes: &[u8]| {
        let mut hasher = coven_crypto::ContentHasher::new();
        hasher.update(bytes);
        hasher.finish().as_bytes().to_vec()
    };
    let (content, chunks, record) = db.inspect_writer(|sql, _| {
        let content = sql
            .query_row("SELECT hash FROM _coven_user_files WHERE file=?1", [file], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .unwrap();
        let chunks = sql
            .query(
                "SELECT hash FROM _coven_user_chunks WHERE file=?1 ORDER BY chunk",
                [file],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .unwrap();
        let record = sql
            .query_row("SELECT hash FROM main.coven_files WHERE id=?1", [file], |r| {
                r.get::<_, Option<Vec<u8>>>(0)
            })
            .unwrap();
        (content, chunks, record)
    });
    assert_eq!(content, hash(&bytes));
    assert_eq!(chunks, bytes.chunks(chunk).map(hash).collect::<Vec<_>>());
    assert_eq!(record, None);
    assert_eq!(count(&db, "_coven_file_uploads"), 0);
    db.close().await.unwrap();
}

/// An app compares an original with what its own scan recorded before
/// staging it: reading it gives the size and modification time coven then
/// records for it, to the nanosecond, for this device only and for the
/// cloud alike.
#[tokio::test]
async fn reading_an_original_gives_the_facts_coven_records() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let folder = tempfile::tempdir().unwrap();
    // Within one millisecond, at a precision every platform keeps: Windows
    // keeps 100 ns.
    let scanned = std::time::UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_700);
    let original = |name: &str, bytes: &[u8]| {
        let path = folder.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(scanned).unwrap();
        path
    };
    let local_path = original("local.flac", b"local original!!!");
    let local =
        coven_database_base::prepare_user_file(&local_path, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    assert_eq!((local.size(), local.modified_at()), (17, scanned));
    let prepared_path = original("prepared.flac", b"prepared original!");
    let prepared = coven_database_base::prepare_user_file(
        &prepared_path,
        &FileLease::for_test().await,
        |_| {},
    )
    .await
    .unwrap();
    assert_eq!((prepared.size(), prepared.modified_at()), (18, scanned));
    let device_only = original_row(&db, local, coven_database_base::Place::DeviceOnly).await;
    let cloud = db
        .staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(batch.put_user_file("files", prepared, coven_database_base::Place::Cloud))
            },
            move |sql, file| {
                sql.execute("INSERT INTO files(id,file) VALUES('8',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    for (file, path, size) in [(device_only, local_path, 17), (cloud, prepared_path, 18)] {
        assert_eq!(
            db.user_file(file).await.unwrap(),
            Some(coven_database_base::UserFile { path, size, modified_at: scanned })
        );
    }
    db.close().await.unwrap();
}

/// `coven_user_files` gives each original's modification time exactly, as
/// whole seconds since the Unix epoch, rounded down, and the nanoseconds past
/// that second. Two originals of one size changed within one millisecond
/// show different times, and a time before the epoch counts its nanoseconds
/// forward from the second before it.
#[tokio::test]
async fn coven_user_files_gives_each_modification_time_exactly() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let folder = tempfile::tempdir().unwrap();
    // 100 ns apart, a precision every platform keeps: Windows keeps 100 ns.
    let times = [
        ("a", std::time::UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_700)),
        ("b", std::time::UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_800)),
        ("c", std::time::UNIX_EPOCH - Duration::new(1, 123_456_700)),
    ];
    for (row, time) in times {
        let path = folder.path().join(row);
        std::fs::write(&path, b"one size").unwrap();
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(time).unwrap();
        let prepared =
            coven_database_base::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
                .await
                .unwrap();
        db.staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(batch.put_user_file("files", prepared, coven_database_base::Place::DeviceOnly))
            },
            move |sql, file| {
                sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (row, file))?;
                Ok(())
            },
        )
        .await
        .unwrap();
    }
    let listed = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT f.id,u.size,u.modified_seconds,u.modified_nanos
                 FROM files AS f JOIN coven_user_files AS u ON u.file=f.file ORDER BY f.id",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        listed,
        [
            ("a".into(), 8, 1_700_000_000, 123_456_700),
            ("b".into(), 8, 1_700_000_000, 123_456_800),
            ("c".into(), 8, -2, 876_543_300),
        ]
    );
    db.close().await.unwrap();
}

/// An original whose name isn't valid Unicode is staged like any other:
/// coven records its path's own bytes, which `coven_user_files` lists and
/// `coven_path_text` shows with each byte that isn't UTF-8 escaped, and its
/// reads return what's on disk.
#[cfg(any(target_os = "linux", windows))]
async fn an_original_named(name: &std::ffi::OsStr, shown: &str) {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join(name);
    std::fs::write(&path, b"original bytes").unwrap();
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let prepared =
        coven_database_base::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let file = original_row(&db, prepared, coven_database_base::Place::DeviceOnly).await;
    let (bytes, text) = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row(
                "SELECT path,coven_path_text(path) FROM coven_user_files",
                [],
                |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(bytes, coven_foundation::files::path_bytes(&path));
    assert_eq!(text, coven_foundation::files::path_text(&path));
    assert!(text.ends_with(shown), "{text}");
    assert_eq!(db.user_file(file).await.unwrap().unwrap().path, path);
    assert_eq!(read_local(&db, file).await.unwrap(), b"original bytes");
    db.close().await.unwrap();
}

/// Linux names a file with any bytes; macOS's volumes refuse a name that
/// isn't UTF-8.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_original_whose_name_isnt_utf8_is_staged_listed_and_read() {
    use std::os::unix::ffi::OsStrExt;
    an_original_named(std::ffi::OsStr::from_bytes(b"Caf\xE9.flac"), r"Caf\xE9.flac").await;
}

/// Windows names a file with any UTF-16, an unpaired surrogate included,
/// which coven records in WTF-8.
#[cfg(windows)]
#[tokio::test]
async fn an_original_whose_name_has_an_unpaired_surrogate_is_staged_listed_and_read() {
    use std::os::windows::ffi::OsStringExt;
    let name = std::ffi::OsString::from_wide(&[0x43, 0x61, 0x66, 0xD800, 0x2E, 0x66]);
    an_original_named(&name, r"Caf\xED\xA0\x80.f").await;
}

const CIRCLE: &str = "00000000-0000-4000-8000-000000000002";

/// A store whose `photos` rows each reference one file and name their
/// audience, with this device in `CIRCLE`.
async fn photos(store: &TestStore) -> coven_database::StoreDatabase {
    use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
    use coven_database_transactions::Migration;
    let declaration = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    let schema = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL); CREATE INDEX photos_file ON photos(file)";
    let db = store
        .builder(vec![declaration], vec![Migration::addition(1, "photos", schema)])
        .namespaces(coven_database::test_support::files::namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(
        &db,
        coven_foundation::id_source::CircleId(uuid::Uuid::parse_str(CIRCLE).unwrap()),
    );
    db
}

async fn photo_file(db: &coven_database::StoreDatabase) -> FileId {
    db.read(|sql| Ok::<_, DbError>(sql.query_row("SELECT file FROM photos", [], |r| r.get(0))?))
        .await
        .unwrap()
}

async fn move_to_circle(db: &coven_database::StoreDatabase) {
    db.write(move |sql| {
        sql.execute("UPDATE photos SET audience=?1", [CIRCLE])?;
        Ok(())
    })
    .await
    .unwrap();
}

/// A row moved to another audience gets a new file there over the same
/// bytes (§17.2). For a file on this device only, with no upload, the new
/// file is on this device only too and shares coven's copy, which stays
/// while either file names it.
#[tokio::test]
async fn a_moved_rows_device_only_file_shares_coven_copy() {
    let store = TestStore::new();
    let db = photos(&store).await;
    let before = db
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::DeviceOnly)),
            |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,'store')",
                    [file],
                )?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    move_to_circle(&db).await;
    let after = photo_file(&db).await;
    assert_ne!(after, before);
    assert!(!has_record(&db, before));
    assert_eq!(
        db.file_ref(after).await.unwrap().place(),
        FilePlace::DeviceOnly { device: store.device() }
    );
    assert_eq!(count(&db, "_coven_file_uploads"), 0);
    assert_eq!(owned_paths(&store).len(), 1);
    assert_eq!(read_local(&db, after).await.unwrap(), b"photo");
    db.close().await.unwrap();
}

/// Only the device holding a file's bytes can make a new file over them.
/// Ben's laptop moving a row whose file is on Ana's laptop only would make
/// a file no device has bytes for, so the move fails with `NotThisDevice`
/// and changes nothing.
#[tokio::test]
async fn a_move_of_a_file_on_another_device_only_fails() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = photos(&a_store).await;
    let b = photos(&b_store).await;
    let file = a
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::DeviceOnly)),
            |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,'store')",
                    [file],
                )?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    for record in records(&a) {
        coven_database::test_support::publish_through(&a, record.header.position.number)
            .await
            .unwrap();
        b.receive(record.into()).await.unwrap();
    }
    let error = b
        .write(move |sql| {
            sql.execute("UPDATE photos SET audience=?1", [CIRCLE])?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, DbError::NotThisDevice { file: refused } if refused == file),
        "{error:?}"
    );
    assert_eq!(photo_file(&b).await, file);
    let audience: String = b
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT audience FROM photos", [], |r| r.get(0))?)
        })
        .await
        .unwrap();
    assert_eq!(audience, "store");
    assert_eq!(records(&b).len(), 0);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A row moved out of a circle gets a new file in the store the same way as
/// one moved into it. Ana's laptop
/// moves a Gifts row whose file is on her laptop only to the store: the new
/// file is in the store, on her laptop only, sharing coven's copy, and
/// Gifts' file goes with its last reference.
#[tokio::test]
async fn a_row_moved_out_of_a_circle_shares_coven_copy() {
    let store = TestStore::new();
    let db = photos(&store).await;
    let before = db
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::DeviceOnly)),
            |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,?2)",
                    sqlive::rusqlite::params![file, CIRCLE],
                )?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    db.write(|sql| {
        sql.execute("UPDATE photos SET audience='store'", [])?;
        Ok(())
    })
    .await
    .unwrap();
    let after = photo_file(&db).await;
    assert_ne!(after, before);
    assert!(!has_record(&db, before));
    assert_eq!(
        db.file_ref(after).await.unwrap().place(),
        FilePlace::DeviceOnly { device: store.device() }
    );
    assert_eq!(count(&db, "_coven_file_uploads"), 0);
    assert_eq!(owned_paths(&store).len(), 1);
    assert_eq!(read_local(&db, after).await.unwrap(), b"photo");
    db.close().await.unwrap();
}

/// When the device a file is on is removed, coven does nothing: the rows
/// keep their references and the file stays on that device only (§17.3).
#[tokio::test]
async fn a_removed_devices_files_stay_on_it() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let file =
        stage_row(&a, |batch| batch.put_file("files", b"on a".to_vec(), Place::DeviceOnly)).await;
    for record in records(&a) {
        coven_database::test_support::publish_through(&a, record.header.position.number)
            .await
            .unwrap();
        b.receive(record.into()).await.unwrap();
    }
    let device = a_store.device();
    coven_database::test_support::remove_device(&b, device).await;
    assert!(has_record(&b, file));
    assert_eq!(b.file_ref(file).await.unwrap().place(), FilePlace::DeviceOnly { device });
    let referenced: Option<FileId> = b
        .read(|sql| {
            Ok::<_, DbError>(
                sql.query_row("SELECT file FROM files WHERE id='7'", [], |r| r.get(0))?,
            )
        })
        .await
        .unwrap();
    assert_eq!(referenced, Some(file));
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Files one write stages for the cloud queue in statements across them, and
/// each still gets its own upload, chunk hashes, copy and place in the write's
/// one move: every row of the queue answers the bytes of the file it names.
#[tokio::test]
async fn files_queued_together_each_keep_their_own_upload() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    // Sizes around the chunk boundary, so files differ in their chunk counts.
    let sizes = [1usize, 65_536, 65_537, 3, 140_000, 65_535];
    let bytes: Vec<Vec<u8>> =
        sizes.iter().enumerate().map(|(i, size)| vec![i as u8 + 1; *size]).collect();
    let staged = {
        let bytes = bytes.clone();
        db.stage_files::<_, _, DbError>(move |batch| {
            Ok(bytes
                .into_iter()
                .map(|bytes| batch.put_file("files", bytes, Place::Cloud).to_string())
                .collect::<Vec<_>>())
        })
        .await
        .unwrap()
    };
    db.write(move |sql| {
        let files = sql.put_staged(staged)?;
        for (i, file) in files.iter().enumerate() {
            sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (i.to_string(), file))?;
        }
        Ok(())
    })
    .await
    .unwrap();
    let hash = |bytes: &[u8]| {
        let mut hasher = coven_crypto::ContentHasher::new();
        hasher.update(bytes);
        hasher.finish().as_bytes().to_vec()
    };
    let mut moves = std::collections::BTreeSet::<i64>::new();
    for (i, bytes) in bytes.iter().enumerate() {
        let (upload_hash, size, chunks, copy_hash, copy_chunks, upload_move, listed_move): (
            Vec<u8>,
            i64,
            i64,
            Vec<u8>,
            i64,
            i64,
            i64,
        ) = db.inspect_writer(|sql, _| {
            sql.query_row(
                "SELECT u.hash,u.size,
                    (SELECT count(*) FROM _coven_file_chunks c WHERE c.device=u.device AND c.object=u.object),
                    d.hash,
                    (SELECT count(*) FROM _coven_copy_chunks k WHERE k.path=d.path),
                    u.move,m.move
                 FROM files f
                 JOIN _coven_upload_files l ON l.file=f.file
                 JOIN _coven_file_uploads u ON u.id=l.upload
                 JOIN _coven_device_files d ON d.file=f.file
                 JOIN _coven_move_files m ON m.file=f.file
                 WHERE f.id=?1",
                [i.to_string()],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .unwrap()
        });
        let expected_chunks = bytes.len().div_ceil(65_536) as i64;
        assert_eq!(upload_hash, hash(bytes), "file {i}");
        assert_eq!(copy_hash, hash(bytes), "file {i}");
        assert_eq!(size, bytes.len() as i64, "file {i}");
        assert_eq!((chunks, copy_chunks), (expected_chunks, expected_chunks), "file {i}");
        assert_eq!(upload_move, listed_move, "file {i}");
        moves.insert(upload_move);
    }
    assert_eq!(moves.len(), 1, "the write's trailing files are one move");
    assert_eq!(count(&db, "_coven_file_uploads"), sizes.len() as i64);
    db.close().await.unwrap();
}
