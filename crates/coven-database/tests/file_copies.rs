//! New files over existing files' bytes in another audience (§17.2): a
//! circle's row naming a store file's bytes through a new file of its own,
//! with nothing uploaded again; each record changing on its own; the stored
//! bytes kept while either names them; a file on this device only giving a
//! new file over the same original; a new file over a file its own write
//! stages sharing that file's upload; a circle's file giving a new file in
//! the store; and the refusal of a file on another device only.

use coven_database::test_support::count;
use coven_database::test_support::files::{complete_uploads, has_record, owned_paths};
use coven_database::test_support::{records, MadeStores, TestStore};
use coven_database::{FileCandidate, StoreDatabase};
use coven_database_base::{DbError, FileColumn, Place, Provenance, RowIdentity, SyncedTable};
use coven_database_domains::FilePlace;
use coven_database_transactions::Migration;
use coven_foundation::files::{FileLease, LeasePlace};
use coven_foundation::id_source::{CircleId, FileId, ObjectId, SequentialIds};
use coven_merge::Audience;
use std::collections::{BTreeMap, BTreeSet};

const CIRCLE: &str = "00000000-0000-4000-8000-000000000002";

const SCHEMA: &str =
    "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL);
    CREATE INDEX photos_file ON photos(file);
    CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL);
    CREATE INDEX covers_file ON covers(file);";

/// A store whose `photos` rows reference a file each, trailing, and whose
/// `covers` rows a bound one, every row naming its audience, with this
/// device in `CIRCLE` and one namespace, `files`, of this kind.
async fn open(store: &TestStore, kind: Provenance) -> coven_database::StoreDatabase {
    let db = store
        .builder(
            vec![
                SyncedTable::new("photos", RowIdentity::IndependentUuid)
                    .audience_column("audience")
                    .file_column(FileColumn::new("file")),
                SyncedTable::new("covers", RowIdentity::IndependentUuid)
                    .audience_column("audience")
                    .file_column(FileColumn::new("file").bound()),
            ],
            vec![Migration::addition(1, "photos", SCHEMA)],
        )
        .namespaces(coven_database::test_support::files::namespaces(kind))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, CircleId(uuid::Uuid::parse_str(CIRCLE).unwrap()));
    db
}

/// Row `n` of `table`, in `audience`, naming `file`.
fn insert(
    sql: &coven_database::SqlContext<'_, '_>,
    table: &str,
    n: u8,
    audience: &str,
    file: FileId,
) -> Result<(), DbError> {
    sql.execute(
        &format!("INSERT INTO {table}(id,file,audience) VALUES(?1,?2,?3)"),
        (format!("00000000-0000-4000-8000-0000000000{n:02}"), file, audience),
    )?;
    Ok(())
}

/// Write a `photos` row `n` in `audience` naming a new file over `from`'s
/// bytes, returning the new file.
async fn share_into(
    db: &coven_database::StoreDatabase,
    n: u8,
    audience: &'static str,
    from: FileId,
) -> FileId {
    db.write_as::<_, _, DbError>(move |sql| {
        let file = sql.existing_file(from);
        insert(&sql, "photos", n, audience, file)?;
        Ok(file)
    })
    .await
    .unwrap()
}

/// Stage `bytes` for the cloud in a store `photos` row `1` and store them.
async fn stored(db: &coven_database::StoreDatabase, bytes: &[u8]) -> FileId {
    let bytes = bytes.to_vec();
    let file = db
        .staged_write::<_, _, _, _, DbError>(
            move |batch| Ok(batch.put_file("files", bytes, Place::Cloud)),
            |sql, file| {
                insert(&sql, "photos", 1, "store", file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    complete_uploads(db).await;
    file
}

fn record(
    db: &coven_database::StoreDatabase,
    file: FileId,
) -> coven_database_base::file_table::Record {
    db.inspect_writer(|sql, _| coven_database_base::file_table::Record::read(sql, file).unwrap())
        .unwrap()
}

/// The candidates of this device's own stored bytes nothing local protects.
async fn unprotected(
    db: &coven_database::StoreDatabase,
    device: coven_foundation::id_source::DeviceId,
) -> Vec<ObjectId> {
    db.file_candidates(BTreeSet::from([device]))
        .await
        .unwrap()
        .into_iter()
        .filter(|FileCandidate { protected, .. }| !protected)
        .map(|candidate| candidate.object)
        .collect()
}

/// Ana's laptop puts a stored store photo in a Gifts row. The new file is
/// in Gifts, over the same stored bytes and key, and nothing is uploaded
/// again. Ben's phone, in Gifts, reads it from the same stored bytes.
#[tokio::test]
async fn a_circle_row_names_a_store_files_bytes_through_a_new_file_with_no_upload() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let photo = stored(&a, b"photo").await;
    let owned = owned_paths(&a_store).len();
    let copy = share_into(&a, 2, CIRCLE, photo).await;
    assert_ne!(copy, photo);
    let (source, shared) = (record(&a, photo), record(&a, copy));
    assert_eq!(shared.audience, Audience::Circle(CircleId(uuid::Uuid::parse_str(CIRCLE).unwrap())));
    assert_eq!(shared.place, source.place);
    assert_eq!(shared.hash, source.hash);
    assert_eq!(shared.namespace, source.namespace);
    assert_eq!(count(&a, "_coven_file_uploads"), 0, "nothing uploads");
    assert_eq!(owned_paths(&a_store).len(), owned);
    for write in records(&a) {
        b.receive(write.into()).await.unwrap();
    }
    let received = b.file_ref(copy).await.unwrap();
    let FilePlace::Cloud { location, .. } = received.place() else {
        panic!("the new file is stored");
    };
    assert_eq!(coven_database_base::file_location::Place::Cloud(location.clone()), source.place);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// The same bytes staged twice are two files: each has its own object and
/// key, so deleting the first row's reference makes only the first object a
/// deletion candidate and leaves the second record where it was (§17.5).
#[tokio::test]
async fn identical_bytes_staged_twice_are_two_stored_files() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let mut files = Vec::new();
    for n in [1, 2] {
        let file = db
            .staged_write::<_, _, _, _, DbError>(
                |batch| Ok(batch.put_file("files", b"same bytes".to_vec(), Place::Cloud)),
                move |sql, file| {
                    insert(&sql, "photos", n, "store", file)?;
                    Ok(file)
                },
            )
            .await
            .unwrap();
        files.push(file);
    }
    complete_uploads(&db).await;
    let (first, second) = (record(&db, files[0]), record(&db, files[1]));
    let (
        coven_database_base::file_location::Place::Cloud(first),
        coven_database_base::file_location::Place::Cloud(second),
    ) = (first.place, second.place)
    else {
        panic!("both are stored");
    };
    assert_ne!(first.object(), second.object());
    coven_database::test_support::publish(&db).await.unwrap();
    db.write(|sql| {
        sql.execute("DELETE FROM photos WHERE id='00000000-0000-4000-8000-000000000001'", [])?;
        Ok(())
    })
    .await
    .unwrap();
    coven_database::test_support::publish(&db).await.unwrap();
    assert!(!has_record(&db, files[0]));
    assert!(has_record(&db, files[1]));
    let candidates = unprotected(&db, store.device()).await;
    assert!(candidates.contains(&first.object()));
    assert!(!candidates.contains(&second.object()));
    db.close().await.unwrap();
}

/// A user track stored in a store `photos` row `1`, and where it is stored.
async fn stored_track(
    db: &coven_database::StoreDatabase,
) -> (FileId, coven_database_base::FileLocation) {
    let originals = tempfile::tempdir().unwrap();
    let original = originals.path().join("track.flac");
    std::fs::write(&original, b"track").unwrap();
    let prepared =
        coven_database_base::prepare_user_file(&original, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let track = db
        .staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(batch.put_user_file("files", prepared, coven_database_base::Place::Cloud))
            },
            move |sql, file| {
                insert(&sql, "photos", 1, "store", file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    complete_uploads(db).await;
    let coven_database_base::file_location::Place::Cloud(location) = record(db, track).place else {
        panic!("the track is stored");
    };
    (track, location)
}

/// A store holding a `stored_track`, with that track.
async fn track_store(
) -> (TestStore, coven_database::StoreDatabase, (FileId, coven_database_base::FileLocation)) {
    static MADE: MadeStores<1, (FileId, coven_database_base::FileLocation)> = MadeStores::new();
    let ([store], track) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let db = open(store, Provenance::UserProvided).await;
            let track = stored_track(&db).await;
            ([db], track)
        })
        .await;
    let db = open(&store, Provenance::UserProvided).await;
    (store, db, track)
}

/// Make `track`, stored at `location`, device-only on this device: write a
/// copy of its bytes and switch the file to it, in a write not yet
/// published.
async fn make_device_only(
    db: &coven_database::StoreDatabase,
    track: FileId,
    location: coven_database_base::FileLocation,
) {
    let music = tempfile::tempdir().unwrap();
    let prepared = prepare_device_only(db, track, location, music.path()).await;
    db.write(move |sql| sql.make_device_only(prepared)).await.unwrap();
}

/// Place the track's copy and prepare its switch into one write.
async fn prepare_device_only(
    db: &coven_database::StoreDatabase,
    track: FileId,
    location: coven_database_base::FileLocation,
    music: &std::path::Path,
) -> coven_database::PreparedDeviceOnly {
    let owner = coven_database::FileDatabase::new(db.clone());
    let path = music.join("track.flac");
    let reservation = owner
        .record_copies(vec![coven_database_domains::FolderCopy {
            file: track,
            path: path.clone(),
            temporary: music.join(".coven-1.download"),
            folders: vec![],
        }])
        .await
        .unwrap();
    std::fs::write(&path, b"track").unwrap();
    owner
        .place_copy(
            &coven_foundation::files::CopyFolder::open(
                music.to_owned(),
                coven_foundation::task::HeardBugs::shared(),
            )
            .await
            .unwrap()
            .observe(&path)
            .await
            .unwrap(),
        )
        .await
        .unwrap();
    let mut hashes = coven_database_base::FileHasher::new();
    hashes.update(b"track");
    // The test wrote the copy itself, outside any batch.
    let flushed =
        coven_foundation::files::FlushBatch::new(coven_foundation::task::HeardBugs::shared())
            .flush()
            .await
            .unwrap();
    owner
        .prepared_device_only(
            reservation,
            vec![coven_database_transactions::DeviceOnlyCopy {
                file: track,
                location,
                path,
                hashes: hashes.finish(),
            }],
            flushed,
        )
        .unwrap()
}

/// A new open can place another copy at the same path. A write from that
/// open refuses the earlier preparation and leaves its own copy there.
#[tokio::test]
async fn a_device_only_switch_refuses_an_earlier_opens_reservation_at_the_same_path() {
    let music = tempfile::tempdir().unwrap();
    let (store, db, (file, location)) = track_store().await;
    let earlier = prepare_device_only(&db, file, location.clone(), music.path()).await;
    db.close().await.unwrap();

    let db = open(&store, Provenance::UserProvided).await;
    let current = prepare_device_only(&db, file, location, music.path()).await;
    let error = db.write(move |sql| sql.make_device_only(earlier)).await.unwrap_err();
    assert!(matches!(error, DbError::PreparedElsewhere));
    db.write(move |sql| sql.make_device_only(current)).await.unwrap();
    assert_eq!(
        record(&db, file).place,
        coven_database_base::file_location::Place::DeviceOnly(store.device())
    );
    db.close().await.unwrap();
}

/// When a write rolls back two device-only switches, it releases them in
/// one observable change.
#[tokio::test]
async fn a_failed_device_only_write_releases_its_copy_reservations_together() {
    let (_store, db, (file, location)) = track_store().await;
    let other = share_into(&db, 2, CIRCLE, file).await;
    let first_folder = tempfile::tempdir().unwrap();
    let second_folder = tempfile::tempdir().unwrap();
    let first = prepare_device_only(&db, file, location.clone(), first_folder.path()).await;
    let second = prepare_device_only(&db, other, location, second_folder.path()).await;
    let count_placed = coven_database::test_utils::LiveSql::of(
        "SELECT count(*) FROM coven_device_only_placed",
        |row| row.get::<_, i64>(0),
    );
    let mut placed: coven_database_base::LiveQuery<_, DbError> = db.subscribe(count_placed.one());
    assert_eq!(placed.next_inline().await.unwrap().unwrap(), 2);
    let notices = db.collect_commit_notices();
    let error = db
        .write(move |sql| {
            sql.make_device_only(first)?;
            sql.make_device_only(second)?;
            Err::<(), _>(DbError::NotInCloud { file })
        })
        .await
        .unwrap_err();
    assert!(matches!(error, DbError::NotInCloud { file: refused } if refused == file));
    assert_eq!(notices.pending_notices_for("_coven_reserved_copies"), 1);
    assert!(placed.is_marked_for_rerun());
    let counted = db.read(|sql| {
        let sql_text = "SELECT count(*) FROM coven_device_only_placed";
        Ok::<_, DbError>(sql.query_row(sql_text, [], |row| row.get::<_, i64>(0))?)
    });
    assert_eq!(counted.await.unwrap(), 0);
    db.close().await.unwrap();
}

/// Ana makes the store's track device-only on her laptop. Gifts' file over
/// the same bytes is its own record: it stays stored at the same location,
/// and once her switch is published the stored bytes are still no deletion
/// candidate, since Gifts' record names them.
#[tokio::test]
async fn making_the_store_file_device_only_leaves_the_circles_stored() {
    let (store, db, (track, location)) = track_store().await;
    let copy = share_into(&db, 2, CIRCLE, track).await;
    coven_database::test_support::publish(&db).await.unwrap();
    make_device_only(&db, track, location.clone()).await;
    coven_database::test_support::publish(&db).await.unwrap();
    assert_eq!(
        record(&db, track).place,
        coven_database_base::file_location::Place::DeviceOnly(store.device())
    );
    // The copy is the original now, with the hashes of the bytes written to
    // it, for a later move to check against.
    let mut expected = coven_database_base::FileHasher::new();
    expected.update(b"track");
    assert_eq!(
        db.inspect_writer(|sql, _| coven_database_base::user_file::hashes(sql, track)).unwrap(),
        Some(expected.finish())
    );
    assert_eq!(
        record(&db, copy).place,
        coven_database_base::file_location::Place::Cloud(location.clone())
    );
    assert!(!unprotected(&db, store.device()).await.contains(&location.object()));
    db.close().await.unwrap();
}

/// Ana makes her stored track device-only. Her switch carries no
/// coordinates it replaced, yet until it is published the stored bytes
/// stay: other devices still name them. Publishing it makes them a deletion
/// candidate (§17.10).
#[tokio::test]
async fn a_switch_off_stored_bytes_keeps_them_until_it_is_published() {
    let (store, db, (track, location)) = track_store().await;
    coven_database::test_support::publish(&db).await.unwrap();
    make_device_only(&db, track, location.clone()).await;
    let switch = records(&db).pop().unwrap();
    assert!(switch.parts[0].rows.iter().all(|row| row.old.is_empty()));
    assert!(!unprotected(&db, store.device()).await.contains(&location.object()));
    coven_database::test_support::publish(&db).await.unwrap();
    assert!(unprotected(&db, store.device()).await.contains(&location.object()));
    db.close().await.unwrap();
}

/// The store's photo and Gifts' file over its bytes each go with their
/// last reference. The stored bytes become a deletion candidate only once
/// neither record names them and both deletes are published.
#[tokio::test]
async fn stored_bytes_go_only_when_neither_record_names_them() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let photo = stored(&db, b"photo").await;
    let copy = share_into(&db, 2, CIRCLE, photo).await;
    let coven_database_base::file_location::Place::Cloud(location) = record(&db, photo).place
    else {
        panic!("the photo is stored");
    };
    coven_database::test_support::publish(&db).await.unwrap();
    let delete = |n: u8| {
        db.write(move |sql| {
            sql.execute(
                "DELETE FROM photos WHERE id=?1",
                [format!("00000000-0000-4000-8000-0000000000{n:02}")],
            )?;
            Ok(())
        })
    };
    delete(1).await.unwrap();
    coven_database::test_support::publish(&db).await.unwrap();
    assert!(!has_record(&db, photo));
    assert!(has_record(&db, copy));
    assert!(!unprotected(&db, store.device()).await.contains(&location.object()));
    delete(2).await.unwrap();
    coven_database::test_support::publish(&db).await.unwrap();
    assert!(!has_record(&db, copy));
    assert!(unprotected(&db, store.device()).await.contains(&location.object()));
    db.close().await.unwrap();
}

/// Ana imports a track she keeps on her laptop only, and puts it in a Gifts
/// row. The new file is on her laptop only too, over the same original,
/// which she reads it from, with the hashes the import recorded, so either
/// file can move to the cloud.
#[tokio::test]
async fn a_device_only_source_gives_a_file_on_this_device_with_the_same_original() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    let originals = tempfile::tempdir().unwrap();
    let original = originals.path().join("track.flac");
    std::fs::write(&original, b"local track").unwrap();
    let prepared =
        coven_database_base::prepare_user_file(&original, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let track = db
        .staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(batch.put_user_file("files", prepared, coven_database_base::Place::DeviceOnly))
            },
            move |sql, file| {
                insert(&sql, "photos", 1, "store", file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let copy = share_into(&db, 2, CIRCLE, track).await;
    assert_eq!(
        db.file_ref(copy).await.unwrap().place(),
        FilePlace::DeviceOnly { device: store.device() }
    );
    assert_eq!(db.user_file(copy).await.unwrap().map(|file| file.path), Some(original.clone()));
    let (imported, shared) = db.inspect_writer(|sql, _| {
        (
            coven_database_base::user_file::hashes(sql, track).unwrap(),
            coven_database_base::user_file::hashes(sql, copy).unwrap(),
        )
    });
    assert!(imported.is_some());
    assert_eq!(shared, imported);
    let reference = db.file_ref(copy).await.unwrap();
    let coven_database_domains::Located::Here(local) =
        db.open_local_file(&reference, LeasePlace::for_test().await).await.unwrap()
    else {
        panic!("its original is here");
    };
    assert_eq!(local.read_at(0, reference.size()).await.unwrap(), b"local track");
    db.close().await.unwrap();
}

/// Only the device holding a file's bytes makes a new file over them. Ana
/// keeps a track on her laptop only; Ben putting it in a Gifts row would
/// make a file no device has bytes for, so his write fails with
/// `NotThisDevice` and changes nothing.
#[tokio::test]
async fn a_new_file_over_a_file_on_another_device_only_fails() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = open(&a_store, Provenance::UserProvided).await;
    let b = open(&b_store, Provenance::UserProvided).await;
    let originals = tempfile::tempdir().unwrap();
    let original = originals.path().join("track.flac");
    std::fs::write(&original, b"local track").unwrap();
    let prepared =
        coven_database_base::prepare_user_file(&original, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let track = a
        .staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(batch.put_user_file("files", prepared, coven_database_base::Place::DeviceOnly))
            },
            move |sql, file| {
                insert(&sql, "photos", 1, "store", file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    for write in records(&a) {
        coven_database::test_support::publish_through(&a, write.header.position.number)
            .await
            .unwrap();
        b.receive(write.into()).await.unwrap();
    }
    let error = b
        .write_as::<_, _, DbError>(move |sql| {
            let file = sql.existing_file(track);
            insert(&sql, "photos", 2, CIRCLE, file)
        })
        .await
        .unwrap_err();
    assert!(matches!(error, DbError::NotThisDevice { file } if file == track), "{error:?}");
    assert_eq!(count(&b, "photos"), 1);
    assert_eq!(count(&b, "coven_files"), 1);
    assert!(records(&b).is_empty());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Ana's laptop puts a stored Gifts photo in a store row. The new file is
/// in the store, over the same stored bytes and key, and nothing is
/// uploaded again; Gifts' file stays as it was.
#[tokio::test]
async fn a_store_row_names_a_circles_files_bytes_through_a_new_file() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let photo = db
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
            |sql, file| {
                insert(&sql, "photos", 1, CIRCLE, file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    complete_uploads(&db).await;
    let owned = owned_paths(&store).len();
    let copy = share_into(&db, 2, "store", photo).await;
    assert_ne!(copy, photo);
    let (source, shared) = (record(&db, photo), record(&db, copy));
    assert_eq!(source.audience, Audience::Circle(CircleId(uuid::Uuid::parse_str(CIRCLE).unwrap())));
    assert_eq!(shared.audience, Audience::Store);
    assert!(matches!(shared.place, coven_database_base::file_location::Place::Cloud(_)));
    assert_eq!(shared.place, source.place);
    assert_eq!(shared.hash, source.hash);
    assert_eq!(shared.namespace, source.namespace);
    assert_eq!(count(&db, "_coven_file_uploads"), 0, "nothing uploads");
    assert_eq!(owned_paths(&store).len(), owned);
    db.close().await.unwrap();
}

/// One write stages a cover for the cloud in a store row and puts it in a
/// Gifts row's bound reference too. The new file shares the staged file's
/// upload: the cover uploads once, its upload holds the write, and its
/// completion switches both files to the same stored bytes.
#[tokio::test]
async fn a_new_file_over_a_file_the_same_write_stages_shares_its_upload() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let staged = db
        .stage_files::<_, _, DbError>(|batch| {
            Ok(batch.put_file("files", b"cover".to_vec(), Place::Cloud))
        })
        .await
        .unwrap();
    let (cover, copy) = db
        .write(move |sql| {
            let cover = sql.put_staged(staged)?;
            let copy = sql.existing_file(cover);
            insert(&sql, "photos", 1, "store", cover)?;
            insert(&sql, "covers", 2, CIRCLE, copy)?;
            Ok((cover, copy))
        })
        .await
        .unwrap();
    assert_eq!(count(&db, "_coven_file_uploads"), 1);
    let write = records(&db).pop().unwrap().header.position.number;
    assert_eq!(
        db.inspect_writer(
            |sql, _| coven_database_domains::files::file_queue::first_held(sql).unwrap()
        ),
        Some(write),
        "the upload holds the write"
    );
    complete_uploads(&db).await;
    let stored = record(&db, cover).place;
    assert!(matches!(stored, coven_database_base::file_location::Place::Cloud(_)));
    assert_eq!(record(&db, copy).place, stored);
    db.close().await.unwrap();
}

/// Ana puts a stored photo in Gifts and then leaves the circle, and `then`
/// happens. Why her write of a store row with a new file over Gifts' photo is
/// refused: she keeps the photo's record, but Gifts' members may delete the
/// bytes it names without her seeing it.
async fn copy_after_leaving(then: impl FnOnce(&TestStore, &StoreDatabase, CircleId)) -> DbError {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let photo = stored(&db, b"photo").await;
    let gifts = share_into(&db, 2, CIRCLE, photo).await;
    let circle = CircleId(uuid::Uuid::parse_str(CIRCLE).unwrap());
    store.leave_circle(&db, circle);
    then(&store, &db, circle);
    let refused = db
        .write_as::<_, _, DbError>(move |sql| {
            let file = sql.existing_file(gifts);
            insert(&sql, "photos", 3, "store", file)
        })
        .await
        .unwrap_err();
    db.close().await.unwrap();
    refused
}

#[tokio::test]
async fn no_new_file_is_made_over_a_stored_file_of_a_circle_the_member_left() {
    let refused = copy_after_leaving(|_, _, _| {}).await;
    assert!(matches!(refused, DbError::NotInCircle(_)), "{refused:?}");
}

/// Ana is added back, and Gifts' rows haven't loaded yet.
#[tokio::test]
async fn no_new_file_is_made_over_a_stored_file_of_a_circle_that_still_loads() {
    let refused = copy_after_leaving(|store, db, circle| {
        store.join_circle(db, circle);
        db.inspect_writer(|sql, call| {
            coven_database_base::reload_gate::require_reload::<
                coven_database::test_support::pending::Record,
            >(sql, call, &Audience::Circle(circle))
        })
        .unwrap();
    })
    .await;
    assert!(matches!(refused, DbError::AudienceReloading(_)), "{refused:?}");
}

/// One write stages a photo for the cloud in a store row, puts it in a
/// Gifts row as a new file over its bytes, and puts that one in another
/// Gifts row as a new file over it. All three share the photo's one upload,
/// whose completion switches them to the same stored bytes.
#[tokio::test]
async fn a_new_file_over_a_new_file_over_a_staged_file_shares_its_upload() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let staged = db
        .stage_files::<_, _, DbError>(|batch| {
            Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud))
        })
        .await
        .unwrap();
    let (photo, gifts, again) = db
        .write(move |sql| {
            let photo = sql.put_staged(staged)?;
            let gifts = sql.existing_file(photo);
            let again = sql.existing_file(gifts);
            insert(&sql, "photos", 1, "store", photo)?;
            insert(&sql, "photos", 2, CIRCLE, gifts)?;
            insert(&sql, "photos", 3, CIRCLE, again)?;
            Ok((photo, gifts, again))
        })
        .await
        .unwrap();
    assert_eq!(count(&db, "_coven_file_uploads"), 1);
    complete_uploads(&db).await;
    let stored = record(&db, photo).place;
    assert!(matches!(stored, coven_database_base::file_location::Place::Cloud(_)));
    assert_eq!(record(&db, gifts).place, stored);
    assert_eq!(record(&db, again).place, stored);
    db.close().await.unwrap();
}

/// Ana stages a photo for the cloud in a store row, and before it is stored
/// puts it in a Gifts row, as a new file over its bytes. The new file waits
/// for the photo's upload, so it joins the photo's move: `coven_moves` lists
/// both under it, and the switch ends the list.
#[tokio::test]
async fn a_new_file_over_a_moving_file_joins_its_move() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let photo = db
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
            |sql, file| {
                insert(&sql, "photos", 1, "store", file)?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let copy = share_into(&db, 2, CIRCLE, photo).await;
    let listed = |db: &coven_database::StoreDatabase| {
        let db = db.clone();
        async move {
            db.read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT move,state,file FROM coven_moves ORDER BY file",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, coven_database_base::MoveId>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, FileId>(2)?,
                        ))
                    },
                )?)
            })
            .await
            .unwrap()
        }
    };
    let rows = listed(&db).await;
    let of = rows[0].0;
    let mut files = [photo, copy];
    files.sort_by_key(ToString::to_string);
    assert_eq!(rows, files.iter().map(|file| (of, "moving".to_owned(), *file)).collect::<Vec<_>>());
    complete_uploads(&db).await;
    assert!(listed(&db).await.is_empty());
    db.close().await.unwrap();
}

/// Each queued file with whether storage has its upload's bytes.
async fn queued(db: &coven_database::StoreDatabase) -> BTreeMap<String, bool> {
    db.read(|sql| {
        Ok::<_, DbError>(sql.query("SELECT file,stored FROM coven_upload_queue", [], |r| {
            Ok((r.get::<_, FileId>(0)?.to_string(), r.get::<_, bool>(1)?))
        })?)
    })
    .await
    .unwrap()
    .into_iter()
    .collect()
}

/// Ana stages two photos for the cloud in one write, and the first is stored
/// while the second still waits, so the first stays queued with its bytes
/// stored. A new file over its bytes joins that upload and is queued stored.
#[tokio::test]
async fn a_file_that_joins_a_stored_upload_is_queued_stored() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let (first, second) = db
        .staged_write::<_, _, _, _, DbError>(
            |batch| {
                Ok((
                    batch.put_file("files", b"first".to_vec(), Place::Cloud),
                    batch.put_file("files", b"second".to_vec(), Place::Cloud),
                ))
            },
            |sql, (first, second)| {
                insert(&sql, "photos", 1, "store", first)?;
                insert(&sql, "photos", 2, "store", second)?;
                Ok((first, second))
            },
        )
        .await
        .unwrap();
    let expected = |files: &[(FileId, bool)]| {
        files.iter().map(|(file, stored)| (file.to_string(), *stored)).collect::<BTreeMap<_, _>>()
    };
    assert_eq!(queued(&db).await, expected(&[(first, false), (second, false)]));
    let files = coven_database::FileDatabase::new(db.clone());
    let upload = files
        .uploads()
        .await
        .unwrap()
        .into_iter()
        .find(|upload| upload.files.contains(&first))
        .unwrap();
    files.complete_upload(upload.id, ()).await.unwrap();
    assert_eq!(queued(&db).await, expected(&[(first, true), (second, false)]));
    let copy = share_into(&db, 3, CIRCLE, first).await;
    assert_eq!(queued(&db).await, expected(&[(first, true), (second, false), (copy, true)]));
    complete_uploads(&db).await;
    assert!(queued(&db).await.is_empty());
    db.close().await.unwrap();
}

/// Two records over the same stored bytes share one cached copy: unpinning
/// either removes it, since the cache names the bytes, not the record
/// (§17.8).
#[tokio::test]
async fn unpinning_one_of_two_records_over_the_same_bytes_removes_the_shared_copy() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let photo = stored(&db, b"photo").await;
    let copy = share_into(&db, 2, CIRCLE, photo).await;
    assert_ne!(copy, photo);
    let owner = coven_database::FileDatabase::new(db.clone());
    let file = db.file_ref(photo).await.unwrap();
    let name = coven_foundation::files::FileName::new("whole").unwrap();
    let reservation = owner.reserve_cache_file(&file, name).await.unwrap();
    std::fs::write(store.database_path().parent().unwrap().join("cache").join("whole"), b"photo")
        .unwrap();
    owner.commit_pin(owner.prepared_pin(vec![reservation], Vec::new()).unwrap()).await.unwrap();
    assert_eq!(count(&db, "_coven_cache"), 1);
    db.write(move |sql| sql.unpin(&[copy])).await.unwrap();
    assert_eq!(count(&db, "_coven_cache"), 0);
    assert!(!store.database_path().parent().unwrap().join("cache").join("whole").exists());
    db.close().await.unwrap();
}
