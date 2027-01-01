//! Which audience a written file's record belongs to, and what deleting a
//! circle does with its files.

use coven_database::test_support::{count, lease, records, TestStore};
use coven_database_base::*;
use coven_database_domains::*;
use coven_database_transactions::*;
use coven_foundation::id_source::CircleId;

/// A synced table whose rows reference one file each, by id.
use coven_database::test_support::files::*;

/// A file's record is a row of `coven_files` in the file's audience: it
/// travels in that audience's part, encrypted with its key (§17.2).
#[tokio::test]
async fn a_record_reaches_its_circle_and_not_the_store() {
    let store = TestStore::new();
    let circle = CircleId(uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap());
    let declaration = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    let schema = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL); CREATE INDEX photos_file ON photos(file)";
    let db = store
        .builder(vec![declaration], vec![Migration::addition(1, "photos", schema)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, circle);
    let file = db
        .staged_write::<_, _, _, _, coven_database_base::DbError>(
            |batch| Ok(batch.put_file("files", b"gift".to_vec(), coven_database_base::Place::Cloud)),
            move |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,?2)",
                    sqlive::rusqlite::params![file, circle.to_string()],
                )?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let record = records(&db).pop().unwrap();
    assert_eq!(record.parts.len(), 1);
    let part = &record.parts[0];
    assert_eq!(part.audience, coven_merge::Audience::Circle(circle));
    let tables: Vec<_> = part.rows.iter().map(|row| row.row.table.as_str()).collect();
    assert_eq!(tables, ["coven_files", "photos"]);
    let coven_merge::Operation::Insert(columns) = &part.rows[0].change.operation else {
        panic!("a new file's record is inserted");
    };
    assert_eq!(
        columns["coordinates"].value,
        coven_format::value::Value::Text(format!("device {}", store.device().0))
    );
    assert_eq!(columns["hash"].value, coven_format::value::Value::Null);
    // The row's reference names the record as its parent.
    let coven_merge::Operation::Insert(photo) = &part.rows[1].change.operation else {
        panic!("insert");
    };
    let parent = photo["file"].parents.values().next().unwrap();
    assert_eq!(
        parent.row,
        coven_database_base::file_table::row(file, coven_merge::Audience::Circle(circle)).unwrap()
    );
    // Completing the upload switches the record, in the circle too.
    complete_uploads(&db).await;
    let completion = records(&db).pop().unwrap();
    assert_eq!(completion.parts.len(), 1);
    assert_eq!(completion.parts[0].audience, coven_merge::Audience::Circle(circle));
    let coven_merge::Operation::Update(place) = &completion.parts[0].rows[0].change.operation
    else {
        panic!("update");
    };
    assert_eq!(place.keys().map(String::as_str).collect::<Vec<_>>(), ["coordinates", "hash"]);
    let FilePlace::Cloud { uploader, .. } = db.file_ref(file).await.unwrap().place() else {
        panic!("stored");
    };
    assert_eq!(uploader, store.device());
    db.close().await.unwrap();
}

/// A deleted circle's records never come back (§15.9), so a file of it on
/// this device only is forgotten as a deleted record is: no file waits for
/// its upload any more, and the upload retires instead of sending bytes no
/// record will name.
#[tokio::test]
async fn a_deleted_circles_queued_upload_retires() {
    let store = TestStore::new();
    let circle = CircleId(uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap());
    let declaration = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    let schema = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL); CREATE INDEX photos_file ON photos(file)";
    let db = store
        .builder(vec![declaration], vec![Migration::addition(1, "photos", schema)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, circle);
    db.staged_write::<_, _, _, _, coven_database_base::DbError>(
        |batch| Ok(batch.put_file("files", b"gift".to_vec(), coven_database_base::Place::Cloud)),
        move |sql, file| {
            sql.execute(
                "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,?2)",
                sqlive::rusqlite::params![file, circle.to_string()],
            )?;
            Ok(file)
        },
    )
    .await
    .unwrap();
    let files = coven_database::FileDatabase::new(db.clone());
    assert_eq!(files.uploads().await.unwrap().len(), 1);
    coven_database::test_support::delete_circle(&db, circle).await.unwrap();
    assert!(files.uploads().await.unwrap().is_empty());
    let retired = files.retire_unlinked(std::collections::BTreeSet::new(), |_| ()).await.unwrap();
    assert_eq!(retired.len(), 1);
    assert!(files.all_uploads().await.unwrap().is_empty());
    db.close().await.unwrap();
}

/// A deleted circle's records never come back (§15.9), so a user's original
/// it named is forgotten as a deleted record is: the device's record of
/// where the file came from goes, and the original itself is never touched.
#[tokio::test]
async fn a_deleted_circles_user_original_is_forgotten() {
    let store = TestStore::new();
    let circle = CircleId(uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap());
    let declaration = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    let schema = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL); CREATE INDEX photos_file ON photos(file)";
    let db = store
        .builder(vec![declaration], vec![Migration::addition(1, "photos", schema)])
        .namespaces(namespaces(Provenance::UserProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, circle);
    let original = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(original.path(), b"original").unwrap();
    let prepared = prepare_user_file(original.path(), &lease().await, |_| {}).await.unwrap();
    let file = db
        .staged_write::<_, _, _, _, coven_database_base::DbError>(move |batch| Ok(batch.put_user_file("files", prepared, coven_database_base::Place::Cloud)), move |sql, file| {
            sql.execute(
                "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000011',?1,?2)",
                sqlive::rusqlite::params![file, circle.to_string()],
            )?;
            Ok(file)
        })
        .await
        .unwrap();
    assert_eq!(db.user_file(file).await.unwrap().unwrap().path, original.path());
    coven_database::test_support::delete_circle(&db, circle).await.unwrap();
    assert_eq!(db.user_file(file).await.unwrap(), None);
    assert_eq!(count(&db, "_coven_user_files"), 0);
    assert_eq!(std::fs::read(original.path()).unwrap(), b"original");
    db.close().await.unwrap();
}

/// A move gives the moved row a new file in its new audience, over the same
/// bytes, and names it in the move's insert; the old file goes with its last
/// reference (§15.4, §17.2).
#[tokio::test]
async fn a_moved_row_gets_a_new_file_in_its_new_audience() {
    let store = TestStore::new();
    let circle = CircleId(uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap());
    let declaration = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    let schema = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL); CREATE INDEX photos_file ON photos(file)";
    let db = store
        .builder(vec![declaration], vec![Migration::addition(1, "photos", schema)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, circle);
    // One row moves while its file uploads, the other once its file is
    // stored.
    for (row, stored) in [
        ("00000000-0000-4000-8000-000000000011", false),
        ("00000000-0000-4000-8000-000000000012", true),
    ] {
        db.staged_write::<_, _, _, _, coven_database_base::DbError>(
            |batch| {
                Ok(batch.put_file("files", b"photo".to_vec(), coven_database_base::Place::Cloud))
            },
            move |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES(?1,?2,'store')",
                    sqlive::rusqlite::params![row, file],
                )?;
                Ok(())
            },
        )
        .await
        .unwrap();
        if stored {
            complete_uploads(&db).await;
            db.test_past_every_reset().await;
        }
        let before = photo_file(&db, row).await;
        db.write(move |sql| {
            sql.execute(
                "UPDATE photos SET audience=?1 WHERE id=?2",
                sqlive::rusqlite::params![circle.to_string(), row],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let after = photo_file(&db, row).await;
        assert_ne!(after, before);
        assert!(!has_record(&db, before));
        let moved = db.file_ref(after).await.unwrap();
        assert_eq!(moved.audience(), coven_merge::Audience::Circle(circle));
        assert_eq!(moved.size(), 5);
        if stored {
            assert!(matches!(moved.place(), FilePlace::Cloud { .. }));
        } else {
            // Still uploading here: the upload switches the new file too.
            assert_eq!(moved.place(), FilePlace::DeviceOnly { device: store.device() });
        }
        // No second upload, and no second copy.
        assert!(count(&db, "_coven_file_uploads") <= 1);
        assert_eq!(owned_paths(&store).len(), usize::from(!stored));
    }
    db.close().await.unwrap();
}
