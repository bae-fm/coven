//! The facts that coven's sync functions read from a store.
use coven_database::test_support::sync_facts::Record;
use coven_database::test_support::TestStore;
use coven_database::{FileDatabase, StoreDatabase};
use coven_database_base::{
    DbError, FileColumn, Namespace, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;

const SCHEMA: &str = "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT);
    CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT);";

/// `covers` binds its file, which holds the write that sets it, and `photos`
/// trails (§17.4).
async fn open(store: &TestStore) -> StoreDatabase {
    store
        .builder(
            vec![
                SyncedTable::new("covers", RowIdentity::SharedKey)
                    .file_column(FileColumn::new("file").bound()),
                SyncedTable::new("photos", RowIdentity::SharedKey)
                    .file_column(FileColumn::new("file")),
            ],
            vec![Migration::addition(1, "files", SCHEMA)],
        )
        .namespaces(vec![
            Namespace::new("covers", Provenance::AppProvided, 1 << 30),
            Namespace::new("photos", Provenance::AppProvided, 1 << 30),
        ])
        .open()
        .await
        .unwrap()
}

/// The upload queue ids of `owner`'s uploads, oldest first.
async fn queue(owner: &FileDatabase) -> Vec<coven_database_domains::FileUpload> {
    owner.uploads().await.unwrap()
}

/// The facts as one read of the database gives them.
async fn read_facts(
    db: &coven_database::StoreDatabase,
) -> coven_database_domains::SyncFacts<Record> {
    db.test_read_committed(coven_database_domains::sql::sync_facts::read::<Record>).await.unwrap()
}

fn upload_record(upload: &coven_database_domains::FileUpload) -> Record {
    Record::Upload(upload.location.uploader(), upload.location.object())
}

/// Attach one file to each of `rows` of `table` in one write, so their
/// uploads share a move.
async fn attach(db: &StoreDatabase, table: &'static str, rows: &[&'static str]) {
    let rows = rows.to_vec();
    db.staged_write::<_, _, _, _, DbError>(
        {
            let rows = rows.clone();
            move |batch| {
                Ok(rows
                    .iter()
                    .map(|row| batch.put_file(table, row.as_bytes().to_vec(), Place::Cloud))
                    .collect::<Vec<_>>())
            }
        },
        move |sql, files| {
            for (row, file) in rows.iter().zip(files) {
                sql.execute(&format!("INSERT INTO {table}(id,file) VALUES(?1,?2)"), (*row, file))?;
            }
            Ok(())
        },
    )
    .await
    .unwrap();
}

/// The facts list the first bound upload sending, the first queued one with
/// no record and no retry, the first with no record that waits out a retry,
/// and each one with a record, in id order, and no other: a later sending
/// one and the later queued ones with no record are left out, though the queue
/// holds them (§19.1).
#[tokio::test]
async fn the_facts_list_the_first_sending_the_first_waiting_and_each_record() {
    let store = TestStore::new();
    let db = open(&store).await;
    for row in ["a", "b", "c", "d", "e", "f"] {
        attach(&db, "covers", &[row]).await;
    }
    let owner = FileDatabase::new(db.clone());
    let queue = queue(&owner).await;
    assert_eq!(
        queue.iter().map(|u| (u.id, u.stored)).collect::<Vec<_>>(),
        [(1, false), (2, false), (3, false), (4, false), (5, false), (6, false)]
    );
    let _attempts = [&queue[2], &queue[5]].map(|sending| {
        db.uploads_in_flight().start(
            sending.location.uploader(),
            sending.location.object(),
            sending.files.clone(),
            coven_database_base::TransferProgress { bytes_transferred: 0, bytes_total: 1 },
        )
    });
    let record = upload_record(&queue[4]);
    db.inspect_writer(|sql, call| coven_database_base::pending::save(sql, call, &record).unwrap());
    let facts = read_facts(&db).await;
    let listed: Vec<_> = facts
        .uploads
        .iter()
        .map(|upload| (upload.sending, upload.stored, upload.record.is_some()))
        .collect();
    assert_eq!(listed, [(false, false, false), (true, false, false), (false, false, true)]);
    assert!(facts.queued);
    // Two of the later ones wait out a retry: the first of them is listed
    // beside the first with no retry, since a retrying upload waits to sync
    // while one with its turn is syncing, and the state shows the higher.
    let wait = coven_database_base::RetryWait {
        failures: 1,
        not_before: std::time::UNIX_EPOCH + std::time::Duration::from_secs(9),
        wait: std::time::Duration::from_secs(2),
    };
    db.inspect_writer(|sql, _| {
        for upload in [&queue[1], &queue[3]] {
            coven_database_base::retry::save(
                sql,
                coven_database_base::RetrySubject::Upload(upload.id),
                &wait,
            )
            .unwrap();
        }
    });
    let facts = read_facts(&db).await;
    let listed: Vec<_> = facts
        .uploads
        .iter()
        .map(|upload| (upload.sending, upload.record.is_some(), upload.retry_at.is_some()))
        .collect();
    assert_eq!(
        listed,
        [(false, false, false), (false, false, true), (true, false, false), (false, true, false)]
    );
}

/// A trailing upload, its record and its move's record are not sync's: with
/// trailing files only in the queue, the facts hold no upload, no record, and
/// nothing queued, however the uploads stand, while the queue's facts still
/// list the upload and what is recorded about it, for its phase (§17.4,
/// §19.1).
#[tokio::test]
async fn a_trailing_upload_and_the_records_about_it_leave_the_facts() {
    let store = TestStore::new();
    let db = open(&store).await;
    attach(&db, "photos", &["a", "b"]).await;
    let owner = FileDatabase::new(db.clone());
    let uploads = queue(&owner).await;
    assert_eq!(uploads.len(), 2);
    assert!(uploads.iter().all(|upload| upload.holds.is_none()));
    let own = upload_record(&uploads[0]);
    let moving = Record::Move(uploads[0].of);
    for record in [&own, &moving] {
        db.inspect_writer(|sql, call| {
            coven_database_base::pending::save(sql, call, record).unwrap()
        });
    }
    let sending = &uploads[1];
    let _attempt = db.uploads_in_flight().start(
        sending.location.uploader(),
        sending.location.object(),
        sending.files.clone(),
        coven_database_base::TransferProgress { bytes_transferred: 0, bytes_total: 1 },
    );
    let facts = read_facts(&db).await;
    assert!(facts.uploads.is_empty(), "{:?}", facts.uploads);
    assert!(facts.records.is_empty(), "{:?}", facts.records);
    assert!(!facts.queued);
    let queued = db.upload_queue_facts::<Record, _, DbError>(Ok).await.unwrap();
    assert_eq!(queued.queue.uploads.len(), 2);
    let recorded: Vec<_> = queued
        .recorded
        .iter()
        .map(|recorded| (recorded.own.clone(), recorded.moving.clone()))
        .collect();
    assert_eq!(recorded, [(Some(own.clone()), Some(moving.clone())), (None, Some(moving.clone()))]);
}

/// A bound upload and the records about it are sync's, a trailing one beside
/// it is not, and a move holding a bound upload keeps its record in the
/// facts: the bound file's failure holds its write (§17.4, §19.1).
#[tokio::test]
async fn a_bound_upload_and_its_records_stay_in_the_facts_beside_a_trailing_one() {
    let store = TestStore::new();
    let db = open(&store).await;
    attach(&db, "photos", &["a"]).await;
    attach(&db, "covers", &["b"]).await;
    let owner = FileDatabase::new(db.clone());
    let uploads = queue(&owner).await;
    let (trailing, bound) = (&uploads[0], &uploads[1]);
    assert!(trailing.holds.is_none() && bound.holds.is_some());
    let records = [
        upload_record(trailing),
        Record::Move(trailing.of),
        upload_record(bound),
        Record::Move(bound.of),
    ];
    for record in &records {
        db.inspect_writer(|sql, call| {
            coven_database_base::pending::save(sql, call, record).unwrap()
        });
    }
    let facts = read_facts(&db).await;
    let listed: Vec<Record> = facts.records.iter().map(|(_, record)| record.clone()).collect();
    assert_eq!(listed, [records[2].clone(), records[3].clone()]);
    assert_eq!(facts.uploads.len(), 1);
    assert!(facts.uploads[0].record.is_some());
    assert!(facts.queued);
}

/// A bound upload counts as queued work while it has bytes to send, and no
/// longer once its completion retired it (§19.1).
#[tokio::test]
async fn a_completed_bound_upload_is_not_queued_work() {
    let store = TestStore::new();
    let db = open(&store).await;
    attach(&db, "covers", &["a", "b"]).await;
    let owner = FileDatabase::new(db.clone());
    let facts = read_facts(&db).await;
    assert!(facts.queued);
    owner.complete_upload(1, ()).await.unwrap();
    owner.complete_upload(2, ()).await.unwrap();
    let facts = read_facts(&db).await;
    assert!(!facts.queued);
}

/// The facts hold the sync scope's backoff, when a failed pass armed one, and
/// no other work's: an upload's wait is its own (§6.7, §19.1).
#[tokio::test]
async fn the_facts_hold_the_sync_scopes_backoff() {
    let store = TestStore::new();
    let db = open(&store).await;
    attach(&db, "covers", &["a"]).await;
    let none = read_facts(&db).await;
    assert_eq!(none.pass_retry, None);
    assert!(none.operation_retries.is_empty());
    let wait = coven_database_base::RetryWait {
        failures: 1,
        not_before: std::time::UNIX_EPOCH + std::time::Duration::from_secs(9),
        wait: std::time::Duration::from_secs(2),
    };
    db.inspect_writer(|sql, _| {
        coven_database_base::retry::save(sql, coven_database_base::RetrySubject::Upload(1), &wait)
            .unwrap();
    });
    let upload = read_facts(&db).await;
    assert_eq!(upload.pass_retry, None);
    assert_eq!(upload.uploads[0].retry_at, Some(wait.not_before));
    db.inspect_writer(|sql, _| {
        coven_database_base::retry::save(sql, coven_database_base::RetrySubject::Sync, &wait)
            .unwrap();
    });
    let pass = read_facts(&db).await;
    assert_eq!(pass.pass_retry, Some(wait.not_before));
    assert!(pass.operation_retries.is_empty());
}
