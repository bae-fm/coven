//! A device that joins gets the file records its snapshot carries. It deletes
//! each that no row names, though the devices that saw the last reference go
//! are lost (§17.2).
#![cfg(feature = "test-utils")]
use coven_database::test_support::files::has_record;
use coven_database::{
    DatabaseBuilder, DbError, FileColumn, Migration, Namespace, Place, Provenance, RowIdentity,
    SyncedTable,
};
use coven_foundation::files::StoreDirectories;
use coven_foundation::id_source::FileId;
use coven_foundation::{clock::Clock, task::HeardBugs};
use coven_merge::Audience;
use coven_sync::test_support::group::{Device, Group};
use coven_sync::test_support::operations::admit_as_admin;

/// A new installation of the member `seed` makes, whose app's rows name files.
async fn device(group: &Group, seed: u8) -> Device {
    let (temp, _) = group.directory();
    let identity = group.member(seed);
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let files =
        SyncedTable::new("files", RowIdentity::SharedKey).file_column(FileColumn::new("file"));
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .pending_records::<coven_sync_base::PendingRecord>()
        .synced_tables(vec![files])
        .namespaces(vec![Namespace::new("files", Provenance::AppProvided, 1 << 20)])
        .migrations(vec![Migration::addition(
            1,
            "files",
            "CREATE TABLE files(id TEXT PRIMARY KEY NOT NULL,file TEXT);
             CREATE INDEX files_file ON files(file)",
        )])
        .open()
        .await
        .unwrap();
    let ring = Some(group.ring.clone());
    group.attach(temp, identity, ring, group.storage.for_device(), database).await
}

/// Stage a photo that the rows `one` and `two` name.
async fn named_twice(device: &Device) -> FileId {
    device
        .database()
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
            |sql, photo| {
                sql.execute("INSERT INTO files(id,file) VALUES('one',?1),('two',?1)", [photo])?;
                Ok(photo)
            },
        )
        .await
        .unwrap()
}

async fn delete(device: &Device, row: &'static str) {
    device
        .database()
        .write(move |db| {
            db.execute("DELETE FROM files WHERE id=?1", [row])?;
            Ok(())
        })
        .await
        .unwrap();
}

fn rows(device: &Device) -> i64 {
    device.database().inspect_writer(|db, _| {
        db.query_row("SELECT count(*) FROM files", [], |row| row.get(0)).unwrap()
    })
}

/// The files this device lists for its own write to delete their records.
fn listed(device: &Device) -> Vec<FileId> {
    device.database().inspect_writer(|db, _| {
        db.query("SELECT file FROM _coven_unreferenced_files", [], |row| row.get(0)).unwrap()
    })
}

/// Ana's and Ben's devices each delete one of a photo's two rows, and both
/// are lost before either deletes its record. Cara joins from a floor whose
/// snapshot has the record and neither row, and her device deletes it.
#[tokio::test]
async fn a_device_that_joins_deletes_the_record_that_lost_devices_left() {
    let group = Group::new();
    let (ana, ben) = (device(&group, 1).await, device(&group, 2).await);
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let photo = named_twice(&ana).await;
    ana.files.retry_uploads_now().await.unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!((rows(&ana), rows(&ben)), (2, 2));
    // Her device runs no pass before the floor is written: a pass of
    // `Group::admit` would give it the rows.
    let cara = device(&group, 3).await;
    admit_as_admin(&group, ana.sync.operations(), &cara, &cara.identity).await;

    delete(&ana, "one").await;
    delete(&ben, "two").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.read_forward().await;
    let deleted = ana.database().applied_slot().await.unwrap();

    let history = ana.history().await;
    for circle in history.state.circles.keys() {
        if history.state.reads_circle(*circle, &ana.identity.member()) {
            ana.sync.operations().snapshot(Audience::Circle(*circle)).await.unwrap();
        }
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(group.clock.now() + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    let store_snapshot = ana.stored_floor().await.header.snapshots[0];
    let announced = ana.history().await.announcements[&store_snapshot].clone();
    assert_eq!(announced.snapshot.audience, Audience::Store);
    assert!(announced.covers >= deleted, "{} {deleted}", announced.covers);
    assert!(has_record(ana.database(), photo));
    assert_eq!(listed(&ana), [photo]);

    cara.sync.pass().await.unwrap();
    assert_eq!(rows(&cara), 0);
    assert!(has_record(cara.database(), photo));
    assert_eq!(listed(&cara), [photo]);
    cara.sync.pass().await.unwrap();
    assert!(!has_record(cara.database(), photo));
    assert_eq!(listed(&cara), []);
    ana.read_forward().await;
    assert!(!has_record(ana.database(), photo));
    for device in [ana, ben, cara] {
        device.database().close().await.unwrap();
    }
}
