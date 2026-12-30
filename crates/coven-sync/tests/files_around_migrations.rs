//! Which stored files a device deletes while devices run a breaking migration
//! and raise the store (§17.10, §18.5).
#![cfg(feature = "test-utils")]
use coven_database::{
    DatabaseBuilder, DbError, FileColumn, FilePlace, Migration, Namespace, OldWrites, Place,
    Provenance, RowIdentity, SyncedTable,
};
use coven_foundation::files::{FileLease, StoreDirectories};
use coven_foundation::{clock::Clock, task::HeardBugs};
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{Device, Group};

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("files", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
    ]
}

/// Close `device` and open it again with the app at `version`. Versions 3 and 4
/// are breaking, keep the rows as they are and drop late old writes.
async fn update_app(group: &Group, device: Device, version: usize) -> Device {
    device.database().close().await.unwrap();
    let Device { _temp: temp, identity, .. } = device;
    let migrations = [
        Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL);
             CREATE TABLE deeds(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL)",
        ),
        Migration::addition(
            2,
            "files",
            "CREATE TABLE files(id TEXT PRIMARY KEY NOT NULL,file TEXT)",
        ),
        Migration::breaking(
            3,
            "titles",
            "CREATE INDEX titles ON notes(title)",
            OldWrites::Drop,
            tables(),
        ),
        Migration::breaking(
            4,
            "names",
            "CREATE INDEX names ON files(file)",
            OldWrites::Drop,
            tables(),
        ),
    ];
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .synced_tables(tables())
        .namespaces(vec![Namespace::new("files", Provenance::UserProvided, 1 << 20)])
        .migrations(migrations.into_iter().take(version).collect())
        .open()
        .await
        .unwrap();
    let ring = Some(group.ring.clone());
    group.attach(temp, identity, ring, group.storage.for_device(), database).await
}

/// Ana and Ben on the old app of [`update_app`], in a new group.
async fn two() -> (Group, Device, Device) {
    let group = Group::new();
    let (ana, ben) = (group.device(1).await, group.device(2).await);
    let ana = update_app(&group, ana, 2).await;
    let ben = update_app(&group, ben, 2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    (group, ana, ben)
}

async fn edit(device: &Device, sql: &'static str) {
    device
        .database()
        .write(move |db| {
            db.execute(sql, [])?;
            Ok(())
        })
        .await
        .unwrap();
}

/// A photo that Ana stored and a row named.
struct Photo {
    /// Where its bytes are stored.
    path: ObjectPath,
    /// The slot of the write that named it.
    named: u64,
}

/// Ana stores a photo that a row names and sends the row.
async fn photo(group: &Group, ana: &Device) -> Photo {
    let originals = tempfile::tempdir().unwrap();
    let path = originals.path().join("photo");
    std::fs::write(&path, b"photo").unwrap();
    let prepared = coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
        .await
        .unwrap();
    let staged = ana
        .database()
        .write_as::<_, _, DbError>(move |sql| {
            let file = sql.put_user_file("files", prepared, Place::Cloud)?;
            sql.execute("INSERT INTO files(id,file) VALUES('photo',?1)", [file])?;
            Ok(file)
        })
        .await
        .unwrap();
    ana.files.retry_uploads_now().await.unwrap();
    let file = ana.database().file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the photo");
    };
    let path = location.path(group.store);
    ana.sync.pass().await.unwrap();
    Photo { path, named: ana.database().applied_slot().await.unwrap() }
}

async fn is_stored(group: &Group, photo: &Photo) -> bool {
    group.storage.status(&photo.path).await.unwrap().is_some()
}

/// Ana's snapshots go past grace, and her floor deletes the slot that names the
/// photo.
async fn delete_covered_slots(group: &Group, ana: &Device, photo: &Photo) {
    for circle in ana.database().store_state().await.unwrap().circles.keys() {
        if ana.history().await.state.reads_circle(*circle, &ana.identity.member()) {
            ana.sync.operations().snapshot(Audience::Circle(*circle)).await.unwrap();
        }
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    group.clock.set(group.clock.now() + grace);
    ana.sync.pass().await.unwrap();
    let first = ana.stored_floor().await.header.first.get();
    assert!(first > photo.named, "{first} {}", photo.named);
}

/// Ben's app migrates, and then Ana's old app deletes a photo. His migration
/// drops the late delete, so his own state still shows the photo. His app
/// migrates again, and that migration's write had read past the delete. Ana's
/// device keeps the photo's bytes, and Ben's raise brings its row back.
#[tokio::test]
async fn a_photo_that_a_migrated_device_still_shows_stays_stored() {
    let (group, ana, ben) = two().await;
    let photo = photo(&group, &ana).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, 3).await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    let ben = update_app(&group, ben, 4).await;
    delete_covered_slots(&group, &ana, &photo).await;
    assert!(is_stored(&group, &photo).await);

    ben.sync.pass().await.unwrap();
    let ana = update_app(&group, ana, 4).await;
    ana.sync.pass().await.unwrap();
    assert!(is_stored(&group, &photo).await);

    ben.sync.operations().raise_schema(Audience::Store, 4).await.unwrap();
    ana.sync.pass().await.unwrap();
    let shown = ana
        .database()
        .read(|db| {
            Ok::<_, DbError>(db.query("SELECT id FROM files", [], |row| row.get::<_, String>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(shown, ["photo"]);
    assert!(is_stored(&group, &photo).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}
