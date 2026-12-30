//! Which stored files a device deletes while devices run a breaking migration
//! and raise the store (§17.10, §18.5).
#![cfg(feature = "test-utils")]
use coven_database::{
    DatabaseBuilder, DbError, FileColumn, FilePlace, Migration, Namespace, OldWrites, Place,
    Provenance, RowIdentity, SyncedTable,
};
use coven_format::admin::StoreChange;
use coven_foundation::files::{FileLease, StoreDirectories};
use coven_foundation::{clock::Clock, task::HeardBugs};
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync::test_support::group::{private_circle, Device, Group};
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};
use std::sync::Arc;

/// What the breaking migrations declare for a late old write.
#[derive(Clone, Copy)]
enum Late {
    Dropped,
    Kept,
}

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("files", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
    ]
}

/// The app's migrations, in order. Versions 3 and 4 are breaking and keep the
/// rows as they are.
fn migrations(late: Late) -> [Migration; 4] {
    let old_writes = || match late {
        Late::Dropped => OldWrites::Drop,
        Late::Kept => OldWrites::Convert(Arc::new(|_| Ok(()))),
    };
    [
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
            old_writes(),
            tables(),
        ),
        Migration::breaking(
            4,
            "names",
            "CREATE INDEX names ON files(file)",
            old_writes(),
            tables(),
        ),
    ]
}

/// Close `device` and open it again with the app at `version`.
async fn update_app(group: &Group, device: Device, late: Late, version: usize) -> Device {
    open_app(group, device, migrations(late).into_iter().take(version).collect()).await
}

/// Close `device` and open it again with an app that has `migrations`.
async fn open_app(group: &Group, device: Device, migrations: Vec<Migration>) -> Device {
    device.database().close().await.unwrap();
    open(group, device._temp, device.identity, migrations).await
}

/// Open the installation in `temp` with an app that has `migrations`.
async fn open(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
    migrations: Vec<Migration>,
) -> Device {
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .pending_records::<coven_sync_base::PendingRecord>()
        .synced_tables(tables())
        .namespaces(vec![Namespace::new("files", Provenance::UserProvided, 1 << 20)])
        .migrations(migrations)
        .open()
        .await
        .unwrap();
    let ring = Some(group.ring.clone());
    group.attach(temp, identity, ring, group.storage.for_device(), database).await
}

/// Ana and Ben on the app at version 2, in a new group. `late` is what their
/// later breaking migrations declare.
async fn two(late: Late) -> (Group, Device, Device) {
    static ADMITTED: MadeStores = MadeStores::new();
    let group = Group::new();
    let (made, ()) = ADMITTED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = (group.device(1).await, group.device(2).await);
            // Versions 1 and 2 declare nothing about late writes.
            let ana = update_app(&group, ana, Late::Dropped, 2).await;
            let ben = update_app(&group, ben, Late::Dropped, 2).await;
            group.create(&ana).await;
            group.admit(&ana, &ben).await;
            group.made([&ana, &ben], ()).await
        })
        .await;
    let [ana, ben] = made;
    let open_copy = async |copied: CopiedInstallation| {
        let version_2 = migrations(late).into_iter().take(2).collect();
        open(&group, copied.temp, copied.identity, version_2).await
    };
    let (ana, ben) = (open_copy(ana).await, open_copy(ben).await);
    // A reopened installation catches up before it uploads.
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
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

/// Ben deletes his private circle. Ana can't read it, so a snapshot of it, as
/// his raise of it announces, would keep every file (§17.10).
async fn delete_private_circle(ana: &Device, ben: &Device) {
    let circle = private_circle(ben).await;
    ben.sync.operations().administer(StoreChange::DeleteCircle { circle }).await.unwrap();
    ana.sync.pass().await.unwrap();
}

/// Ana stores a photo that the row `id` names and sends the row.
async fn photo(group: &Group, ana: &Device, id: &'static str) -> Photo {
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
            sql.execute(
                "INSERT INTO files(id,file) VALUES(?1,?2)",
                coven_database::params![id, file],
            )?;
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

/// Ana announces a snapshot of each audience she reads.
async fn snapshot_each(ana: &Device) {
    for circle in ana.database().store_state().await.unwrap().circles.keys() {
        if ana.history().await.state.reads_circle(*circle, &ana.identity.member()) {
            ana.sync.operations().snapshot(Audience::Circle(*circle)).await.unwrap();
        }
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
}

/// The snapshots announced so far go past grace.
fn pass_grace(group: &Group) {
    let grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    group.clock.set(group.clock.now() + grace);
}

/// Ana's floor has deleted the slot that named `photo`, and those before it.
async fn assert_slot_deleted(ana: &Device, photo: &Photo) {
    let first = ana.stored_floor().await.header.first.get();
    assert!(first > photo.named, "{first} {}", photo.named);
}

/// Ana's snapshots go past grace, and her pass's floor deletes the slot that
/// names the photo, and the others so far.
async fn delete_covered_slots(group: &Group, ana: &Device, photo: &Photo) {
    snapshot_each(ana).await;
    pass_grace(group);
    ana.sync.pass().await.unwrap();
    assert_slot_deleted(ana, photo).await;
}

/// As [`delete_covered_slots`], deleting no file: only a whole pass does.
async fn delete_covered_slots_alone(group: &Group, ana: &Device, photo: &Photo) {
    snapshot_each(ana).await;
    pass_grace(group);
    ana.retain_sequence().await.unwrap();
    assert_slot_deleted(ana, photo).await;
}

/// Ana makes the photo of the row `id` device-only and then deletes the row,
/// in writes that name no stored bytes, and sends them.
async fn delete_device_only(ana: &Device, id: &'static str) {
    let file = ana
        .database()
        .read(move |db| {
            let ids = db
                .query("SELECT file FROM files WHERE id=?1", [id], |row| row.get::<_, String>(0))?;
            Ok::<_, DbError>(ids)
        })
        .await
        .unwrap();
    let file = coven_foundation::id_source::FileId(file[0].parse().unwrap());
    let folder = tempfile::tempdir().unwrap();
    let prepared = ana
        .files
        .prepare_device_only(
            folder.path(),
            vec![(file, coven_foundation::files::RelativePath::new(["photo"]).unwrap())],
            &tokio::sync::watch::channel(false).1,
            tokio::sync::watch::channel(None).0,
        )
        .await
        .unwrap();
    ana.database().write(move |sql| sql.make_device_only(prepared)).await.unwrap();
    ana.database()
        .write(move |db| {
            db.execute("DELETE FROM files WHERE id=?1", [id])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
}

/// Ben reads what Ana sent and publishes a write of his own after it.
async fn write_after(ben: &Device) {
    ben.sync.pass().await.unwrap();
    edit(ben, "INSERT INTO notes(id,title) VALUES('after','ben')").await;
    ben.sync.pass().await.unwrap();
}

/// Raise each audience that `device`'s migration changed and nobody raised.
async fn raise(device: &Device) {
    device.sync.pass().await.unwrap();
    for capture in device.database().raise_captures().await.unwrap() {
        let operations = device.sync.operations();
        operations.raise_schema(capture.audience, capture.version).await.unwrap();
    }
}

/// Ben's app migrates, and then Ana's old app deletes a photo. His migration
/// drops the late delete, so his own state still shows the photo. His app
/// migrates again, and that migration's write had read past the delete. Ana's
/// device keeps the photo's bytes, and Ben's raise brings its row back.
#[tokio::test]
async fn a_photo_that_a_migrated_device_still_shows_stays_stored() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    let photo = photo(&group, &ana, "photo").await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, late, 3).await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    let ben = update_app(&group, ben, late, 4).await;
    delete_covered_slots(&group, &ana, &photo).await;
    assert!(is_stored(&group, &photo).await);

    ben.sync.pass().await.unwrap();
    let ana = update_app(&group, ana, late, 4).await;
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

/// Dan's phone is removed before anyone raises his private circle, and he stays
/// a member. Ana's old app deletes a photo after Ben's app has migrated. Dan's
/// circle keeps the store's snapshot of the version before, which Ana's updated
/// device reads for its files. Ben is not in Dan's circle, so his next write
/// after the raises lets her device delete the bytes.
#[tokio::test]
async fn a_circle_that_a_device_isnt_in_keeps_no_photo_stored() {
    let late = Late::Kept;
    let (group, ana, ben) = two(late).await;
    delete_private_circle(&ana, &ben).await;
    let dan = update_app(&group, group.device(4).await, late, 2).await;
    group.admit(&ana, &dan).await;
    let photo = photo(&group, &ana, "photo").await;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveDevice { device: dan.device_id() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, late, 3).await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    delete_covered_slots(&group, &ana, &photo).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, late, 3).await;
    raise(&ana).await;
    assert!(is_stored(&group, &photo).await);
    write_after(&ben).await;
    ana.sync.pass().await.unwrap();
    assert!(!is_stored(&group, &photo).await);
    for device in [ana, ben, dan] {
        device.database().close().await.unwrap();
    }
}

/// Ben's app migrates, and Ana's old app then replaces a title that his own
/// state shows, which leaves a stop with no slot there. He announces the
/// snapshot of his raise, and the raise's entry doesn't land. Ana's updated
/// device reads which files that snapshot names, and deletes the bytes of a
/// photo that nothing names.
#[tokio::test]
async fn a_snapshot_whose_raise_has_not_landed_tells_which_files_it_names() {
    let late = Late::Kept;
    let (group, ana, ben) = two(late).await;
    let photo = photo(&group, &ana, "photo").await;
    edit(&ana, "INSERT INTO notes(id,title) VALUES('note','first')").await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, late, 3).await;
    edit(&ana, "UPDATE notes SET title='second'").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    delete_covered_slots(&group, &ana, &photo).await;
    // Ben has published no write since he read the delete.
    assert!(is_stored(&group, &photo).await);

    ben.sync.pass().await.unwrap();
    let entry = ben.database().applied_slot().await.unwrap() + 2;
    let path = ObjectPath::slot(group.store, entry.try_into().unwrap());
    let failure = (StorageFailure::ProviderUnavailable, 503);
    let faults = Faults { create_failures: [(path, failure)].into(), ..Faults::none() };
    ben.storage.set_faults(faults).await;
    let refused = ben.sync.operations().raise_schema(Audience::Store, 3).await;
    assert!(refused.is_err(), "{refused:?}");
    ben.storage.set_faults(Faults::none()).await;

    let ana = update_app(&group, ana, late, 3).await;
    ana.sync.pass().await.unwrap();
    assert!(ana.history().await.announcements.values().any(|announcement| {
        announcement.snapshot.device == ben.device_id()
            && announcement.snapshot.audience == Audience::Store
    }));
    assert!(!is_stored(&group, &photo).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana's snapshot of the version before names a photo that nothing else does:
/// her floor deleted the slot that named it, and her later writes, which make
/// it device-only and delete its row, name no stored bytes. Her updated device
/// keeps it, and deletes one that nothing names.
#[tokio::test]
async fn a_photo_that_a_snapshot_of_the_version_before_names_stays_stored() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    let unnamed = photo(&group, &ana, "unnamed").await;
    let named = photo(&group, &ana, "named").await;
    edit(&ana, "DELETE FROM files WHERE id='unnamed'").await;
    ana.sync.pass().await.unwrap();
    delete_covered_slots_alone(&group, &ana, &named).await;
    delete_device_only(&ana, "named").await;
    write_after(&ben).await;
    assert!(is_stored(&group, &unnamed).await);

    let ana = update_app(&group, ana, late, 3).await;
    ana.sync.pass().await.unwrap();
    assert!(!is_stored(&group, &unnamed).await);
    assert!(is_stored(&group, &named).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana's insert and delete of a photo's row, in the version before, are still
/// in storage. Her updated device keeps the photo they name, and deletes one
/// that nothing names.
#[tokio::test]
async fn a_photo_that_a_slot_of_the_version_before_names_stays_stored() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    let unnamed = photo(&group, &ana, "unnamed").await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    delete_covered_slots_alone(&group, &ana, &unnamed).await;
    let named = photo(&group, &ana, "named").await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() <= named.named);
    write_after(&ben).await;
    assert!(is_stored(&group, &unnamed).await);

    let ana = update_app(&group, ana, late, 3).await;
    ana.sync.pass().await.unwrap();
    assert!(!is_stored(&group, &unnamed).await);
    assert!(is_stored(&group, &named).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben's raise drops a late insert of Ana's, and her snapshot then keeps its
/// photo's name in frozen lost values alone. She dismisses them. Once her app
/// has migrated again, that snapshot of the version before still keeps the
/// photo, and she deletes one that nothing names.
#[tokio::test]
async fn a_photo_that_a_lost_value_of_an_old_snapshot_names_stays_stored() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    delete_private_circle(&ana, &ben).await;
    let ben = update_app(&group, ben, late, 3).await;
    let named = photo(&group, &ana, "named").await;
    ben.read_forward().await;
    raise(&ben).await;
    let ana = update_app(&group, ana, late, 3).await;
    raise(&ana).await;
    let unnamed = photo(&group, &ana, "unnamed").await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    delete_covered_slots_alone(&group, &ana, &unnamed).await;
    let lost = ana.database().lost_values().await.unwrap();
    assert!(!lost.is_empty() && lost.iter().all(|lost| lost.frozen), "{lost:?}");
    ana.database().write(move |sql| sql.dismiss_lost_values(&lost)).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.database().lost_values().await.unwrap().is_empty());
    write_after(&ben).await;
    assert!(is_stored(&group, &unnamed).await);

    let ana = update_app(&group, ana, late, 4).await;
    ana.sync.pass().await.unwrap();
    assert!(!is_stored(&group, &unnamed).await);
    assert!(is_stored(&group, &named).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben's app has an addition that Ana's lacks, and he announces a snapshot at
/// its version. Ana's app reads which files it names, and deletes a photo
/// that nothing names.
#[tokio::test]
async fn a_snapshot_of_a_newer_version_tells_which_files_it_names() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    let photo = photo(&group, &ana, "photo").await;
    edit(&ana, "DELETE FROM files").await;
    ana.sync.pass().await.unwrap();
    delete_covered_slots_alone(&group, &ana, &photo).await;
    let newer = migrations(late).into_iter().take(2).chain([Migration::addition(
        3,
        "tags",
        "CREATE TABLE tags(id TEXT PRIMARY KEY NOT NULL)",
    )]);
    // Ana's app reads no slot of the newer version, so Ben writes first.
    write_after(&ben).await;
    let ben = open_app(&group, ben, newer.collect()).await;
    ben.sync.operations().snapshot(Audience::Store).await.unwrap();
    assert!(is_stored(&group, &photo).await);

    ana.sync.pass().await.unwrap();
    assert!(ana
        .history()
        .await
        .announcements
        .values()
        .any(|announcement| announcement.snapshot.device == ben.device_id()));
    assert!(!is_stored(&group, &photo).await);
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// How many rows of this device's file protection name anything: the files its
/// app rows name, the stored paths its records keep and their stored files.
fn protected(device: &Device) -> i64 {
    device.database().inspect_writer(|db, _| {
        db.query_row(
            "SELECT (SELECT count(*) FROM _coven_file_references)
                  + (SELECT count(*) FROM _coven_row_file_refs)
                  + (SELECT count(*) FROM _coven_stored_files)",
            [],
            |row| row.get(0),
        )
        .unwrap()
    })
}

/// Ana's restore on the old app loads a row that names a photo, and stops. She
/// deletes the row, and the app that resumes the restore has a breaking
/// migration: the laptop takes its rows out and gets the store's back, so it
/// protects nothing for the row that doesn't come back (§17.2, §18.3).
#[tokio::test]
async fn a_resumed_restore_protects_no_file_of_a_row_that_does_not_come_back() {
    let late = Late::Dropped;
    let (group, ana, ben) = two(late).await;
    photo(&group, &ana, "photo").await;
    let (temp, _) = group.directory();
    let version_2 = migrations(late).into_iter().take(2).collect();
    let laptop = open(&group, temp, ana.identity.clone(), version_2).await;
    laptop.sync.pass().await.unwrap();
    assert!(protected(&laptop) > 0);
    edit(&ana, "DELETE FROM files WHERE id='photo'").await;
    edit(&ana, "INSERT INTO notes(id,title) VALUES('after','after')").await;
    ana.sync.pass().await.unwrap();
    let laptop = update_app(&group, laptop, late, 3).await;
    laptop
        .sync
        .operations()
        .administer(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
        .await
        .unwrap();
    for _ in 0..3 {
        laptop.sync.pass().await.unwrap();
    }
    assert!(laptop.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(protected(&laptop), 0);
    for device in [ana, ben, laptop] {
        device.database().close().await.unwrap();
    }
}
