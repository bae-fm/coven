use crate::test_support::*;
use coven_database::{DbError, StoreDatabase};
use coven_format::admin::StoreChange;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::{FileLease, StoreDir, StoreDirectories};
use coven_storage::{ObjectPath, Storage};
use coven_sync_operations::test_support::OperationsGroup;
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};

/// Ana's store on S3 with Ben admitted, then removed: his key still works.
async fn removed_fixture() -> (RetentionGroup, RetentionDevice, RetentionDevice) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    ana.operations
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    (group, ana, ben)
}

/// One listing of `uploader`'s folder the way a pass or the app's cleanup
/// takes it, completing or failing.
async fn scan(
    ana: &RetentionDevice,
    uploader: coven_foundation::id_source::DeviceId,
    listing: super::Listing,
    completes: bool,
) {
    use coven_storage::{test_utils::Faults, StorageFailure};
    let history = ana.history.lock().await.history().clone();
    let scans = ana.retention.uploader_scans(&history, &[uploader].into(), listing).await.unwrap();
    let attempted = !scans.is_empty();
    ana.storage
        .set_faults(Faults {
            fail_next: usize::from(!completes),
            failure: StorageFailure::Network,
            ..Faults::none()
        })
        .await;
    let result = ana.retention.scan_uploaders(scans).await;
    assert_eq!(result.is_ok(), !attempted || completes, "{result:?}");
    ana.storage.set_faults(Faults::none()).await;
}

async fn scan_paths(
    ana: &RetentionDevice,
    uploader: coven_foundation::id_source::DeviceId,
) -> serde_json::Value {
    match ana.database().file_scan(uploader).await.unwrap() {
        None => serde_json::Value::Null,
        Some(_) => serde_json::json!(ana
            .database()
            .file_candidates([uploader].into())
            .await
            .unwrap()
            .into_iter()
            .map(|candidate| u64::try_from(candidate.object.0.as_u128()).unwrap())
            .collect::<Vec<_>>()),
    }
}

/// A removed S3 member's folder is listed once when the removal applies,
/// with no confirmation that their key was deleted, and a later pass doesn't
/// list it again (§17.10).
#[tokio::test]
async fn a_removed_uploader_is_listed_once_at_its_removal() {
    let (group, ana, ben) = removed_fixture().await;
    let prefix = coven_storage::ObjectPrefix::device_files(group.store, ben.device);
    let listings = || {
        ana.storage
            .request_trace()
            .iter()
            .filter(|request| {
                matches!(request,
                coven_storage::test_utils::MemoryRequest::List(listed) if *listed == prefix)
            })
            .count()
    };
    ana.retention.pass().await.unwrap();
    assert!(ana.database().file_scan(ben.device).await.unwrap().is_some());
    assert_eq!(listings(), 1);
    ana.retention.pass().await.unwrap();
    assert_eq!(listings(), 1);
    ana.retention.clean_up_gone_devices_files().await.unwrap();
    assert_eq!(listings(), 2);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires COVEN_IO_LEAN"]
async fn io_differential_file_scan() {
    use serde_json::json;
    let mut inputs = Vec::new();
    let mut actual = Vec::new();
    for events in [
        vec![
            json!({"pass":false}),
            json!({"pass":true}),
            json!({"upload":11}),
            json!({"pass":true}),
            json!({"clean_up":false}),
            json!({"clean_up":true}),
        ],
        vec![
            json!({"upload":11}),
            json!({"upload":24}),
            json!({"clean_up":true}),
            json!({"pass":true}),
            json!({"upload":39}),
            json!({"pass":false}),
            json!({"clean_up":true}),
        ],
    ] {
        let (group, ana, ben) = removed_fixture().await;
        let mut observed = Vec::new();
        for event in &events {
            if let Some(file) = event.get("upload") {
                group
                    .storage
                    .create(
                        &ObjectPath::file(
                            group.store,
                            ben.device,
                            coven_foundation::id_source::ObjectId(uuid::Uuid::from_u128(
                                file.as_u64().unwrap().into(),
                            )),
                        ),
                        b"file",
                    )
                    .await
                    .unwrap();
            } else if let Some(completes) = event.get("pass") {
                let completes = completes.as_bool().unwrap();
                scan(&ana, ben.device, super::Listing::AtStop, completes).await;
            } else {
                let completes = event["clean_up"].as_bool().unwrap();
                scan(&ana, ben.device, super::Listing::Every, completes).await;
            }
            observed.push(scan_paths(&ana, ben.device).await);
        }
        inputs.push(json!({"check":"file_scan","events":events}));
        actual.push(json!(observed));
        ana.database().close().await.unwrap();
        ben.database().close().await.unwrap();
    }
    assert_eq!(actual, coven_sync_base::test_support::io_runner(&inputs), "{inputs:?}");
}

/// The database of an app that keeps notes and a table of recordings that
/// reference user files.
async fn file_database(directory: StoreDir) -> StoreDatabase {
    use coven_database::{
        DatabaseBuilder, FileColumn, Migration, Namespace, Provenance, RowIdentity, SyncedTable,
    };
    DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("files", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file")),
        ])
        .namespaces(vec![Namespace::new("files", Provenance::UserProvided, 1 << 20)])
        .migrations(vec![Migration::addition(1, "files", "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL); CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT)")])
        .open()
        .await
        .unwrap()
}

/// A new installation of the app of [`file_database`], of a new member.
async fn file_device(group: &RetentionGroup, seed: u8) -> RetentionDevice {
    let (temp, directory) = group.directory();
    let database = file_database(directory).await;
    let (ring, storage) = (Some(group.ring.clone()), group.storage.for_device());
    group.attach(temp, group.member(seed), ring, storage, database).await
}

/// Open an installation of the app of [`file_database`] in this group's copy
/// of a made store.
async fn open_file_copy(group: &RetentionGroup, copied: CopiedInstallation) -> RetentionDevice {
    let CopiedInstallation { temp, identity, ring } = copied;
    let directory =
        StoreDirectories::new(temp.path().into(), group.bugs.clone()).store_dir(&group.store);
    let database = file_database(directory).await;
    group.attach(temp, identity, Some(ring), group.storage.for_device(), database).await
}

/// Ana, who made the store, and Ben, whom she admitted, each with the app of
/// [`file_database`]: copies of the installations this test process made.
async fn admitted_with_files(group: &RetentionGroup) -> [RetentionDevice; 2] {
    static ADMITTED: MadeStores = MadeStores::new();
    let ([ana, ben], ()) = ADMITTED
        .copy_into(group, |storage| async move {
            let group = RetentionGroup { base: OperationsGroup::on(storage) };
            let (ana, ben) = (file_device(&group, 1).await, file_device(&group, 2).await);
            group.create(&ana).await;
            group.admit(&ana, &ben).await;
            group.made([&ana, &ben], ()).await
        })
        .await;
    let (ana, ben) = (open_file_copy(group, ana).await, open_file_copy(group, ben).await);
    // Ana stores files next, which waits for a pass of the opened installation.
    ana.retention.pass().await.unwrap();
    [ana, ben]
}

/// Ana's original finished uploading, and she pins the stored file, which
/// keeps it whole from storage (§17.8). A held download of it takes her one
/// file download, and never holds her sequence passes: their reads don't
/// count against the download limit (§21.1), so the download goes on
/// untouched while passes apply Ben's writes.
#[tokio::test]
async fn stalled_pin_downloads_leave_sequence_passes_free() {
    use coven_database::{FilePlace, PinProgress};
    let group = RetentionGroup::new();
    let devices = admitted_with_files(&group).await;
    let [ana, ben] = &devices;
    let originals = tempfile::tempdir().unwrap();
    let path = originals.path().join("recording");
    std::fs::write(&path, b"sound").unwrap();
    let prepared = coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
        .await
        .unwrap();
    let staged = ana
        .database()
        .write_as::<_, _, coven_database::DbError>(move |sql| {
            let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
            sql.execute("INSERT INTO files(id,file) VALUES('recording',?1)", [file])?;
            Ok(file)
        })
        .await
        .unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    let file = ana.database().file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the file");
    };
    // Whether every byte of the file is kept on Ana's device.
    let kept = || async {
        let PinProgress { bytes_cached, bytes_total, .. } =
            ana.database().pin_progress(vec![file.clone()]).await.unwrap();
        bytes_cached == bytes_total
    };
    let object = location.path(group.store);
    // Hold the next response reaching the file's only chunk, whether or not
    // it carries the header; the receiver reports when it starts, the sender
    // releases it.
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group.storage.hold_body_at(object.clone(), 12, started, held).await;
    // Ana's pin starts keeping the stored file whole, and its response is
    // held.
    let pinning = tokio::spawn({
        let files = ana.files().clone();
        let file = file.clone();
        async move { files.pin(std::slice::from_ref(&file)).await }
    });
    tokio::time::timeout(HANG_GUARD, observed).await.unwrap().unwrap();
    // The pass completes while the file's one download waits.
    let pass = tokio::time::timeout(HANG_GUARD, ana.retention.pass())
        .await
        .expect("a held file must not hold a sequence pass");
    assert!(matches!(pass.unwrap(), coven_sync_base::SequenceStatus::Synced { .. }));
    assert!(!resume.is_closed(), "the pass left the download in flight");
    assert!(!kept().await);
    let applied = ana.database().applied_slot().await.unwrap();
    insert(ben.database(), "later", "arrived while the file waited").await;
    ben.retention.pass().await.unwrap();
    let pass = tokio::time::timeout(HANG_GUARD, ana.retention.pass())
        .await
        .expect("later slots must apply while the file waits")
        .unwrap();
    assert!(matches!(pass, coven_sync_base::SequenceStatus::Synced { .. }));
    assert!(ana.database().applied_slot().await.unwrap() > applied);
    assert_eq!(
        rows(ana.database()).await,
        [("later".into(), "arrived while the file waited".into())]
    );
    assert!(!resume.is_closed(), "the passes left the download in flight");
    assert!(!kept().await);
    resume.send(()).unwrap();
    tokio::time::timeout(HANG_GUARD, pinning).await.unwrap().unwrap().unwrap();
    assert!(kept().await);
    assert_eq!(ana.files().read_file(&file, &FileLease::for_test().await).await.unwrap(), b"sound");
    for device in devices {
        device.files().close().await;
        device.database().close().await.unwrap();
    }
}

/// A pass never waits for a file: with a trailing file's upload held, the
/// pass still sends the row's writes. Once the upload is stored, a second
/// local write switches the record to the stored location, a later pass
/// sends it, and the app's row is unchanged (§6.6, §17.3).
#[tokio::test]
async fn a_pass_sends_its_writes_while_their_file_upload_is_held() {
    use coven_database::{
        DatabaseBuilder, FileColumn, FilePlace, Migration, Namespace, Place, Provenance,
        RowIdentity, SyncedTable,
    };
    use coven_foundation::id_source::{IdSource, MemberId};
    let group = RetentionGroup::new();
    let (temp, directory) = group.directory();
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![
            SyncedTable::new("photos", RowIdentity::SharedKey).file_column(FileColumn::new("file"))
        ])
        .namespaces(vec![Namespace::new("photos", Provenance::AppProvided, 1 << 20)])
        .migrations(vec![Migration::addition(
            1,
            "photos",
            "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        )])
        .open()
        .await
        .unwrap();
    let identity = coven_crypto::MemberIdentity::new(
        MemberId(group.ids.new_id()),
        coven_format::test_utils::keys_from_seed(1),
    );
    let ana = group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await;
    group.create(&ana).await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    ana.storage
        .hold_next_creation(
            coven_storage::ObjectPrefix::device_files(group.store, ana.device),
            started,
            held,
        )
        .await;
    let photo = ana
        .database()
        .staged_write::<_, _, _, _, coven_database::DbError>(
            |batch| Ok(batch.put_file("photos", b"photo".to_vec(), Place::Cloud)),
            |sql, file| {
                sql.execute("INSERT INTO photos(id,file) VALUES('1',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    observed.await.unwrap();
    let row = |ana: &RetentionDevice| {
        let database = ana.database().clone();
        async move {
            database
                .read(|sql| {
                    Ok::<_, DbError>(sql.query_row("SELECT id,file FROM photos", [], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })?)
                })
                .await
                .unwrap()
        }
    };
    let before = row(&ana).await;
    let slot = ana.database().applied_slot().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        slot + 1,
        "the writes slot is claimed"
    );
    assert!(matches!(
        ana.database().file_ref(photo).await.unwrap().place(),
        FilePlace::DeviceOnly { .. }
    ));

    resume.send(()).unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    assert!(matches!(
        ana.database().file_ref(photo).await.unwrap().place(),
        FilePlace::Cloud { .. }
    ));
    assert_eq!(row(&ana).await, before, "the completion leaves the app's row as it was");
    ana.retention.pass().await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), slot + 2, "the switch is sent");
    assert!(ana.database().test_queued_writes().await.unwrap().is_empty());
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// Ana stored a recording's file and then deleted its row; returns the
/// file's object path.
async fn stored_file_whose_row_was_deleted(
    group: &RetentionGroup,
    ana: &RetentionDevice,
) -> ObjectPath {
    use coven_database::FilePlace;
    let originals = tempfile::tempdir().unwrap();
    let path = originals.path().join("recording");
    std::fs::write(&path, b"sound").unwrap();
    let prepared = coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
        .await
        .unwrap();
    let staged = ana
        .database()
        .write_as::<_, _, coven_database::DbError>(move |sql| {
            let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
            sql.execute("INSERT INTO files(id,file) VALUES('recording',?1)", [file])?;
            Ok(file)
        })
        .await
        .unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    let file = ana.database().file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the file");
    };
    let object = location.path(group.store);
    ana.retention.pass().await.unwrap();
    ana.database()
        .write(|sql| {
            sql.execute("DELETE FROM files", [])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    object
}

/// Ana stored a recording's file and then deleted its row. Once a snapshot
/// that leaves the file out has passed grace and the floor has deleted the
/// slots that named it, nothing refers to the stored file: the next passes
/// would delete it. Returns the group, Ana and the file's object path, copies of
/// the ones this test process made.
async fn ana_with_an_unreferenced_stored_file() -> (RetentionGroup, RetentionDevice, ObjectPath) {
    static UNREFERENCED: MadeStores<ObjectPath> = MadeStores::new();
    let group = RetentionGroup::new();
    let ([ana], object) = UNREFERENCED
        .copy_into(&group, |storage| async move {
            let group = RetentionGroup { base: OperationsGroup::on(storage) };
            let ana = file_device(&group, 1).await;
            group.create(&ana).await;
            let object = stored_file_whose_row_was_deleted(&group, &ana).await;
            ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
            group.made([&ana], object).await
        })
        .await;
    let ana = open_file_copy(&group, ana).await;
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    (group, ana, object)
}

/// A provider that refuses the deletion keeps the file stored and the
/// refusal visible in the pending records; a later attempt with the
/// permission back deletes it and ends the record (§17.10).
#[tokio::test]
async fn a_refused_file_deletion_keeps_the_file_and_stays_visible() {
    use coven_storage::{test_utils::Faults, StorageFailure};
    let (group, ana, object) = ana_with_an_unreferenced_stored_file().await;
    ana.storage
        .set_faults(Faults {
            delete_failures: [(object.clone(), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&object).await.unwrap().is_some(), "the refused file stays");
    let operation = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-files")
        .expect("the refused deletion stays journaled")
        .id;
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .expect("the refusal is reported");
    assert!(matches!(
        pending.reason,
        coven_sync_base::PendingReason::Storage { failure: StorageFailure::PermissionDenied, .. }
    ));
    ana.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    assert!(ana.database().operation(operation).await.unwrap().is_none());
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// The snapshot a deletion decision reads changes on Ana's disk while she
/// holds it staged, before its check or as its staging checks its writes.
/// It is what she wrote, so it is not refused: the deletion fails here as
/// the local database's failure, and its retry deletes the file (§19.1).
async fn a_staged_snapshot_damaged_here_is_not_refused(finishing: bool) {
    let (group, ana, object) = ana_with_an_unreferenced_stored_file().await;
    if finishing {
        ana.database()
            .damage_staged_finishes(coven_database::StagedDamage::Writes, 1)
            .await
            .unwrap();
    } else {
        ana.database().damage_next_staged_read(coven_database::StagedDamage::Record).await.unwrap();
    }
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&object).await.unwrap().is_some(), "the file stays");
    let operation = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-files")
        .expect("the failed deletion stays journaled")
        .id;
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .expect("the failure is reported");
    assert_eq!(
        pending.reason,
        coven_sync_base::PendingReason::Failed(coven_sync_base::LocalFailure::Database),
        "{finishing}: {pending:?}"
    );
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    assert!(ana.database().operation(operation).await.unwrap().is_none());
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_staged_snapshot_damaged_here_is_not_refused;
    a_snapshot_damaged_before_its_check_for_file_deletion_is_not_refused(false);
    a_snapshot_damaged_as_its_staging_checks_its_writes_is_not_refused(true);
}

/// The same damage, and removing the staging the failed check ends fails
/// too. That removal says nothing about the snapshot's bytes, so the check
/// is judged as it would be alone: the snapshot is not refused on its one
/// staging, and the record keeps both local failures (§19.1).
#[tokio::test]
async fn a_snapshot_damaged_here_is_not_refused_when_removing_its_staging_fails() {
    let (group, ana, object) = ana_with_an_unreferenced_stored_file().await;
    ana.database().damage_next_staged_read(coven_database::StagedDamage::Record).await.unwrap();
    ana.database().fail_next_staging_removal().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&object).await.unwrap().is_some(), "the file stays");
    let operation = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-files")
        .expect("the failed deletion stays journaled")
        .id;
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .expect("the failure is reported");
    let local = coven_sync_base::PendingReason::Failed(coven_sync_base::LocalFailure::Database);
    assert_eq!(
        pending.reason,
        coven_sync_base::PendingReason::Cleanup {
            operation: Box::new(local.clone()),
            cleanup: Box::new(local)
        },
        "{pending:?}"
    );
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// The snapshots a deletion decision reads are the ones announcements and
/// the floor name, read by their paths: no pass lists a snapshot folder to
/// find them (§17.10).
#[tokio::test]
async fn file_deletion_reads_the_snapshots_the_floor_names_and_lists_no_snapshot_folder() {
    use coven_storage::test_utils::MemoryRequest;
    let (group, ana, object) = ana_with_an_unreferenced_stored_file().await;
    let snapshots = coven_storage::ObjectPrefix::snapshots(group.store);
    let announced = {
        let session = ana.history.lock().await;
        let (_, announcement) = session.history().announcements.last_key_value().unwrap();
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap()
    };
    let before = ana.storage.request_trace().len();
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    let trace = ana.storage.request_trace().split_off(before);
    assert!(
        trace
            .iter()
            .any(|request| matches!(request, MemoryRequest::Read(path, _) if *path == announced)),
        "the announced snapshot is read: {trace:?}"
    );
    assert!(
        !trace.iter().any(|request| matches!(request, MemoryRequest::List(prefix)
            if prefix.as_str().starts_with(snapshots.as_str()))),
        "no snapshot folder is listed: {trace:?}"
    );
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// Removing a member lists the files folder of each of their devices, not
/// only the first: every device's unreferenced object goes (§17.10).
#[tokio::test]
async fn removing_a_member_lists_the_folder_of_each_of_their_devices() {
    use coven_foundation::id_source::ObjectId;
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    let laptop = group.laptop(&ben).await;
    ana.retention.pass().await.unwrap();
    let mut orphans = Vec::new();
    for (n, device) in [&ben, &laptop].into_iter().enumerate() {
        let orphan = ObjectPath::file(
            group.store,
            device.device,
            ObjectId(uuid::Uuid::from_u128(n as u128 + 100)),
        );
        group.storage.create(&orphan, b"never named").await.unwrap();
        orphans.push(orphan);
    }
    ana.operations
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    for orphan in &orphans {
        assert!(group.storage.status(orphan).await.unwrap().is_none(), "{orphan:?} stays");
    }
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ben, who cannot see Gifts' key yet, has announced a Gifts snapshot, so
/// Ana cannot prove nothing in it names her unreferenced file: the file
/// stays, her second pass makes no read of the snapshot, and once Ben adds
/// her to Gifts the next pass reads it and deletes the file (§17.10).
#[tokio::test]
async fn unreadable_evidence_keeps_a_file_and_an_unchanged_pass_reads_it_no_more() {
    use coven_storage::test_utils::MemoryRequest;
    let group = RetentionGroup::new();
    let devices = admitted_with_files(&group).await;
    let [ana, ben] = &devices;
    let object = stored_file_whose_row_was_deleted(&group, ana).await;
    // Ben reads Ana's deletion and publishes a write that read through it.
    ben.retention.pass().await.unwrap();
    insert(ben.database(), "note", "written after the deletion").await;
    ben.retention.pass().await.unwrap();
    let gifts = ben.operations.create_circle(&ben.ids, "Gifts").await.unwrap();
    let announced = ben.operations.snapshot(coven_merge::Audience::Circle(gifts)).await.unwrap();
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    let gifts_body = {
        let session = ana.history.lock().await;
        coven_sync_objects::snapshot_object::path(
            group.store,
            &session.history().announcements[&announced].snapshot,
        )
        .unwrap()
    };
    let reads = |ana: &RetentionDevice| {
        ana.storage
            .request_trace()
            .iter()
            .filter(
                |request| matches!(request, MemoryRequest::Read(path, _) if *path == gifts_body),
            )
            .count()
    };
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&object).await.unwrap().is_some(), "unreadable evidence keeps it");
    let operation = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-files")
        .expect("the waiting deletion stays journaled")
        .id;
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .expect("the wait is reported");
    assert!(
        matches!(pending.reason, coven_sync_base::PendingReason::KeyUnavailable { .. }),
        "{pending:?}"
    );
    let before = reads(ana);
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(reads(ana), before, "an unchanged pass reads the snapshot no more");

    // Ben adds Ana to Gifts with no pass since the clock moved: his next
    // pass announces a newer Gifts snapshot and writes a floor naming it,
    // past the addition Ana's reload of Gifts targets.
    ben.operations
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ana.identity.member() })
        .await
        .unwrap();
    for _ in 0..8 {
        ben.retention.pass().await.unwrap();
        ana.retention.pass().await.unwrap();
    }
    // Ana's reload of Gifts restarts what every other device must have
    // seen, so Ben writes again before the deletion is settled.
    insert(ben.database(), "later", "written after Ana joined Gifts").await;
    for _ in 0..3 {
        ben.retention.pass().await.unwrap();
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    assert!(ana.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    for device in &devices {
        device.files().close().await;
        device.database().close().await.unwrap();
    }
}

/// The provider sees random object names and ciphertext only: a file's key,
/// its content and chunk hashes and the path of the user's original appear
/// in no stored object, and the file's object is named by its random id
/// (§17.5).
#[tokio::test]
async fn stored_objects_never_hold_a_files_key_hashes_or_path() {
    use coven_crypto::ContentHasher;
    use coven_database::FilePlace;
    let group = RetentionGroup::new();
    let devices = admitted_with_files(&group).await;
    let [ana, ben] = &devices;
    let originals = tempfile::tempdir().unwrap();
    let path = originals.path().join("private-recording-title.flac");
    let bytes: Vec<u8> =
        (0..70_000u32).map(|n| (n.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    let prepared = coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
        .await
        .unwrap();
    let staged = ana
        .database()
        .write_as::<_, _, coven_database::DbError>(move |sql| {
            let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
            sql.execute("INSERT INTO files(id,file) VALUES('recording',?1)", [file])?;
            Ok(file)
        })
        .await
        .unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let file = ana.database().file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, content_hash, .. } = file.place() else {
        panic!("the upload stored the file");
    };
    let content_hash = content_hash.as_bytes().to_vec();
    let key_text = location.text().split_whitespace().last().unwrap().to_owned();
    let mut secrets: Vec<(&str, Vec<u8>)> = vec![
        ("the file key", key_text.clone().into_bytes()),
        ("the content hash", content_hash.clone()),
        (
            "the content hash in hex",
            content_hash.iter().map(|b| format!("{b:02x}")).collect::<String>().into_bytes(),
        ),
        ("the original's path", path.to_str().unwrap().as_bytes().to_vec()),
        ("the original's name", b"private-recording-title".to_vec()),
    ];
    if key_text.len() == 64 {
        if let Ok(raw) = (0..32)
            .map(|i| u8::from_str_radix(&key_text[2 * i..2 * i + 2], 16))
            .collect::<Result<Vec<u8>, _>>()
        {
            secrets.push(("the raw file key", raw));
        }
    }
    for chunk in bytes.chunks(64 * 1024) {
        let mut hasher = ContentHasher::new();
        hasher.update(chunk);
        secrets.push(("a chunk hash", hasher.finish().as_bytes().to_vec()));
    }
    let objects = group.storage.list(&coven_storage::ObjectPrefix::all(group.store)).await.unwrap();
    assert!(objects.len() > 3, "slots, a snapshot and the file are stored");
    let mut found_file = false;
    for object in objects {
        let stored = group.storage.read(&object.path).await.unwrap();
        for (what, secret) in &secrets {
            assert!(
                !stored.windows(secret.len()).any(|window| window == secret.as_slice()),
                "{:?} holds {what}",
                object.path
            );
        }
        if object.path == location.path(group.store) {
            found_file = true;
            assert_eq!(
                object.path.as_str().rsplit('/').next().unwrap(),
                location.object().0.to_string()
            );
        }
    }
    assert!(found_file);
    for device in &devices {
        device.files().close().await;
        device.database().close().await.unwrap();
    }
}

/// Deleting stored files waits for a snapshot that has not finished (§17.10):
/// its journal still owns references no row holds. Ana's snapshot fails on
/// its announcement, so the cleanup of gone devices' files is refused with
/// the snapshot's id, and once the snapshot finishes it runs.
#[tokio::test]
async fn deleting_stored_files_waits_for_an_unfinished_snapshot() {
    use coven_storage::{test_utils::Faults, StorageFailure};
    let group = RetentionGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let announcement = ObjectPath::slot(group.store, next.try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(announcement, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.operations.snapshot(coven_merge::Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let snapshot = ana.database().operations().await.unwrap()[0].id;
    let refused = ana.retention.clean_up_gone_devices_files().await;
    assert!(
        matches!(&refused, Err(coven_sync_base::SyncError::SnapshotPending(id)) if *id == snapshot),
        "{refused:?}"
    );
    ana.retention.retry_pending_operation(snapshot).await.unwrap();
    ana.retention.clean_up_gone_devices_files().await.unwrap();
    ana.database().close().await.unwrap();
}

/// Ana's first store snapshot names her recording's file. She deletes the
/// row and takes a second snapshot without it. Once her floor passes the
/// first, she forgets its announcement, and deleting its body fails, so the
/// body stays in storage. File deletion reads the snapshots of the
/// announcements she keeps: the second, not the first, so the file goes
/// (§16.8, §17.10).
#[tokio::test]
async fn file_deletion_reads_no_snapshot_whose_announcement_was_forgotten() {
    use coven_database::FilePlace;
    use coven_storage::{
        test_utils::{Faults, MemoryRequest},
        StorageFailure,
    };
    let group = RetentionGroup::new();
    let ana = file_device(&group, 1).await;
    group.create(&ana).await;
    let originals = tempfile::tempdir().unwrap();
    let recording = originals.path().join("recording");
    std::fs::write(&recording, b"sound").unwrap();
    let prepared =
        coven_database::prepare_user_file(&recording, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let staged = ana
        .database()
        .write_as::<_, _, coven_database::DbError>(move |sql| {
            let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
            sql.execute("INSERT INTO files(id,file) VALUES('recording',?1)", [file])?;
            Ok(file)
        })
        .await
        .unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    let file = ana.database().file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the file");
    };
    let object = location.path(group.store);
    ana.retention.pass().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let forgotten = announced_body(&group, &ana, announced).await;
    ana.database()
        .write(|sql| {
            sql.execute("DELETE FROM files", [])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let kept = announced_body(&group, &ana, announced).await;
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.storage
        .set_faults(Faults {
            delete_failures: [(forgotten.clone(), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    let before = ana.storage.request_trace().len();
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&forgotten).await.unwrap().is_some(), "its deletion failed");
    assert!(group.storage.status(&object).await.unwrap().is_none(), "the file is deleted");
    let trace = ana.storage.request_trace().split_off(before);
    let read = |path: &ObjectPath| {
        trace.iter().any(|request| matches!(request, MemoryRequest::Read(read, _) if read == path))
    };
    assert!(read(&kept), "the kept announcement's snapshot is read: {trace:?}");
    assert!(!read(&forgotten), "the forgotten one's is not: {trace:?}");
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// The path of the body the announcement at `slot` names.
async fn announced_body(
    group: &RetentionGroup,
    device: &RetentionDevice,
    slot: coven_merge::Slot,
) -> ObjectPath {
    let id = device.history.lock().await.history().announcements[&slot].snapshot.clone();
    coven_sync_objects::snapshot_object::path(group.store, &id).unwrap()
}
