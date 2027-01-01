use super::{files_runner, stored as location, Fixture, CHUNK};
use crate::files::file_status::{status, FileStatus, Local, Observed};
use crate::FileReadError;
use coven_database::{FileRef, Provenance};
use coven_format::file::FileHeader;
use coven_foundation::files::{FileLease, OriginalProblem};
use coven_foundation::id_source::DeviceId;
use coven_storage::{test_utils::MemoryRequest, Storage, StorageFailure};
use coven_sync_base::FileMissingReason;
use coven_sync_base::FileSourceFailure;
use serde_json::{json, Value};

/// A second device that received every write `a` made, including the one
/// storing its file.
async fn receiver(a: &Fixture, file: &FileRef) -> (Fixture, FileRef) {
    let b = Fixture::second_device(Provenance::AppProvided).await;
    b.files.set_storage(Some(a.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    for write in a.database.test_queued_writes().await.unwrap() {
        coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
    }
    let remote = b.database.file_ref(file.id()).await.unwrap();
    assert_eq!(&remote, file);
    (b, remote)
}

/// Closing the store ends a status call whose request storage never
/// answers (§17.7).
#[tokio::test]
async fn closing_the_store_ends_a_status_request_never_answered() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.attach("files", "photo", vec![1; CHUNK]).await;
    f.drain().await;
    let stored = f.database.file_ref(file.id()).await.unwrap();
    let (started, starting) = tokio::sync::oneshot::channel();
    let (_resume, held) = tokio::sync::oneshot::channel();
    f.storage.hold_next_request(started, held).await;
    let status = f.files.file_status(&stored);
    tokio::pin!(status);
    tokio::select! {
        status = &mut status => panic!("the status request was not held: {status:?}"),
        started = starting => started.unwrap(),
    }
    f.database.begin_close();
    let status = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, status)
        .await
        .expect("the status call ends");
    assert!(
        matches!(status, Err(FileReadError::Database(coven_database::DbError::StoreClosed))),
        "{status:?}"
    );
    f.close().await;
}

/// A file staged on this device only, with no upload, reads here from
/// coven's copy and is `DeviceOnly` with no storage request; another device
/// sees it on this one, can't read it, and nothing waits for it. No device
/// pins it (§17.3, §17.8).
#[tokio::test]
async fn a_file_staged_on_this_device_only_reads_here_and_nowhere_else() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let id = a
        .database
        .staged_write::<_, _, _, _, coven_database::DbError>(
            |batch| {
                Ok(batch.put_file(
                    "files",
                    b"kept here".to_vec(),
                    coven_database::Place::DeviceOnly,
                ))
            },
            |sql, file| {
                sql.execute("INSERT INTO files(id,file) VALUES('local',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let file = a.database.file_ref(id).await.unwrap();
    let coven_database::FilePlace::DeviceOnly { device } = file.place() else {
        panic!("a file staged on this device only is on this device only");
    };
    let before = a.storage.request_trace().len();
    assert_eq!(a.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), b"kept here");
    assert_eq!(a.files.file_status(&file).await.unwrap(), FileStatus::DeviceOnly { device });
    assert_eq!(a.storage.request_trace().len(), before);
    assert!(a.files.inner.database.uploads().await.unwrap().is_empty());
    let (b, remote) = receiver(&a, &file).await;
    assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::DeviceOnly { device });
    assert!(matches!(
        b.files.read_file(&remote, &FileLease::for_test().await).await,
        Err(FileReadError::DeviceOnly { device: d, .. }) if d == device
    ));
    for (files, file) in [(&a.files, &file), (&b.files, &remote)] {
        assert!(matches!(
            files.pin(std::slice::from_ref(file)).await,
            Err(FileReadError::DeviceOnly { .. })
        ));
    }
    assert!(b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    b.close().await;
    a.close().await;
}

/// Storage loses a file its record says it holds: status and reads say
/// missing, lost, whoever uploaded it, and a pin records it; nothing waits
/// for an upload (§17.6).
#[tokio::test]
async fn a_named_file_absent_from_storage_is_lost() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let file = a.uploaded("photo", vec![61; CHUNK + 9]).await;
    let (b, remote) = receiver(&a, &file).await;
    let device = location(&file).uploader();
    let path = a.path(&file);
    let stored = a.storage.read(&path).await.unwrap();
    a.storage.delete(&path).await.unwrap();
    assert_eq!(
        b.files.file_status(&remote).await.unwrap(),
        FileStatus::Missing { device, reason: FileMissingReason::Lost }
    );
    assert!(matches!(b.files.read_file(&remote, &FileLease::for_test().await).await,
        Err(FileReadError::Missing { device: d, .. }) if d == device));
    // The read's caller has the error; a pin's failure is the record.
    assert!(b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    assert!(matches!(b.files.pin(std::slice::from_ref(&remote)).await,
        Err(FileReadError::Missing { device: d, .. }) if d == device));
    assert_eq!(
        b.database
            .pending::<coven_sync_base::PendingRecord>()
            .await
            .unwrap()
            .into_iter()
            .map(|record| record.reason)
            .collect::<Vec<_>>(),
        [coven_sync_base::PendingReason::FileUnavailable(FileMissingReason::Lost)]
    );
    // A provider failure is an error, never proof of absence.
    a.storage.set_online(false);
    assert!(matches!(b.files.file_status(&remote).await,
        Err(FileReadError::Storage(error)) if error.failure() == StorageFailure::Network));
    a.storage.set_online(true);
    // The complete object is available again.
    a.storage.create(&path, &stored).await.unwrap();
    assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::Available);
    assert_eq!(
        b.files.read_file(&remote, &FileLease::for_test().await).await.unwrap(),
        vec![61; CHUNK + 9]
    );
    b.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    assert!(matches!(b.files.file_status(&remote).await, Err(FileReadError::NoStorage)));
    b.close().await;
    a.close().await;
}

/// The staging device's own uploading file is uploading, or missing with its
/// source failure, judged with no storage at all (§17.6).
#[tokio::test]
async fn an_uploading_file_is_judged_locally() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let file = f.original("photo", &[3; 40]).await;
    assert_eq!(f.files.file_status(&file).await.unwrap(), FileStatus::Uploading);
    std::fs::remove_file(f.root.path().join("photo")).unwrap();
    assert!(matches!(
        f.files.read_file(&file, &FileLease::for_test().await).await,
        Err(FileReadError::UserFileMissing { .. })
    ));
    assert_eq!(
        f.files.file_status(&file).await.unwrap(),
        FileStatus::Missing {
            device: f.location(&file).await.uploader(),
            reason: FileMissingReason::Source(FileSourceFailure::Missing)
        }
    );
    f.close().await;
}

/// A source failure is known on the uploading device alone: Ana's original
/// goes missing and her read fails, so her status names the source; Ben holds
/// the same record and sees only that it is on Ana's device, with nothing
/// recorded about it (§17.6, E8).
#[tokio::test]
async fn an_uploaders_source_failure_shows_on_it_alone() {
    let a = Fixture::new(Provenance::UserProvided).await;
    let b = Fixture::second_device(Provenance::UserProvided).await;
    a.files.stop_background_for_counts().await;
    a.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let file = a.original("photo", &[3; 40]).await;
    std::fs::remove_file(a.root.path().join("photo")).unwrap();
    assert!(matches!(
        a.files.read_file(&file, &FileLease::for_test().await).await,
        Err(FileReadError::UserFileMissing { .. })
    ));
    let device = a.location(&file).await.uploader();
    assert_eq!(
        a.files.file_status(&file).await.unwrap(),
        FileStatus::Missing {
            device,
            reason: FileMissingReason::Source(FileSourceFailure::Missing)
        }
    );
    for write in a.database.test_queued_writes().await.unwrap() {
        coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
    }
    let remote = b.database.file_ref(file.id()).await.unwrap();
    assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::DeviceOnly { device });
    assert!(b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    b.close().await;
    a.close().await;
}

#[tokio::test]
async fn an_object_of_the_wrong_size_at_the_fixed_path_is_damage_not_absence() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let file = a.uploaded("photo", vec![62; 40]).await;
    let (b, remote) = receiver(&a, &file).await;
    a.storage.delete(&a.path(&file)).await.unwrap();
    a.storage.create(&a.path(&file), b"truncated").await.unwrap();
    assert!(matches!(b.files.file_status(&remote).await, Err(FileReadError::Integrity { .. })));
    let read = b.files.read_file(&remote, &FileLease::for_test().await).await;
    assert!(matches!(read, Err(FileReadError::Integrity { .. })), "{read:?}");
    b.close().await;
    a.close().await;
}

/// A longer object holds every range the read asks for, but the reply reports
/// its complete size: the read is damage, as status says (§17.6).
#[tokio::test]
async fn a_longer_object_is_damage_to_status_and_reads() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let file = a.uploaded("photo", vec![64; CHUNK + 9]).await;
    let (b, remote) = receiver(&a, &file).await;
    let path = a.path(&file);
    let mut longer = a.storage.read(&path).await.unwrap();
    longer.push(0);
    a.storage.delete(&path).await.unwrap();
    a.storage.create(&path, &longer).await.unwrap();
    assert!(matches!(b.files.file_status(&remote).await, Err(FileReadError::Integrity { .. })));
    let read = b.files.read_file(&remote, &FileLease::for_test().await).await;
    assert!(matches!(read, Err(FileReadError::Integrity { .. })), "{read:?}");
    b.close().await;
    a.close().await;
}

#[tokio::test]
async fn an_authenticated_object_with_other_content_is_present_but_unreadable() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let file = a.uploaded("photo", vec![63; CHUNK]).await;
    let b = Fixture::second_device(Provenance::AppProvided).await;
    b.files.set_storage(Some(a.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    // B's record names the same object but expects different content.
    for mut write in a.database.test_queued_writes().await.unwrap() {
        for part in &mut write.parts {
            for row in &mut part.rows {
                if let coven_merge::Operation::Insert(columns)
                | coven_merge::Operation::Update(columns) = &mut row.change.operation
                {
                    // The completing write is the one storing the file.
                    if let Some(hash) = columns
                        .get_mut("hash")
                        .filter(|hash| hash.value != coven_format::value::Value::Null)
                    {
                        hash.value = coven_format::value::Value::Blob(vec![0; 32]);
                    }
                }
            }
        }
        coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
    }
    let remote = b.database.file_ref(file.id()).await.unwrap();
    assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::Available);
    assert!(matches!(
        b.files.read_file(&remote, &FileLease::for_test().await).await,
        Err(FileReadError::Integrity { .. })
    ));
    b.close().await;
    a.close().await;
}

fn failure_name(failure: FileSourceFailure) -> &'static str {
    match failure {
        FileSourceFailure::Missing => "missing",
        FileSourceFailure::Changed => "changed",
        FileSourceFailure::Integrity => "integrity",
    }
}

fn problem_name(problem: OriginalProblem) -> &'static str {
    match problem {
        OriginalProblem::Missing => "missing",
        OriginalProblem::Changed => "changed",
        OriginalProblem::PermissionDenied | OriginalProblem::Unreadable => "unreadable",
    }
}

fn status_json(result: Result<FileStatus, ()>) -> Value {
    match result {
        Err(()) => json!({"error": true}),
        Ok(FileStatus::Available) => json!("available"),
        Ok(FileStatus::Uploading) => json!("uploading"),
        Ok(FileStatus::DeviceOnly { device }) => json!({"deviceOnly": device.0}),
        Ok(FileStatus::Missing { device, reason }) => match reason {
            FileMissingReason::Lost => json!({"missing": device.0, "reason": "lost"}),
            FileMissingReason::Source(failure) => {
                json!({"missing": device.0, "reason": failure_name(failure)})
            }
            FileMissingReason::Original(problem) => {
                json!({"missing": device.0, "original": problem_name(problem)})
            }
        },
    }
}

fn status_result(result: Result<FileStatus, FileReadError>) -> Value {
    match result {
        Ok(status) => status_json(Ok(status)),
        Err(FileReadError::Integrity { .. }) => json!("integrity"),
        Err(FileReadError::Storage(error)) if error.failure() == StorageFailure::Network => {
            json!({"error": true})
        }
        Err(error) => panic!("unexpected status failure {error:?}"),
    }
}

fn read_result(result: Result<Vec<u8>, FileReadError>, original: &[u8]) -> Value {
    match result {
        Ok(bytes) => {
            assert_eq!(bytes, original);
            json!("ok")
        }
        Err(FileReadError::Missing { device, .. }) => {
            status_json(Ok(FileStatus::Missing { device, reason: FileMissingReason::Lost }))
        }
        Err(error) => status_result(Err(error)),
    }
}

/// One observation through the real status call and whole-file read on a
/// receiving device with nothing cached, with the ranges the read requested.
async fn observe(
    a: &Fixture,
    b: &Fixture,
    remote: &FileRef,
    original: &[u8],
) -> (Value, Value, Vec<Value>) {
    let id = remote.id();
    b.database.write(move |sql| sql.evict_file(id)).await.unwrap();
    let status = status_result(b.files.file_status(remote).await);
    let before = a.storage.request_trace().len();
    let read = read_result(b.files.read_file(remote, &FileLease::for_test().await).await, original);
    let path = a.path(remote);
    let ranges = a.storage.request_trace()[before..]
        .iter()
        .filter_map(|request| match request {
            MemoryRequest::Read(read, Some(range)) if *read == path => {
                Some(json!([range.start(), range.end()]))
            }
            _ => None,
        })
        .collect();
    (status, read, ranges)
}

/// ST `Files.status` over every observation and local fact, and, through the
/// real status call and read, `Files.status` and `Files.fetch` for absent,
/// failing, complete, longer and truncated objects at a named path.
#[tokio::test]
#[ignore = "requires COVEN_FILES_LEAN; lean_differential_test builds filesRunner"]
async fn st_differential_file_status() {
    let mut cases = Vec::new();
    let mut actual = Vec::new();
    for remote in
        ["present", "absent", "error", "originalMissing", "originalChanged", "originalUnreadable"]
    {
        let locals: [(bool, Option<FileSourceFailure>); 5] = [
            (false, None),
            (true, None),
            (true, Some(FileSourceFailure::Missing)),
            (true, Some(FileSourceFailure::Changed)),
            (true, Some(FileSourceFailure::Integrity)),
        ];
        for (pending, report) in locals {
            cases.push(json!({
                "status": true,
                "ref": {"uploader": 3, "id": 4, "key": 4},
                "size": 1,
                "remote": remote,
                "pending": pending,
                "report": report.map(failure_name),
            }));
            let observed = match remote {
                "present" => Ok(Observed::Present),
                "absent" => Ok(Observed::Absent),
                "originalMissing" => Ok(Observed::Original(OriginalProblem::Missing)),
                "originalChanged" => Ok(Observed::Original(OriginalProblem::Changed)),
                "originalUnreadable" => Ok(Observed::Original(OriginalProblem::Unreadable)),
                _ => Err(()),
            };
            let here: Local = pending.then_some(report);
            actual.push(status_json(status(DeviceId(3), || observed, here)));
        }
    }

    let a = Fixture::new(Provenance::AppProvided).await;
    let original = (0..CHUNK + 9).map(|i| (i % 249) as u8).collect::<Vec<_>>();
    let file = a.uploaded("photo", original.clone()).await;
    let (b, remote) = receiver(&a, &file).await;
    let device = location(&file).uploader();
    let size = FileHeader::new(file.size()).encrypted_size().unwrap();
    let mut case = |remote: &str, length: Option<u64>, ranges| {
        let mut case = json!({
            "status": true,
            "ref": {"uploader": device.0, "id": 1, "key": 1},
            "size": size,
            "remote": remote,
            "pending": false,
            "report": null,
            "read": ranges,
        });
        if let Some(length) = length {
            case["length"] = json!(length);
        }
        cases.push(case);
    };
    let mut record = |(status, read, ranges): (Value, Value, Vec<Value>)| {
        actual.push(json!({"status": status, "read": read}));
        ranges
    };
    let path = a.path(&file);
    let stored = a.storage.read(&path).await.unwrap();
    assert_eq!(stored.len() as u64, size);
    // Absent: lost by storage.
    a.storage.delete(&path).await.unwrap();
    let ranges = record(observe(&a, &b, &remote, &original).await);
    case("absent", None, ranges);
    a.storage.set_online(false);
    let ranges = record(observe(&a, &b, &remote, &original).await);
    a.storage.set_online(true);
    case("error", None, ranges);
    // Present: the complete object, then a longer one and truncated ones.
    a.storage.create(&path, &stored).await.unwrap();
    let mut longer = stored.clone();
    longer.extend_from_slice(&[0; 5]);
    for bytes in [stored.clone(), longer, stored[..stored.len() - 7].to_vec(), stored[..5].to_vec()]
    {
        a.storage.delete(&path).await.unwrap();
        a.storage.create(&path, &bytes).await.unwrap();
        let ranges = record(observe(&a, &b, &remote, &original).await);
        case("present", Some(bytes.len() as u64), ranges);
    }
    assert_eq!(actual, files_runner(&cases));
    b.close().await;
    a.close().await;
}

/// A file's status asks storage about the file's exact path and never lists a
/// folder (§20.5).
#[tokio::test]
async fn a_files_status_uses_exact_status_never_a_listing() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let file = a.uploaded("photo", vec![63; CHUNK + 9]).await;
    let (b, remote) = receiver(&a, &file).await;
    let before = a.storage.request_trace().len();
    assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::Available);
    let status = a.storage.request_trace().split_off(before);
    assert_eq!(status, [MemoryRequest::Status(a.path(&file))]);
    b.close().await;
    a.close().await;
}
