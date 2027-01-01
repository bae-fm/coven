use super::{files_runner, Fixture, CHUNK};
use crate::files::file_error::*;
use coven_database::{FileLocation, FileLocationKey, FilePlace, FileRef, Provenance};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::FileLease;
use coven_foundation::files::StoreDirAccess;
use coven_storage::{test_utils::Faults, Storage, UploadSession};

/// A meter for an attempt the test runs itself, outside the upload worker:
/// its attempt is already over, so it tells no one.
pub(super) fn unwatched(
    f: &Fixture,
    item: &coven_database::FileUpload,
) -> coven_database::TransferMeter {
    let progress =
        coven_database::TransferProgress { bytes_transferred: 0, bytes_total: item.bytes_total };
    f.files
        .inner
        .database
        .uploads_in_flight()
        .start(item.location.uploader(), item.location.object(), item.files.clone(), progress)
        .meter()
}

/// `resume` says whether a part was sent before the edit, and then whether its
/// session expired. A resumed part begins inside chunk zero. Even a change in
/// the part already sent must prevent re-encrypting that chunk with its old
/// nonce.
async fn a_same_size_edit_with_restored_mtime_sends_no_changed_chunk(
    provenance: Provenance,
    resume: Option<bool>,
) {
    let mut f = Fixture::new(provenance.clone()).await;
    let bytes = vec![41; CHUNK * 2];
    let file = match provenance {
        Provenance::UserProvided => f.original("changed-during-upload", &bytes).await,
        Provenance::AppProvided => f.attach("files", "changed-during-upload", bytes.clone()).await,
    };
    let owned = f.directory.area_path(coven_foundation::files::FileArea::AppProvided);
    // Each staging's folder, with the copies in it.
    let paths = std::fs::read_dir(&owned)
        .unwrap()
        .flat_map(|folder| std::fs::read_dir(folder.unwrap().path()).unwrap())
        .map(|p| p.unwrap().path())
        .collect::<Vec<_>>();
    let path = match provenance {
        Provenance::UserProvided => {
            assert!(paths.is_empty());
            f.root.path().join("changed-during-upload")
        }
        Provenance::AppProvided => {
            assert_eq!(paths.len(), 1);
            paths[0].clone()
        }
    };

    if resume.is_some() {
        f.storage.set_faults(Faults { lose_part_reply: true, ..Faults::none() }).await;
        let guard = f.files.inner.drain.lock().await;
        f.files.inner.set_paused(false);
        let item = f.files.inner.database.uploads().await.unwrap().remove(0);
        assert!(matches!(
            f.files.inner.upload(&item, unwatched(&f, &item)).await,
            Err(TransferError::File(FileReadError::Storage(_)))
        ));
        f.files.inner.set_paused(true);
        drop(guard);
        let item = f.files.inner.database.uploads().await.unwrap().remove(0);
        let mut session = UploadSession::decode(item.session.as_ref().unwrap().as_bytes()).unwrap();
        f.storage.resume_upload(&mut session).await.unwrap();
        assert_eq!(session.confirmed_bytes(), CHUNK as u64);
        f.reopen().await;
    }
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    f.storage.set_faults(Faults { expire_uploads: resume == Some(true), ..Faults::none() }).await;
    let before = f.storage.transferred().await.0;
    let before_requests = f.storage.request_count();
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let (started, starting) = tokio::sync::oneshot::channel();
    let (resume_request, held) = tokio::sync::oneshot::channel();
    f.storage.hold_next_request(started, held).await;
    let mut upload = Box::pin(f.files.inner.upload(&item, unwatched(&f, &item)));
    tokio::select! {
        result = &mut upload => panic!("upload ended before its first request: {result:?}"),
        result = tokio::time::timeout(HANG_GUARD, starting) => result.unwrap().unwrap(),
    }
    let mut changed = bytes.clone();
    changed[0] = 42;
    std::fs::write(&path, changed).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    resume_request.send(()).unwrap();
    let result = upload.await;
    f.files.inner.set_paused(true);
    drop(guard);
    match provenance {
        Provenance::UserProvided => assert!(
            matches!(result, Err(TransferError::File(FileReadError::UserFileChanged { .. }))),
            "{result:?}"
        ),
        Provenance::AppProvided => assert!(
            matches!(result, Err(TransferError::File(FileReadError::Integrity { .. }))),
            "{result:?}"
        ),
    }
    assert_eq!(f.storage.transferred().await.0, before);
    // Only begin/resume (and an expired session's restart) contacted storage.
    assert_eq!(
        f.storage.request_count() - before_requests,
        if resume == Some(true) { 2 } else { 1 }
    );
    assert_eq!(std::fs::read_dir(&owned).unwrap().count(), paths.len());
    assert_eq!(f.database.file_ref(file.id()).await.unwrap(), file);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_same_size_edit_with_restored_mtime_sends_no_changed_chunk;
    an_edit_before_a_user_files_upload_starts_sends_no_changed_chunk(
        Provenance::UserProvided,
        None
    );
    an_edit_before_a_user_files_upload_resumes_sends_no_changed_chunk(
        Provenance::UserProvided,
        Some(false)
    );
    an_edit_before_a_user_files_expired_upload_restarts_sends_no_changed_chunk(
        Provenance::UserProvided,
        Some(true)
    );
    an_edit_before_an_app_files_upload_starts_sends_no_changed_chunk(Provenance::AppProvided, None);
    an_edit_before_an_app_files_upload_resumes_sends_no_changed_chunk(
        Provenance::AppProvided,
        Some(false)
    );
    an_edit_before_an_app_files_expired_upload_restarts_sends_no_changed_chunk(
        Provenance::AppProvided,
        Some(true)
    );
}

/// An original unchanged since its import moves to the cloud: its upload
/// sends the bytes the import read, checked against the import's hashes,
/// and the file switches to its stored bytes, which read back as the
/// import read them.
#[tokio::test]
async fn an_unedited_move_stores_the_bytes_its_import_read() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let path = f.root.path().join("track");
    let imported: Vec<u8> = (0..CHUNK * 2 + 9).map(|i| (i % 253) as u8).collect();
    std::fs::write(&path, &imported).unwrap();
    let file = f.device_only_original("track", &path).await;
    f.database
        .write(move |sql| sql.move_to_cloud(vec![coven_database::MoveFile::User(file)]))
        .await
        .unwrap();
    let [upload] = f.files.inner.database.uploads().await.unwrap().try_into().unwrap();
    let mut hasher = coven_crypto::ContentHasher::new();
    hasher.update(&imported);
    assert_eq!(upload.content_hash, hasher.finish());
    f.set_uploads_paused(false).await;
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.move_reasons().await.is_empty());
    let stored = f.database.file_ref(file).await.unwrap();
    assert!(matches!(stored.place(), FilePlace::Cloud { .. }), "{stored:?}");
    // Reads on this device now use storage, never the original.
    std::fs::remove_file(&path).unwrap();
    assert_eq!(f.files.read_file(&stored, &FileLease::for_test().await).await.unwrap(), imported);
    f.close().await;
}

#[tokio::test]
async fn an_upload_reader_retains_the_store_after_its_database_closes() {
    let f = Fixture::new(Provenance::AppProvided).await;
    f.attach("files", "held", vec![45; CHUNK * 2]).await;

    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let (started, starting) = tokio::sync::oneshot::channel();
    let (_resume, held) = tokio::sync::oneshot::channel::<()>();
    f.storage.hold_next_request(started, held).await;
    let mut upload = Box::pin(f.files.inner.upload(&item, unwatched(&f, &item)));
    tokio::select! {
        result = &mut upload => panic!("upload finished before its storage request: {result:?}"),
        result = tokio::time::timeout(HANG_GUARD, starting) => result.unwrap().unwrap(),
    }
    f.database.close().await.unwrap();
    assert!(matches!(
        f.directory.lock_for_deletion(),
        Err(coven_foundation::files::StoreLockError::AlreadyOpen(_))
    ));
    drop(upload);
    f.files.close().await;
    f.directory.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
}

/// Upload a file of four chunks, a user's original or a copy coven owns, in
/// requests of at most one chunk: the record changes once storage has it.
async fn a_bounded_upload_publishes_after_storage(provenance: Provenance) {
    let original = matches!(provenance, Provenance::UserProvided);
    let f = Fixture::new(provenance).await;
    let bytes = (0..CHUNK * 3 + 19).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let attached = if original {
        f.original("large", &bytes).await
    } else {
        f.attach("files", "large", bytes.clone()).await
    };
    assert!(f.queued(&attached).await);
    assert!(f
        .storage
        .list(&coven_storage::ObjectPrefix::files(f.directory.id()))
        .await
        .unwrap()
        .is_empty());
    f.drain().await;
    let uploaded = f.database.file_ref(attached.id()).await.unwrap();
    assert!(matches!(uploaded.place(), FilePlace::Cloud { .. }));
    assert!(!f.queued(&uploaded).await);
    // The stored object is at the path the staging write fixed.
    assert!(f.storage.read(&f.path(&uploaded)).await.is_ok());
    let (sent, largest) = f.storage.transferred().await;
    assert!(sent > bytes.len() as u64);
    assert!(largest <= CHUNK);
    assert_eq!(f.files.read_file(&uploaded, &FileLease::for_test().await).await.unwrap(), bytes);
    f.close().await;
}

#[tokio::test]
async fn a_bounded_upload_from_an_original_publishes_after_storage() {
    a_bounded_upload_publishes_after_storage(Provenance::UserProvided).await;
}

#[tokio::test]
async fn a_bounded_upload_from_an_owned_copy_publishes_after_storage() {
    a_bounded_upload_publishes_after_storage(Provenance::AppProvided).await;
}

/// An original rewritten with its size and modification time restored still
/// opens, and a local read returns what's on disk. Its upload checks each
/// chunk against the hash recorded at attachment and sends none of it (§17.9).
#[tokio::test]
async fn a_reopened_upload_refuses_a_changed_original_without_a_copy() {
    let mut f = Fixture::new(Provenance::UserProvided).await;
    let bytes = vec![93; CHUNK * 3 + 18];
    let file = f.original("recording", &bytes).await;

    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    assert_eq!(item.files, [file.id()]);
    assert_eq!(f.storage.request_count(), 0);
    assert_eq!(
        std::fs::read_dir(f.directory.area_path(coven_foundation::files::FileArea::AppProvided))
            .unwrap()
            .count(),
        0
    );
    let path = f.root.path().join("recording");
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, vec![94; bytes.len()]).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    f.reopen().await;
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        [94; CHUNK * 3 + 18]
    );
    f.set_uploads_paused(false).await;
    f.files.inner.drain_uploads().await.unwrap();
    // The changed original fails its move: nothing was sent, and the file
    // stays on this device only.
    assert_eq!(
        f.move_reasons().await,
        [coven_sync_base::PendingReason::Original {
            path: path.clone(),
            failure: coven_sync_base::FileSourceFailure::Changed
        }]
    );
    assert_eq!(f.storage.transferred().await.0, 0);
    assert_eq!(f.database.file_ref(file.id()).await.unwrap(), file);
    f.close().await;
}

async fn a_recorded_session_sends_the_same_encrypted_bytes(expire: bool) {
    let mut f = Fixture::new(Provenance::AppProvided).await;
    let file = f.attach("files", "recording", vec![94; CHUNK * 5 + 18]).await;

    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    f.storage.set_faults(Faults { lose_part_reply: true, ..Faults::none() }).await;
    // Hold the drain lock so the commit-driven worker cannot consume this
    // item, or reset the pause it reads from the database meanwhile.
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    assert!(matches!(
        f.files.inner.upload(&item, unwatched(&f, &item)).await,
        Err(TransferError::File(FileReadError::Storage(_)))
    ));
    f.files.inner.set_paused(true);
    drop(guard);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let session = UploadSession::decode(item.session.as_ref().unwrap().as_bytes()).unwrap();
    assert_eq!(session.confirmed_bytes(), 0);
    let coven_format::file_reference::FileReference { object, key, .. } =
        item.location.reference().unwrap();
    let expected_size = 11 + (CHUNK * 5 + 18) as u64 + 6 * 16;
    f.reopen().await;
    f.storage.set_faults(Faults { expire_uploads: expire, ..Faults::none() }).await;
    let before = f.storage.transferred().await.0;
    f.drain().await;
    let after = f.storage.transferred().await.0;
    assert_eq!(after - before, expected_size - if expire { 0 } else { CHUNK as u64 });
    let uploaded = f.database.file_ref(file.id()).await.unwrap();
    // The stored file is at the location its upload fixed, under its key.
    let location = super::stored(&uploaded);
    assert_eq!(location, &item.location);
    let reference = location.reference().unwrap();
    assert_eq!(reference.object, object);
    assert_eq!(reference.key.to_secret_bytes().as_bytes(), key.to_secret_bytes().as_bytes());
    let encrypted = f.storage.read(&location.path(f.directory.id())).await.unwrap();
    assert_eq!(encrypted.len() as u64, expected_size);
    assert_eq!(
        f.files.read_file(&uploaded, &FileLease::for_test().await).await.unwrap(),
        vec![94; CHUNK * 5 + 18]
    );
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_recorded_session_sends_the_same_encrypted_bytes;
    a_recorded_session_continues_with_the_same_encrypted_bytes(false);
    an_expired_session_restarts_with_the_same_encrypted_bytes(true);
}

#[tokio::test]
async fn lost_completion_reply_resumes_the_published_object() {
    let mut f = Fixture::new(Provenance::AppProvided).await;
    let file = f.attach("files", "one", vec![43; CHUNK * 2]).await;

    f.storage.set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    assert!(f.files.inner.upload(&item, unwatched(&f, &item)).await.is_err());
    f.files.inner.set_paused(true);
    drop(guard);
    assert_eq!(f.database.file_ref(file.id()).await.unwrap(), file);
    assert_eq!(
        f.storage.list(&coven_storage::ObjectPrefix::files(f.directory.id())).await.unwrap().len(),
        1
    );
    f.reopen().await;
    let before = f.storage.transferred().await;
    f.drain().await;
    assert_eq!(before, f.storage.transferred().await);
    let stored = f.database.file_ref(file.id()).await.unwrap();
    assert!(matches!(stored.place(), FilePlace::Cloud { .. }));
    assert!(!f.queued(&stored).await);
    f.close().await;
}

/// Ana stages A, then points the row at B while A's bytes are in flight.
/// Nothing references A then, so that write deletes A's record. A's upload
/// completes with no file left to store, and changes nothing (§17.2).
/// Returns where A's bytes went, and B.
pub(super) async fn retargeted_upload(f: &Fixture) -> (FileLocation, FileRef) {
    let old = f.attach("files", "old", vec![33; 19]).await;
    let (started, receiving) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    f.storage
        .hold_next_creation(coven_storage::ObjectPrefix::files(f.directory.id()), started, resume)
        .await;
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    assert_eq!(item.files, [old.id()]);
    let mut uploading = Box::pin(f.files.inner.upload(&item, unwatched(f, &item)));
    tokio::select! {
        result = &mut uploading => panic!("upload ended before publication: {result:?}"),
        result = receiving => result.unwrap(),
    }
    let new = f.attach("files", "old", vec![34; 19]).await;
    assert_ne!(new.id(), old.id());
    assert!(matches!(
        f.database.file_ref(old.id()).await,
        Err(coven_database::DbError::FileAbsent { .. })
    ));
    let writes = f.database.test_queued_writes().await.unwrap().len();
    release.send(()).unwrap();
    assert_eq!(uploading.await.unwrap(), crate::files::file_upload::Attempted::Retired);
    f.files.inner.set_paused(true);
    drop(guard);
    assert_eq!(f.database.file_ref(new.id()).await.unwrap(), new);
    assert_eq!(f.database.test_queued_writes().await.unwrap().len(), writes);
    let queue = f.files.inner.database.uploads().await.unwrap();
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].files, [new.id()]);
    (item.location, new)
}

/// The row is retargeted, then deleted, before any attempt starts: each
/// write deletes the record nothing references any more, and the worker
/// retires both uploads without sending a byte (§17.2, §17.9).
async fn an_upload_no_file_waits_for_is_retired_unsent(provenance: Provenance) {
    let f = Fixture::new(provenance.clone()).await;
    let old = match provenance {
        Provenance::AppProvided => f.attach("files", "old", vec![36; CHUNK + 3]).await,
        Provenance::UserProvided => f.original("old", &vec![36; CHUNK + 3]).await,
    };
    let mut locations = vec![f.location(&old).await];
    let new = match provenance {
        Provenance::AppProvided => f.attach("files", "old", vec![37; 5]).await,
        Provenance::UserProvided => {
            let path = f.root.path().join("new");
            std::fs::write(&path, [37; 5]).unwrap();
            let prepared =
                coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
                    .await
                    .unwrap();
            let file = f
                .database
                .staged_write::<_, _, _, _, coven_database::DbError>(
                    move |batch| {
                        Ok(batch.put_user_file("files", prepared, coven_database::Place::Cloud))
                    },
                    move |sql, file| {
                        sql.execute("UPDATE files SET file=?1 WHERE id='old'", [file])?;
                        Ok(file)
                    },
                )
                .await
                .unwrap();
            f.database.file_ref(file).await.unwrap()
        }
    };
    locations.push(f.location(&new).await);
    f.database
        .write(|sql| {
            sql.execute("DELETE FROM files", [])?;
            Ok(())
        })
        .await
        .unwrap();
    for file in [&old, &new] {
        assert!(matches!(
            f.database.file_ref(file.id()).await,
            Err(coven_database::DbError::FileAbsent { .. })
        ));
    }
    let requests = f.storage.request_count();
    f.drain().await;
    assert_eq!(f.storage.request_count(), requests);
    assert!(f.files.inner.database.all_uploads().await.unwrap().is_empty());
    for location in &locations {
        let path = location.path(f.directory.id());
        assert!(f.storage.status(&path).await.unwrap().is_none());
    }
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_upload_no_file_waits_for_is_retired_unsent;
    an_app_files_upload_no_file_waits_for_is_retired_unsent(Provenance::AppProvided);
    a_user_files_upload_no_file_waits_for_is_retired_unsent(Provenance::UserProvided);
}

#[tokio::test]
async fn completing_a_replaced_files_upload_cannot_restore_it() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let (old, new) = retargeted_upload(&f).await;
    // A's bytes are stored at their own fixed path; B still waits here.
    let objects =
        f.storage.list(&coven_storage::ObjectPrefix::files(f.directory.id())).await.unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].path, old.path(f.directory.id()));
    assert_eq!(f.files.read_file(&new, &FileLease::for_test().await).await.unwrap(), vec![34; 19]);
    f.close().await;
}

#[tokio::test]
async fn deleting_a_row_during_its_upload_is_not_undone_by_completion() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.attach("files", "gone", vec![35; 19]).await;
    let (started, receiving) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    f.storage
        .hold_next_creation(coven_storage::ObjectPrefix::files(f.directory.id()), started, resume)
        .await;
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let path = item.location.path(f.directory.id());
    let mut uploading = Box::pin(f.files.inner.upload(&item, unwatched(&f, &item)));
    tokio::select! {
        result = &mut uploading => panic!("upload ended before publication: {result:?}"),
        result = receiving => result.unwrap(),
    }
    f.database
        .write(|sql| {
            sql.execute("DELETE FROM files WHERE id='gone'", [])?;
            Ok(())
        })
        .await
        .unwrap();
    let writes = f.database.test_queued_writes().await.unwrap().len();
    release.send(()).unwrap();
    assert_eq!(uploading.await.unwrap(), crate::files::file_upload::Attempted::Retired);
    f.files.inner.set_paused(true);
    drop(guard);
    assert!(matches!(
        f.database.file_ref(file.id()).await,
        Err(coven_database::DbError::FileAbsent { .. })
    ));
    assert_eq!(f.database.test_queued_writes().await.unwrap().len(), writes);
    assert!(f.files.inner.database.uploads().await.unwrap().is_empty());
    // The bytes stay until the delete is published, then go under §17.10.
    assert!(f.storage.read(&path).await.is_ok());
    f.close().await;
}

#[tokio::test]
async fn attaching_starts_upload_after_commit_and_checks_changed_originals() {
    let f = Fixture::new(Provenance::AppProvided).await;
    f.set_uploads_paused(false).await;
    f.attach("files", "one", vec![14; CHUNK]).await;
    let mut uploads = f.subscribe_queue();
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let queue = uploads.next_inline().await.expect("the live query answers");
            if queue.unwrap().files.is_empty() {
                break;
            }
        }
    })
    .await
    .unwrap();
    f.close().await;
    let f = Fixture::new(Provenance::UserProvided).await;
    f.original("changed", b"original").await;

    std::fs::write(f.root.path().join("changed"), b"replacement").unwrap();
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    assert!(matches!(
        f.files.inner.upload(&item, unwatched(&f, &item)).await,
        Err(TransferError::File(FileReadError::UserFileChanged { .. }))
    ));
    assert_eq!(f.storage.request_count(), 0);
    f.close().await;
}

/// ST `Files`: staging, row deletion and settled uploads leave the
/// references, records, queue and write count that `Files.stage`,
/// `Files.change` and `Files.finish` describe.
mod differential {
    use super::{files_runner, unwatched, Fixture};
    use crate::files::file_error::*;
    use coven_database::{FileLocation, FilePlace, FileRef, Provenance};
    use coven_foundation::id_source::FileId;
    use coven_storage::{ObjectPrefix, Storage, StorageFailure};
    use serde_json::{json, Value};

    fn attach(row: u64, file: u64) -> Value {
        json!({"op": "attach", "row": row, "file": file})
    }
    fn begin(file: u64) -> Value {
        json!({"op": "begin", "file": file})
    }
    fn delete(row: u64) -> Value {
        json!({"op": "delete", "row": row})
    }
    fn finish(file: u64, remote: &str) -> Value {
        json!({"op": "finish", "file": file, "remote": remote})
    }

    /// The model's location for the n-th staged file's upload: one uploader,
    /// fresh id and key.
    fn reference(file: u64) -> Value {
        json!({"uploader": 1, "id": file, "key": file})
    }

    fn bytes(file: u64) -> Vec<u8> {
        vec![file as u8; 19]
    }

    /// Events in the runner's input shape; Rust-only fields are rewritten.
    fn model(events: &[Value]) -> Value {
        let events: Vec<Value> = events
            .iter()
            .map(|event| match event["op"].as_str().unwrap() {
                "attach" => {
                    let file = event["file"].as_u64().unwrap();
                    json!({"op": "attach", "row": event["row"], "file": file,
                       "ref": reference(file), "size": bytes(file).len(), "hash": file})
                }
                "begin" => json!({"op": "begin"}),
                "delete" => event.clone(),
                "finish" => {
                    json!({"op": "finish", "ref": reference(event["file"].as_u64().unwrap()),
                               "remote": event["remote"]})
                }
                op => panic!("unknown event {op}"),
            })
            .collect();
        json!({ "events": events })
    }

    /// The staged file's number, by its id.
    fn file_number(attached: &[FileRef], file: FileId) -> u64 {
        let index = attached
            .iter()
            .position(|known| known.id() == file)
            .expect("every referenced and recorded file comes from a staging write");
        index as u64 + 1
    }

    /// The staged file's number, by its upload's location.
    fn location_number(locations: &[FileLocation], location: &FileLocation) -> u64 {
        let index = locations
            .iter()
            .position(|known| known == location)
            .expect("every upload comes from a staging write");
        index as u64 + 1
    }

    /// Run the events against the real database, queue and upload attempt.
    async fn actual(events: &[Value]) -> Value {
        let f = Fixture::new(Provenance::AppProvided).await;
        // Hold the worker away from the queue; each finish is one attempt.
        let guard = f.files.inner.drain.lock().await;
        f.files.inner.set_paused(false);
        let mut attached: Vec<FileRef> = Vec::new();
        let mut locations: Vec<FileLocation> = Vec::new();
        let mut rows: Vec<u64> = Vec::new();
        let mut held = None;
        let mut finishes = Vec::new();
        let mut deletes = Vec::new();
        let upload = |location: FileLocation| {
            let f = &f;
            async move {
                f.files
                    .inner
                    .database
                    .all_uploads()
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|upload| upload.location == location)
                    .unwrap()
            }
        };
        for event in events {
            let file = event["file"].as_u64();
            match event["op"].as_str().unwrap() {
                "attach" => {
                    let row = event["row"].as_u64().unwrap();
                    let file = file.unwrap();
                    let staged = f.attach("files", &format!("r{row}"), bytes(file)).await;
                    locations.push(f.location(&staged).await);
                    attached.push(staged);
                    assert_eq!(attached.len() as u64, file);
                    if !rows.contains(&row) {
                        rows.push(row);
                    }
                }
                "delete" => {
                    let row = format!("r{}", event["row"].as_u64().unwrap());
                    let writes = f.database.test_queued_writes().await.unwrap().len();
                    f.database
                        .write(move |sql| {
                            sql.execute("DELETE FROM files WHERE id=?1", [row])?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                    let changed = f.database.test_queued_writes().await.unwrap().len() != writes;
                    deletes.push(json!({ "writes_changed": changed }));
                }
                "begin" => {
                    // The attempt opens and checks its source, then waits at the
                    // provider while later events change the row.
                    let item = upload(locations[file.unwrap() as usize - 1].clone()).await;
                    let (started, receiving) = tokio::sync::oneshot::channel();
                    let (release, resume) = tokio::sync::oneshot::channel();
                    f.storage
                        .hold_next_creation(ObjectPrefix::files(f.directory.id()), started, resume)
                        .await;
                    let inner = f.files.inner.clone();
                    let meter = unwatched(&f, &item);
                    let task = tokio::spawn(async move { inner.upload(&item, meter).await });
                    receiving.await.unwrap();
                    held = Some((file.unwrap(), task, release));
                }
                "finish" => {
                    let location = locations[file.unwrap() as usize - 1].clone();
                    match event["remote"].as_str().unwrap() {
                        "stored" => {}
                        "error" => f.storage.set_online(false),
                        "other" => {
                            let path = location.path(f.directory.id());
                            f.storage.create(&path, b"other").await.unwrap();
                        }
                        remote => panic!("no Rust provider state for {remote}"),
                    }
                    let writes = f.database.test_queued_writes().await.unwrap().len();
                    let result = match held.take() {
                        Some((begun, task, release)) => {
                            assert_eq!(Some(begun), file);
                            release.send(()).unwrap();
                            task.await.unwrap()
                        }
                        None => {
                            let item = upload(location).await;
                            f.files.inner.upload(&item, unwatched(&f, &item)).await
                        }
                    };
                    f.storage.set_online(true);
                    // The model settles on what storage holds: the bytes are
                    // stored whether or not a file still waited for them.
                    let settlement = match &result {
                        Ok(
                            crate::files::file_upload::Attempted::Stored
                            | crate::files::file_upload::Attempted::Retired,
                        ) => "stored",
                        Err(TransferError::File(FileReadError::Storage(error)))
                            if error.failure() == StorageFailure::Network =>
                        {
                            "pending"
                        }
                        Err(TransferError::Refused(coven_sync_base::Refusal::WrongIdentity {
                            ..
                        })) => "refused",
                        other => panic!("unexpected attempt result {other:?}"),
                    };
                    let changed = f.database.test_queued_writes().await.unwrap().len() != writes;
                    finishes.push(json!({"settlement": settlement, "writes_changed": changed}));
                }
                op => panic!("unknown event {op}"),
            }
        }
        // The file each row references.
        let mut row_files = Vec::new();
        for row in rows {
            let id = format!("r{row}");
            let named = f
                .database
                .read(move |sql| {
                    Ok::<_, coven_database::DbError>(sql.query(
                        "SELECT file FROM files WHERE id=?1",
                        [id],
                        |r| r.get::<_, Option<FileId>>(0),
                    )?)
                })
                .await
                .unwrap()
                .pop()
                .flatten();
            let file = match named {
                Some(file) => json!(file_number(&attached, file)),
                None => Value::Null,
            };
            row_files.push(json!({"row": row, "file": file}));
        }
        // Every record this device has, with where its bytes are stored.
        let mut records = Vec::new();
        for staged in &attached {
            match f.database.file_ref(staged.id()).await {
                Ok(current) => {
                    let stored = match current.place() {
                        FilePlace::Cloud { location, .. } => {
                            reference(location_number(&locations, location))
                        }
                        FilePlace::DeviceOnly { .. } => Value::Null,
                    };
                    records.push(json!({
                        "file": file_number(&attached, staged.id()),
                        "ref": stored,
                    }));
                }
                Err(coven_database::DbError::FileAbsent { .. }) => {}
                Err(error) => panic!("reading a record failed: {error}"),
            }
        }
        let queue: Vec<Value> = f
            .files
            .inner
            .database
            .all_uploads()
            .await
            .unwrap()
            .iter()
            .map(|upload| reference(location_number(&locations, &upload.location)))
            .collect();
        f.files.inner.set_paused(true);
        drop(guard);
        f.close().await;
        json!({"finishes": finishes, "deletes": deletes, "rows": row_files,
               "records": records, "queue": queue})
    }

    /// The model keeps its queue newest first; the order carries no
    /// meaning.
    fn sorted_queue(mut result: Value) -> Value {
        let queue = result["queue"].as_array_mut().unwrap();
        queue.sort_by_key(|reference| reference["id"].as_u64());
        result
    }

    #[tokio::test]
    #[ignore = "requires COVEN_FILES_LEAN; lean_differential_test builds filesRunner"]
    async fn st_differential_files() {
        let cases = [
            vec![attach(1, 1), finish(1, "stored")],
            vec![attach(1, 1), finish(1, "error"), finish(1, "stored")],
            // Restaged, then deleted, while the first file's bytes are in flight.
            vec![attach(1, 1), begin(1), attach(1, 2), finish(1, "stored"), finish(2, "stored")],
            vec![attach(1, 1), begin(1), delete(1), finish(1, "stored")],
            // The queue keeps its own source facts, so the row may change
            // before an attempt opens them; an upload no file waits for any
            // more still settles.
            vec![attach(1, 1), attach(1, 2), delete(1), finish(2, "stored"), finish(1, "stored")],
            vec![
                attach(1, 1),
                attach(2, 2),
                finish(2, "stored"),
                begin(1),
                attach(2, 3),
                finish(1, "stored"),
            ],
            // A deleted row's upload survives a failed attempt and settles later.
            vec![attach(1, 1), delete(1), finish(1, "error"), finish(1, "stored")],
            // Deleting another row while one uploads touches neither upload.
            vec![
                attach(1, 1),
                attach(2, 2),
                begin(1),
                delete(2),
                finish(1, "stored"),
                finish(2, "stored"),
            ],
            // The row is deleted and staged again while its first file uploads:
            // each settlement retires only its own upload.
            vec![
                attach(1, 1),
                begin(1),
                delete(1),
                attach(1, 2),
                finish(1, "stored"),
                finish(2, "error"),
                finish(2, "stored"),
            ],
            // Different bytes at the fixed path never count as stored.
            vec![attach(1, 1), attach(2, 2), finish(2, "stored"), finish(1, "other")],
        ];
        let inputs: Vec<Value> = cases.iter().map(|events| model(events)).collect();
        let expected: Vec<Value> = files_runner(&inputs).into_iter().map(sorted_queue).collect();
        let mut results = Vec::new();
        for events in &cases {
            results.push(sorted_queue(actual(events).await));
        }
        assert_eq!(results, expected);
    }
}

/// The upload takes its place before it opens its original. While the
/// budget has none to give, the upload waits and no file is open; when one
/// comes back, the upload runs.
#[tokio::test]
async fn an_upload_waits_for_a_place_before_it_opens_its_original() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.original("waits", &[1; 100]).await;
    let budget = f.files.inner.files.clone();
    let watch = budget.watch();
    let everything = budget.lease(budget.size()).await.unwrap();
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let meter = unwatched(&f, &item);
    let waited = watch.lease_waits_from_now(1);
    let upload = tokio::spawn({
        let inner = f.files.inner.clone();
        async move { inner.upload(&item, meter).await }
    });
    coven_foundation::clock::within(waited).await.unwrap();
    assert!(!upload.is_finished());
    coven_foundation::files::assert_no_open_files_under(&f.root.path().join("waits"));
    drop(everything);
    let attempted =
        coven_foundation::clock::within(upload).await.unwrap().unwrap().expect("the upload runs");
    assert_eq!(attempted, crate::files::file_upload::Attempted::Stored);
    f.files.inner.set_paused(true);
    drop(guard);
    assert_eq!(watch.holding(), 0);
    f.close().await;
}

/// The upload holds one place from the opening of its original until it
/// ends, and gives it back when it ends.
#[tokio::test]
async fn an_upload_holds_one_place_while_it_sends() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.original("holds", &[2; 100]).await;
    let budget = f.files.inner.files.clone();
    let watch = budget.watch();
    let guard = f.files.inner.drain.lock().await;
    f.files.inner.set_paused(false);
    let item = f.files.inner.database.uploads().await.unwrap().remove(0);
    let meter = unwatched(&f, &item);
    let (started, starting) = tokio::sync::oneshot::channel();
    let (resume_request, held) = tokio::sync::oneshot::channel();
    f.storage.hold_next_request(started, held).await;
    let upload = tokio::spawn({
        let inner = f.files.inner.clone();
        async move { inner.upload(&item, meter).await }
    });
    tokio::time::timeout(HANG_GUARD, starting).await.unwrap().unwrap();
    assert_eq!(watch.holding(), 1);
    assert_eq!(watch.leased(), 1);
    resume_request.send(()).unwrap();
    coven_foundation::clock::within(upload).await.unwrap().unwrap().unwrap();
    f.files.inner.set_paused(true);
    drop(guard);
    assert_eq!((watch.holding(), watch.most_holding(), watch.leased()), (0, 1, 0));
    f.close().await;
}

/// On the computer that keeps a store, the object that coven makes from an
/// original is byte for byte the one that an upload of the same original
/// stored under the same key and path, whole and by ranges (§20.3).
async fn a_described_original_gives_the_uploaded_object(length: usize) {
    let f = Fixture::new(Provenance::UserProvided).await;
    let bytes: Vec<u8> = (0..length).map(|at| (at / 1000) as u8 ^ at as u8).collect();
    let original = f.root.path().join("track");
    std::fs::write(&original, &bytes).unwrap();
    let prepared =
        coven_database::prepare_user_file(&original, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    let file = f.original_at("track", &original).await;
    f.drain().await;
    let file = f.database.file_ref(file.id()).await.unwrap();
    let path = f.path(&file);
    let uploaded = f.storage.read(&path).await.unwrap();
    let size = uploaded.len() as u64;

    let folder = f.database.kept_storage().unwrap();
    folder.create().unwrap();
    let described = coven_kept_objects::NewObject::new(
        path.clone(),
        f.location(&file).await.reference().unwrap().key,
        prepared.hashes.chunks().to_vec(),
        coven_kept_objects::NewObjectSource::Original(prepared.original),
    );
    let damaged =
        coven_kept_objects::make_objects(&folder, &f.clock, f.ids.as_ref(), &[described]).unwrap();
    assert!(damaged.is_empty());
    let objects = coven_kept_objects::KeptObjects::new(
        folder,
        coven_foundation::files::FileBudget::for_test(),
    );
    let object = std::sync::Arc::new(objects.open(&path).await.unwrap().unwrap());
    assert!(object.original().is_some());
    assert_eq!(object.size(), size);
    // The whole, and ranges that start and end in the header, inside a chunk,
    // and at the edges of one.
    let edge = (11 + CHUNK + 16) as u64;
    for (start, end) in
        [(0, size), (0, 5), (3, 12), (12, 40), (edge - 1, edge + 1), (edge, size), (edge + 9, size)]
    {
        let end = end.min(size);
        let mut served = Vec::new();
        while start + (served.len() as u64) < end {
            served.extend(objects.read(&object, start + served.len() as u64, end).await.unwrap());
        }
        let expected = uploaded.get(start as usize..end as usize).unwrap_or_default();
        assert!(served == expected, "{start}..{end} differs");
    }
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_described_original_gives_the_uploaded_object;
    an_empty_original_gives_the_uploaded_object(0);
    an_original_of_one_byte_gives_the_uploaded_object(1);
    an_original_of_one_chunk_gives_the_uploaded_object(CHUNK);
    an_original_of_a_chunk_and_a_byte_gives_the_uploaded_object(CHUNK + 1);
    an_original_longer_than_a_read_gives_the_uploaded_object(20 * CHUNK + 5);
}
