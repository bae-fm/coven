use super::*;
use crate::providers::{ProviderConnector, StorageConnector};
use crate::test_utils::{Conformance, DEVICE, STORE_ID};
use coven_crypto::ComputerKeys;
use coven_format::value::StorageTime;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::files::{
    copy_tree, files_under, FileBudget, KeptStorageStep, StoreDir, StoreDirAccess,
    StoreDirectories, StoreLock,
};
use coven_foundation::id_source::{ObjectId, UuidIds};
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::HeardBugs;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

/// A store that this computer keeps, open for writing.
struct Kept {
    clock: Arc<FixedClock>,
    keys: ComputerKeys,
    directory: StoreDir,
    lock: Option<StoreLock>,
    layout: StoreDirectories,
    temp: tempfile::TempDir,
}

impl Kept {
    async fn new() -> Self {
        let kept = Self::without_folder().await;
        kept.storage().create().unwrap();
        kept
    }

    async fn without_folder() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let layout = StoreDirectories::new(temp.path().into(), HeardBugs::shared());
        let directory = layout.create_store_dir(STORE_ID, &UuidIds).unwrap();
        let lock = Some(directory.lock_for_open().await.unwrap());
        Self {
            clock: Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(100))),
            keys: ComputerKeys::generate().unwrap(),
            directory,
            lock,
            layout,
            temp,
        }
    }

    /// Close the store and open it again, as an app's next start does.
    async fn reopen(&mut self) {
        self.lock = None;
        self.directory = self.layout.store_dir(&STORE_ID);
        self.lock = Some(self.directory.lock_for_open().await.unwrap());
    }

    async fn connect_with(
        &self,
        keys: ComputerKeys,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        ProviderConnector::new(self.clock.clone(), Arc::new(UuidIds))
            .connect(
                StorageConfig::kept_by(self.keys.public()),
                ProviderAuth::OwnComputer { keys, objects: self.objects() },
                DEVICE,
                Arc::new(crate::test_utils::UnrestrictedPublications),
                Arc::new(NoCooldown),
                Arc::new(TransferBudget::new(TransferLimits::default())),
            )
            .await
    }

    async fn connect(&self) -> Arc<StorageConnection> {
        self.connect_with(self.keys.clone()).await.unwrap()
    }

    /// The provider itself, over `storage`.
    async fn provider(&self, storage: KeptStorage) -> OwnComputerStorage {
        let objects = KeptObjects::new(storage, FileBudget::for_test());
        let (key, clock) = (self.keys.public(), self.clock.clone());
        OwnComputerStorage::connect(key, objects, clock, Arc::new(UuidIds)).await.unwrap()
    }

    fn storage(&self) -> KeptStorage {
        self.lock.as_ref().expect("the store is open").kept_storage()
    }

    fn objects(&self) -> KeptObjects {
        KeptObjects::new(self.storage(), FileBudget::for_test())
    }

    fn fail(&self, at: KeptStorageStep, kind: io::ErrorKind) {
        self.storage().test_hook(Some(Arc::new(move |step| {
            if step == at {
                Err(kind.into())
            } else {
                Ok(())
            }
        })));
    }
}

fn slot(number: u64) -> ObjectPath {
    ObjectPath::slot(STORE_ID, NonZeroU64::new(number).unwrap())
}

fn file(object: u128) -> ObjectPath {
    ObjectPath::file(STORE_ID, DEVICE, ObjectId(uuid::Uuid::from_u128(object)))
}

fn failure<T>(result: Result<T, StorageError>) -> StorageFailure {
    result.err().expect("the call fails").failure()
}

#[tokio::test]
async fn it_keeps_each_promise_of_a_provider() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let suite = Conformance::new(storage.clone(), STORE_ID);
    suite.run().await.unwrap();
    suite.creation_race([storage.clone(), kept.connect().await, storage]).await.unwrap();
    suite.conditional_floor_replace().await;
    suite
        .listing_times(StorageTime::new(100, 0).unwrap(), async {
            kept.clock.set(UNIX_EPOCH + Duration::from_secs(500));
        })
        .await;
    assert_eq!(files_under(kept.storage().path()), Vec::<std::path::PathBuf>::new());
}

#[tokio::test]
async fn it_serves_a_persons_original_as_an_object() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    Conformance::new(storage, STORE_ID).described_object(&kept.storage(), kept.temp.path()).await;
    assert!(files_under(kept.storage().path()).is_empty());
}

/// Parts arrive in order at places that the recording fixes, so a lost reply
/// costs one part, written again at the same place.
#[tokio::test]
async fn an_object_past_one_part_goes_through_a_session() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let part = session::OWN_COMPUTER_PART_SIZE;
    let bytes: Vec<u8> = (0..2 * part + 5).map(|at| (at % 251) as u8).collect();
    let mut upload = storage.begin_upload(&file(1), bytes.len() as u64).await.unwrap();
    storage.resume_upload(&mut upload).await.unwrap();
    assert!(files_under(kept.storage().path()).is_empty(), "a recording comes before a file");
    storage.upload_part(&mut upload, &bytes[..part]).await.unwrap();
    let recorded = upload.encode().unwrap();
    storage.upload_part(&mut upload, &bytes[part..2 * part]).await.unwrap();
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    storage.resume_upload(&mut upload).await.unwrap();
    assert_eq!(upload.confirmed_bytes(), part as u64);
    storage.upload_part(&mut upload, &bytes[part..2 * part]).await.unwrap();
    storage.upload_part(&mut upload, &bytes[2 * part..]).await.unwrap();
    assert_eq!(storage.status(&file(1)).await.unwrap(), None);
    kept.clock.set(UNIX_EPOCH + Duration::from_secs(300));
    storage.finish_upload(&mut upload).await.unwrap();
    assert!(upload.is_complete());
    let object = storage.status(&file(1)).await.unwrap().unwrap();
    assert_eq!(object.stored_at, StorageTime::new(300, 0).unwrap());
    assert_eq!(storage.read(&file(1)).await.unwrap(), bytes);
    let across = ByteRange::new(part as u64 - 3, 2 * part as u64 + 2).unwrap();
    assert_eq!(storage.read_range(&file(1), across).await.unwrap(), bytes[part - 3..2 * part + 2]);
    storage.create(&file(2), &bytes).await.unwrap();
    assert_eq!(storage.read(&file(2)).await.unwrap(), bytes);
    assert_eq!(files_under(kept.storage().path()).len(), 2);
}

/// One change of the storage that a crash cuts.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    Create,
    Replace,
    Finish,
}

/// A crash before the step `at` of `change`, which is `step`, leaves the old
/// state or the new one, whole. A session then goes on from its recording.
async fn a_crash_leaves_the_old_state_or_the_new(change: Change, at: usize, step: KeptStorageStep) {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let path = match change {
        Change::Create => slot(1),
        Change::Replace => ObjectPath::floor(STORE_ID),
        Change::Finish => file(1),
    };
    let mut observed = None;
    let mut upload = None;
    if change == Change::Replace {
        storage.create(&path, b"old").await.unwrap();
        observed = storage.status(&path).await.unwrap();
    } else if change == Change::Finish {
        let mut session = storage.begin_upload(&path, 3).await.unwrap();
        storage.upload_part(&mut session, b"new").await.unwrap();
        upload = Some(session);
    }
    let recorded = upload.as_ref().map(|upload| upload.encode().unwrap());
    let crash = tempfile::tempdir().unwrap();
    let cut = crash.path().join("storage");
    let steps = Arc::new(Mutex::new(Vec::new()));
    let (from, to, heard) = (kept.storage().path().to_owned(), cut.clone(), steps.clone());
    kept.storage().test_hook(Some(Arc::new(move |step| {
        let mut heard = lock_unpoisoned(&heard);
        if heard.len() == at {
            copy_tree(&from, &to);
        }
        heard.push(step);
        Ok(())
    })));
    match (observed, &mut upload) {
        (Some(observed), _) => storage.replace(&observed, b"new").await.unwrap(),
        (None, Some(upload)) => storage.finish_upload(upload).await.unwrap(),
        (None, None) => storage.create(&path, b"new").await.map(drop).unwrap(),
    }
    assert_eq!(lock_unpoisoned(&steps)[at], step);
    let mut after = Kept::without_folder().await;
    after.keys = kept.keys.clone();
    copy_tree(&cut, after.storage().path());
    let storage = after.connect().await;
    let named = step == KeptStorageStep::FlushFolders;
    let expected: Option<&[u8]> = match change {
        _ if named => Some(b"new"),
        Change::Replace => Some(b"old"),
        Change::Create | Change::Finish => None,
    };
    match (storage.read(&path).await, expected) {
        (Ok(bytes), Some(expected)) => assert_eq!(bytes, expected),
        (Err(error), None) => assert_eq!(error.failure(), StorageFailure::NotFound),
        (read, expected) => panic!("{expected:?} is there, and a read gives {read:?}"),
    }
    let listed = storage.list(&ObjectPrefix::all(STORE_ID)).await.unwrap();
    assert_eq!(listed.len(), usize::from(expected.is_some()));
    let Some(recorded) = recorded else {
        return;
    };
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    storage.resume_upload(&mut upload).await.unwrap();
    assert_eq!(upload.is_complete(), named);
    storage.finish_upload(&mut upload).await.unwrap();
    assert_eq!(storage.read(&path).await.unwrap(), b"new");
}

coven_foundation::test_cases! {
    tokio::test;
    a_crash_leaves_the_old_state_or_the_new;
    a_create_cut_before_its_bytes(Change::Create, 0, KeptStorageStep::Write);
    a_create_cut_before_its_record(Change::Create, 1, KeptStorageStep::Write);
    a_create_cut_before_its_flush(Change::Create, 2, KeptStorageStep::FlushFile);
    a_create_cut_before_its_name(Change::Create, 3, KeptStorageStep::Name);
    a_create_cut_before_the_folders_flush(Change::Create, 4, KeptStorageStep::FlushFolders);
    a_replacement_cut_before_its_bytes(Change::Replace, 0, KeptStorageStep::Write);
    a_replacement_cut_before_its_record(Change::Replace, 1, KeptStorageStep::Write);
    a_replacement_cut_before_its_flush(Change::Replace, 2, KeptStorageStep::FlushFile);
    a_replacement_cut_before_its_name(Change::Replace, 3, KeptStorageStep::Name);
    a_replacement_cut_before_the_folders_flush(Change::Replace, 4, KeptStorageStep::FlushFolders);
    a_finish_cut_before_its_record(Change::Finish, 0, KeptStorageStep::Write);
    a_finish_cut_before_its_flush(Change::Finish, 1, KeptStorageStep::FlushFile);
    a_finish_cut_before_its_name(Change::Finish, 2, KeptStorageStep::Name);
    a_finish_cut_before_the_folders_flush(Change::Finish, 3, KeptStorageStep::FlushFolders);
}

/// A reader keeps the revision that it opened, to the last byte.
#[tokio::test]
async fn a_ranged_read_during_a_replacement_reads_one_revision() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let floor = ObjectPath::floor(STORE_ID);
    storage.create(&floor, b"old floor").await.unwrap();
    let observed = storage.status(&floor).await.unwrap().unwrap();
    let range = ByteRange::new(4, 9).unwrap();
    let mut ranged = storage.stream_object(&floor, Some(range)).await.unwrap();
    let whole = storage.stream_object(&floor, None).await.unwrap();
    storage.replace(&observed, b"new bytes").await.unwrap();
    storage.delete(&floor).await.unwrap();
    assert_eq!(ranged.metadata(), &observed);
    let mut first = [0; 2];
    assert_eq!(ranged.read(&mut first).await.unwrap(), 2);
    assert_eq!(&first, b"fl");
    assert_eq!(ranged.collect(16).await.unwrap().bytes, b"oor");
    assert_eq!(whole.collect(16).await.unwrap().bytes, b"old floor");
}

/// The unfinished files of both kinds are no objects, and a device's
/// sessions are found in its reserved folder.
#[tokio::test]
async fn a_listing_shows_no_unfinished_file() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let small = kept.storage().with_files(|files| files.stage("small")).unwrap();
    kept.storage().write_at(&small, 0, b"half").unwrap();
    let mut upload = storage.begin_upload(&file(1), 4).await.unwrap();
    storage.upload_part(&mut upload, b"part").await.unwrap();
    storage.create(&slot(1), b"slot").await.unwrap();
    let paths = |listed: Vec<StoredObject>| {
        listed.into_iter().map(|object| object.path).collect::<Vec<_>>()
    };
    for prefix in [ObjectPrefix::all(STORE_ID), ObjectPrefix::slots(STORE_ID)] {
        assert_eq!(paths(storage.list(&prefix).await.unwrap()), [slot(1)]);
    }
    assert!(storage.list(&ObjectPrefix::files(STORE_ID)).await.unwrap().is_empty());
    storage.end_device_uploads(STORE_ID, DeviceId(DEVICE.0 + 1)).await.unwrap();
    storage.finish_upload(&mut upload).await.unwrap();
    let mut left = storage.begin_upload(&file(2), 4).await.unwrap();
    storage.upload_part(&mut left, b"left").await.unwrap();
    storage.end_device_uploads(STORE_ID, DEVICE).await.unwrap();
    assert_eq!(failure(storage.resume_upload(&mut left).await), StorageFailure::SessionExpired);
    assert_eq!(paths(storage.list(&ObjectPrefix::all(STORE_ID)).await.unwrap()).len(), 2);
}

/// The next opening goes on with a recorded session, and deletes what a
/// one-request create left.
#[tokio::test]
async fn a_reopened_store_resumes_a_session_and_drops_a_half_made_create() {
    let mut kept = Kept::new().await;
    let storage = kept.connect().await;
    let part = vec![7; session::OWN_COMPUTER_PART_SIZE];
    let mut upload = storage.begin_upload(&file(1), part.len() as u64 + 1).await.unwrap();
    storage.upload_part(&mut upload, &part).await.unwrap();
    let recorded = upload.encode().unwrap();
    let small = kept.storage().with_files(|files| files.stage("small")).unwrap();
    kept.storage().write_at(&small, 0, b"half").unwrap();
    drop((small, storage));
    assert_eq!(files_under(kept.storage().path()).len(), 2);
    kept.reopen().await;
    let storage = kept.connect().await;
    assert_eq!(files_under(kept.storage().path()).len(), 1);
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    storage.resume_upload(&mut upload).await.unwrap();
    assert_eq!(upload.confirmed_bytes(), part.len() as u64);
    storage.upload_part(&mut upload, b"!").await.unwrap();
    storage.finish_upload(&mut upload).await.unwrap();
    assert_eq!(storage.read(&file(1)).await.unwrap(), [&part[..], b"!"].concat());
}

/// A reconnect while a small create writes leaves that create's file alone.
#[tokio::test]
async fn a_reconnect_during_a_small_create_leaves_it_alone() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let (reached, reaches) = tokio::sync::oneshot::channel();
    let (go_on, goes_on) = std::sync::mpsc::channel::<()>();
    let held = Mutex::new(Some((reached, goes_on)));
    kept.storage().test_hook(Some(Arc::new(move |step| {
        if step == KeptStorageStep::FlushFile {
            if let Some((reached, goes_on)) = lock_unpoisoned(&held).take() {
                reached.send(()).unwrap();
                goes_on.recv().unwrap();
            }
        }
        Ok(())
    })));
    let creating = storage.clone();
    let creating = tokio::spawn(async move { creating.create(&slot(1), b"slot").await });
    within(reaches).await.unwrap().unwrap();
    let again = kept.connect().await;
    assert!(again.list(&ObjectPrefix::all(STORE_ID)).await.unwrap().is_empty());
    go_on.send(()).unwrap();
    creating.await.unwrap().unwrap();
    assert_eq!(again.read(&slot(1)).await.unwrap(), b"slot");
}

/// A flush that fails after the name exists fails the call, and the retry
/// finds the same bytes at the path.
#[tokio::test]
async fn a_failed_flush_after_the_name_is_settled_by_the_retry() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let mut upload = storage.begin_upload(&file(1), 4).await.unwrap();
    storage.upload_part(&mut upload, b"file").await.unwrap();
    kept.fail(KeptStorageStep::FlushFolders, io::ErrorKind::Other);
    assert_eq!(failure(storage.create(&slot(1), b"slot").await), StorageFailure::File);
    // No call answers with the object, or without it, before it is durable.
    assert_eq!(failure(storage.status(&slot(1)).await), StorageFailure::File);
    assert_eq!(failure(storage.read(&slot(2)).await), StorageFailure::File);
    kept.storage().test_hook(None);
    let error = storage.create(&slot(1), b"slot").await.unwrap_err();
    assert_eq!(error.own_failure(), Some(StorageFailure::AlreadyExists));
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"slot");
    // A finished session settles on the object that has its id.
    let recorded = upload.encode().unwrap();
    kept.fail(KeptStorageStep::FlushFolders, io::ErrorKind::Other);
    assert_eq!(failure(storage.finish_upload(&mut upload).await), StorageFailure::File);
    kept.storage().test_hook(None);
    storage.finish_upload(&mut upload).await.unwrap();
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    storage.resume_upload(&mut upload).await.unwrap();
    assert!(upload.is_complete());
    // Aborting the recorded session leaves the object.
    storage.abort_upload(&UploadSession::decode(recorded.as_bytes()).unwrap()).await.unwrap();
    assert_eq!(storage.read(&file(1)).await.unwrap(), b"file");
}

#[tokio::test]
async fn a_session_whose_destination_is_taken_is_refused() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let mut upload = storage.begin_upload(&file(1), 4).await.unwrap();
    storage.upload_part(&mut upload, b"mine").await.unwrap();
    storage.create(&file(1), b"other").await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            failure(storage.finish_upload(&mut upload).await),
            StorageFailure::AlreadyExists
        );
    }
    assert_eq!(failure(storage.resume_upload(&mut upload).await), StorageFailure::AlreadyExists);
    assert_eq!(storage.read(&file(1)).await.unwrap(), b"other");
    assert_eq!(files_under(kept.storage().path()).len(), 1);
}

/// A disk that is full at `step` fails the call by its name and leaves
/// nothing of it, and the same call succeeds once there is room.
async fn a_full_disk_is_named_and_leaves_nothing(step: KeptStorageStep, full: io::ErrorKind) {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let floor = ObjectPath::floor(STORE_ID);
    storage.create(&floor, b"floor").await.unwrap();
    let observed = storage.status(&floor).await.unwrap().unwrap();
    kept.fail(step, full);
    assert_eq!(failure(storage.create(&slot(1), b"a").await), StorageFailure::QuotaExceeded);
    assert_eq!(failure(storage.replace(&observed, b"b").await), StorageFailure::QuotaExceeded);
    kept.storage().test_hook(None);
    assert_eq!(storage.status(&slot(1)).await.unwrap(), None);
    assert_eq!(files_under(kept.storage().path()).len(), 1);
    storage.create(&slot(1), b"a").await.unwrap();
    storage.replace(&observed, b"b").await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_full_disk_is_named_and_leaves_nothing;
    a_disk_full_at_a_write_is_named(KeptStorageStep::Write, io::ErrorKind::StorageFull);
    a_disk_full_at_a_flush_is_named(KeptStorageStep::FlushFile, io::ErrorKind::StorageFull);
    a_disk_full_at_a_name_is_named(KeptStorageStep::Name, io::ErrorKind::StorageFull);
    a_persons_full_quota_is_named(KeptStorageStep::Write, io::ErrorKind::QuotaExceeded);
}

/// A part that finds the disk full at its flush confirms nothing and gives
/// the disk back the bytes that it wrote, so the store's own records of the
/// failure have room. The part goes again once there is room.
#[tokio::test]
async fn a_part_on_a_full_disk_gives_back_its_bytes_and_goes_again() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let part = vec![7; session::OWN_COMPUTER_PART_SIZE];
    let mut upload = storage.begin_upload(&file(1), part.len() as u64 + 4).await.unwrap();
    storage.upload_part(&mut upload, &part).await.unwrap();
    let before = kept.storage().size().bytes();
    kept.fail(KeptStorageStep::FlushFile, io::ErrorKind::StorageFull);
    let last = storage.upload_part(&mut upload, b"last").await;
    assert_eq!(failure(last), StorageFailure::QuotaExceeded);
    assert_eq!(upload.confirmed_bytes(), part.len() as u64);
    assert_eq!(kept.storage().size().bytes(), before);
    kept.storage().test_hook(None);
    storage.upload_part(&mut upload, b"last").await.unwrap();
    storage.finish_upload(&mut upload).await.unwrap();
    assert_eq!(storage.read(&file(1)).await.unwrap(), [&part[..], b"last"].concat());
}

/// An object's time is the one that the clock reads once the bytes are
/// written, not the one at the start of the call.
#[tokio::test]
async fn an_object_has_the_time_of_its_publication() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let clock = kept.clock.clone();
    kept.storage().test_hook(Some(Arc::new(move |step| {
        if step == KeptStorageStep::Write {
            clock.set(UNIX_EPOCH + Duration::from_secs(500));
        }
        Ok(())
    })));
    let created = storage.create(&slot(1), b"slot").await.unwrap().unwrap();
    assert_eq!(created.stored_at, StorageTime::new(500, 0).unwrap());
    assert_eq!(storage.status(&slot(1)).await.unwrap(), Some(created));
}

/// A gate that a test closes.
struct Gate(AtomicBool);

impl PublicationGate for Gate {
    fn check(&self, _: &ObjectPath) -> Result<(), StorageError> {
        if self.0.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(StorageFailure::Conflict.into())
        }
    }
}

/// The permission to publish ends while a create, whose bytes are written,
/// waits for a flush that another call owes. The object gets no name, and its
/// file is deleted.
#[tokio::test]
async fn a_permission_that_ends_during_the_wait_publishes_nothing() {
    let kept = Kept::new().await;
    let provider = kept.provider(kept.storage()).await;
    let gate = Arc::new(Gate(AtomicBool::new(true)));
    let (closes, other, owed) = (gate.clone(), kept.storage(), AtomicBool::new(false));
    kept.storage().test_hook(Some(Arc::new(move |step| {
        if step == KeptStorageStep::FlushFile {
            let made = other.with_files(|files| files.create("other"));
            assert!(matches!(made, Err(KeptStorageError::Unflushed(_))));
        } else if step == KeptStorageStep::FlushFolders {
            if !owed.swap(true, Ordering::SeqCst) {
                return Err(io::ErrorKind::Other.into());
            }
            closes.0.store(false, Ordering::SeqCst);
        }
        Ok(())
    })));
    let request = PublicationRequest::new(gate, slot(1), ObjectNote::Plain);
    let created =
        provider.create(&request, &slot(1), b"slot", &ByteProgress::unread(), DEVICE).await;
    assert_eq!(failure(created), StorageFailure::Conflict);
    kept.storage().test_hook(None);
    assert_eq!(provider.status(&slot(1)).await.unwrap(), None);
    assert_eq!(files_under(kept.storage().path()), [kept.storage().path().join("other")]);
}

/// A replacement that can't read what it would replace fails, and deletes
/// the file that it wrote.
#[tokio::test]
async fn a_replacement_of_a_damaged_floor_leaves_no_file() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let floor = ObjectPath::floor(STORE_ID);
    storage.create(&floor, b"floor").await.unwrap();
    let observed = storage.status(&floor).await.unwrap().unwrap();
    let path = kept.storage().path().join(floor.as_str());
    std::fs::write(&path, b"damaged").unwrap();
    assert_eq!(failure(storage.replace(&observed, b"next").await), StorageFailure::Protocol);
    assert_eq!(files_under(kept.storage().path()), [path]);
}

/// A session whose file lost bytes that its recording confirms is aborted,
/// and the upload starts again.
#[tokio::test]
async fn a_session_that_lost_confirmed_bytes_is_aborted() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    let mut upload = storage.begin_upload(&file(1), 4).await.unwrap();
    storage.upload_part(&mut upload, b"part").await.unwrap();
    let [path] = &files_under(kept.storage().path())[..] else { panic!("one file") };
    std::fs::write(path, b"short").unwrap();
    assert_eq!(failure(storage.resume_upload(&mut upload).await), StorageFailure::SessionExpired);
    assert!(files_under(kept.storage().path()).is_empty());
}

/// A folder that is gone fails each call, and nothing makes it again.
#[tokio::test]
async fn a_folder_removed_under_an_open_store_is_not_an_empty_one() {
    let mut kept = Kept::new().await;
    let storage = kept.connect().await;
    let floor = ObjectPath::floor(STORE_ID);
    storage.create(&floor, b"floor").await.unwrap();
    let observed = storage.status(&floor).await.unwrap().unwrap();
    let mut upload = storage.begin_upload(&file(1), 4).await.unwrap();
    storage.upload_part(&mut upload, b"part").await.unwrap();
    std::fs::remove_dir_all(kept.storage().path()).unwrap();
    let mut unstarted = storage.begin_upload(&file(2), 4).await.unwrap();
    let failures = [
        failure(storage.create(&slot(1), b"slot").await),
        failure(storage.replace(&observed, b"next").await),
        failure(storage.status(&slot(1)).await),
        failure(storage.read(&floor).await),
        failure(storage.list(&ObjectPrefix::all(STORE_ID)).await),
        failure(storage.delete(&floor).await),
        failure(storage.resume_upload(&mut upload).await),
        failure(storage.upload_part(&mut unstarted, b"part").await),
        failure(storage.finish_upload(&mut upload).await),
        failure(storage.end_device_uploads(STORE_ID, DEVICE).await),
        failure(kept.connect_with(kept.keys.clone()).await),
    ];
    assert_eq!(failures, [StorageFailure::ContainerNotFound; 11]);
    drop(storage);
    kept.reopen().await;
    let again = kept.connect_with(kept.keys.clone()).await;
    assert_eq!(failure(again), StorageFailure::ContainerNotFound);
    assert!(!kept.storage().path().exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_folder_that_coven_may_not_use_is_named() {
    use std::os::unix::fs::PermissionsExt;
    let kept = Kept::new().await;
    let suite = Conformance::new(kept.connect().await, STORE_ID);
    let folder = kept.storage().path().to_owned();
    let mode = |mode| std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(mode));
    suite.permission_failures(async { mode(0o000).unwrap() }).await;
    mode(0o700).unwrap();
}

/// A file that no record of coven's starts is a failure, not an absence.
#[tokio::test]
async fn a_damaged_file_is_not_an_absent_object() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    storage.create(&slot(1), b"slot").await.unwrap();
    let path = kept.storage().path().join(slot(1).as_str());
    let whole = std::fs::read(&path).unwrap();
    let mut other = whole.clone();
    other[0] ^= 1;
    for damaged in [&whole[..RECORD_LEN as usize - 1], &other] {
        std::fs::write(&path, damaged).unwrap();
        assert_eq!(failure(storage.status(&slot(1)).await), StorageFailure::Protocol);
        assert_eq!(failure(storage.read(&slot(1)).await), StorageFailure::Protocol);
        assert_eq!(
            failure(storage.list(&ObjectPrefix::slots(STORE_ID)).await),
            StorageFailure::Protocol
        );
    }
}

/// The folder opens with the pair of the store's location alone, and the
/// computer has no provider accounts to share it with.
#[tokio::test]
async fn the_folder_opens_with_its_own_computers_pair() {
    let kept = Kept::new().await;
    let another = ComputerKeys::generate().unwrap();
    assert_eq!(failure(kept.connect_with(another).await), StorageFailure::InvalidConfiguration);
    let storage = kept.connect().await;
    let account = "ben@example.test";
    assert_eq!(failure(storage.grant_access(account).await), StorageFailure::InvalidConfiguration);
    assert_eq!(failure(storage.revoke_access(account).await), StorageFailure::InvalidConfiguration);
}

#[tokio::test]
async fn a_clock_before_1970_dates_no_object() {
    let kept = Kept::new().await;
    let storage = kept.connect().await;
    kept.clock.set(UNIX_EPOCH - Duration::from_secs(1));
    assert_eq!(failure(storage.create(&slot(1), b"slot").await), StorageFailure::ClockSkew);
    assert_eq!(storage.status(&slot(1)).await.unwrap(), None);
}

/// A handle that only reads finds what the writer published, and writes
/// nothing.
#[tokio::test]
async fn a_reader_beside_the_writer_reads_without_the_lock() {
    let kept = Kept::new().await;
    kept.connect().await.create(&slot(1), b"slot").await.unwrap();
    let beside = kept.layout.store_dir(&STORE_ID);
    let provider = kept.provider(KeptStorage::reading(&beside)).await;
    let reader = StorageConnection::from_provider(Arc::new(provider));
    assert_eq!(reader.read(&slot(1)).await.unwrap(), b"slot");
    assert_eq!(reader.list(&ObjectPrefix::all(STORE_ID)).await.unwrap().len(), 1);
    assert_eq!(failure(reader.create(&slot(2), b"slot").await), StorageFailure::File);
    assert_eq!(reader.status(&slot(2)).await.unwrap(), None);
}
