use super::*;
use crate::test_utils::{chunk_hashes, clock, describe, edit_keeping_time, key, original, sealed};
use crate::{make_objects, NewObject, NewObjectSource};
use coven_format::chunks::CHUNK_SIZE;
use coven_foundation::files::{
    LeasePlace, OriginalProblem, StoreDir, StoreDirAccess, StoreDirectories, StoreFile, StoreLock,
    UserFile,
};
use coven_foundation::id_source::{DeviceId, IdSource, ObjectId, StoreId, UuidIds};
use std::time::Duration;
use uuid::Uuid;

const STORE: StoreId = StoreId(Uuid::from_u128(7));

/// A store's storage folder on this computer, with a person's folder beside it.
struct TestFolder {
    root: tempfile::TempDir,
    directory: StoreDir,
    lock: StoreLock,
    budget: FileBudget,
}

impl TestFolder {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bugs = coven_foundation::task::HeardBugs::shared();
        let directory = StoreDirectories::new(root.path().to_path_buf(), bugs)
            .create_store_dir(STORE, &UuidIds)
            .unwrap();
        let lock = directory.lock_for_open().await.unwrap();
        lock.kept_storage().create().unwrap();
        Self { root, directory, lock, budget: FileBudget::for_test() }
    }

    fn objects(&self) -> KeptObjects {
        KeptObjects::new(self.lock.kept_storage(), self.budget.clone())
    }

    /// A person's file called `name` with `bytes`, and its facts.
    fn original(&self, name: &str, bytes: &[u8]) -> UserFile {
        original(&self.root.path().join(name), bytes)
    }

    /// Make the description of `original`, whose staging read `bytes`.
    fn describe(&self, original: &UserFile, bytes: &[u8]) -> ObjectPath {
        let path = ObjectPath::file(STORE, DeviceId(1), ObjectId(UuidIds.new_id()));
        describe(&self.lock.kept_storage(), &path, original, bytes);
        path
    }
}

/// Bytes that differ from chunk to chunk.
fn track(length: usize) -> Vec<u8> {
    (0..length).map(|at| (at / 1000) as u8 ^ at as u8).collect()
}

async fn object(objects: &KeptObjects, path: &ObjectPath) -> Arc<KeptObject> {
    Arc::new(objects.open(path).await.unwrap().unwrap())
}

/// The object's bytes from `start` to `end`, read as a reply reads them.
async fn served(
    objects: &KeptObjects,
    path: &ObjectPath,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, KeptObjectError> {
    let object = object(objects, path).await;
    let mut bytes = Vec::new();
    while start + (bytes.len() as u64) < end {
        bytes.extend(objects.read(&object, start + bytes.len() as u64, end).await?);
    }
    Ok(bytes)
}

fn problems(objects: &KeptObjects) -> Vec<OriginalProblem> {
    objects.unavailable().into_iter().map(|found| found.problem).collect()
}

#[tokio::test]
async fn an_original_that_goes_and_comes_back() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let bytes = track(3000);
    let original = folder.original("track", &bytes);
    let path = folder.describe(&original, &bytes);
    let aside = folder.root.path().join("aside");
    std::fs::rename(&original.path, &aside).unwrap();
    let error = objects.open_available(&path).await.unwrap_err();
    assert_eq!(error.original_problem(), Some(OriginalProblem::Missing));
    let listed = objects.unavailable();
    assert_eq!(listed.len(), 1);
    assert_eq!((&listed[0].object, &listed[0].original), (&path, &original.path));

    let mut watch = objects.watch();
    std::fs::rename(&aside, &original.path).unwrap();
    objects.check_unavailable().await.unwrap();
    assert!(watch.changed().await);
    assert!(objects.unavailable().is_empty());
    objects.open_available(&path).await.unwrap().unwrap();
}

#[tokio::test]
async fn an_edit_that_keeps_size_and_time_is_found_by_its_bytes() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let bytes = track(4 * CHUNK_SIZE);
    let original = folder.original("track", &bytes);
    let path = folder.describe(&original, &bytes);
    let expected = sealed(&path, &bytes);
    let mut edited = bytes.clone();
    edited[2 * CHUNK_SIZE + 7] ^= 1;
    edit_keeping_time(&original, &edited);

    // The chunks before the edited one are served, and it ends the reply.
    let object = object(&objects, &path).await;
    let size = object.size();
    let before = objects.read(&object, 0, size).await.unwrap();
    assert_eq!(before.len(), 11 + 2 * (CHUNK_SIZE + 16));
    assert_eq!(before, expected[..before.len()]);
    let error = objects.read(&object, before.len() as u64, size).await.unwrap_err();
    assert_eq!(error.original_problem(), Some(OriginalProblem::Changed));
    assert_eq!(problems(&objects), [OriginalProblem::Changed]);

    // Its size and time match, and so does another chunk: it stays listed.
    objects.open_available(&path).await.unwrap().unwrap();
    served(&objects, &path, 0, 100).await.unwrap();
    objects.check_unavailable().await.unwrap();
    assert_eq!(problems(&objects), [OriginalProblem::Changed]);

    // The bytes are back, and reading that chunk again says so.
    edit_keeping_time(&original, &bytes);
    objects.check_unavailable().await.unwrap();
    assert!(objects.unavailable().is_empty());
    assert_eq!(served(&objects, &path, 0, size).await.unwrap(), expected);
}

#[tokio::test]
async fn an_edit_during_a_reply_ends_it() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let bytes = track(40 * CHUNK_SIZE);
    let original = folder.original("track", &bytes);
    let path = folder.describe(&original, &bytes);
    let object = object(&objects, &path).await;
    let first = objects.read(&object, 0, object.size()).await.unwrap();
    std::fs::write(&original.path, b"another song").unwrap();
    let error = objects.read(&object, first.len() as u64, object.size()).await.unwrap_err();
    assert_eq!(error.original_problem(), Some(OriginalProblem::Changed));
}

#[cfg(unix)]
#[tokio::test]
async fn an_original_that_the_system_refuses_has_that_reason() {
    use std::os::unix::fs::PermissionsExt;
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let original = folder.original("track", b"song");
    let path = folder.describe(&original, b"song");
    std::fs::set_permissions(&original.path, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&original.path).is_ok() {
        // This test runs as a user whom no permission stops.
        return;
    }
    let error = objects.open_available(&path).await.unwrap_err();
    assert_eq!(error.original_problem(), Some(OriginalProblem::PermissionDenied));
}

#[tokio::test]
async fn opening_lists_each_original_that_went() {
    let folder = TestFolder::new().await;
    for name in ["kept", "gone", "edited"] {
        let original = folder.original(name, name.as_bytes());
        folder.describe(&original, name.as_bytes());
    }
    std::fs::remove_file(folder.root.path().join("gone")).unwrap();
    let edited =
        std::fs::File::options().write(true).open(folder.root.path().join("edited")).unwrap();
    edited.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(5)).unwrap();
    let objects = folder.objects();
    assert!(objects.unavailable().is_empty());
    objects.check_all(STORE).await.unwrap();
    assert_eq!(problems(&objects), [OriginalProblem::Changed, OriginalProblem::Missing]);
}

#[tokio::test]
async fn removing_a_description_keeps_the_original() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let original = folder.original("track", b"song");
    let path = folder.describe(&original, b"song");
    let aside = folder.root.path().join("aside");
    std::fs::rename(&original.path, &aside).unwrap();
    objects.open_available(&path).await.unwrap_err();
    std::fs::rename(&aside, &original.path).unwrap();
    objects.remove(&path).await.unwrap();
    assert!(objects.open(&path).await.unwrap().is_none());
    assert!(objects.unavailable().is_empty());
    assert_eq!(std::fs::read(&original.path).unwrap(), b"song");
}

#[tokio::test]
async fn this_computer_reads_an_original_and_an_object() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let bytes = track(2 * CHUNK_SIZE + 9);
    let original = folder.original("track", &bytes);
    let track = folder.describe(&original, &bytes);

    // A cover, from coven's copy of the app's bytes.
    let copy = folder.directory.owned_file(StoreFile::Bootstrap);
    copy.replace(&bytes).unwrap();
    let cover = ObjectPath::file(STORE, DeviceId(1), ObjectId(uuid::Uuid::from_u128(5)));
    let damaged = ObjectPath::file(STORE, DeviceId(1), ObjectId(uuid::Uuid::from_u128(6)));
    let new = |path: &ObjectPath, chunks| {
        let source = NewObjectSource::Copy { file: copy.clone(), size: bytes.len() as u64 };
        NewObject::new(path.clone(), key(), chunks, source)
    };
    let left = make_objects(
        &objects.storage(),
        &clock(),
        &UuidIds,
        &[new(&cover, chunk_hashes(&bytes)), new(&damaged, chunk_hashes(b"other"))],
    );
    assert_eq!(left.unwrap(), std::slice::from_ref(&damaged));
    assert!(objects.open(&damaged).await.unwrap().is_none());
    let size = object(&objects, &cover).await.size();
    assert_eq!(served(&objects, &cover, 0, size).await.unwrap(), sealed(&cover, &bytes));

    for path in [track, cover] {
        let place = LeasePlace::for_test().await;
        let file = objects.open_file(&path, key(), place).await.unwrap().unwrap();
        assert_eq!(file.plaintext_size(), bytes.len() as u64);
        assert_eq!(file.read_at(0, bytes.len()).await.unwrap(), bytes);
        let middle = file.read_at(CHUNK_SIZE as u64 - 3, 10).await.unwrap();
        assert_eq!(middle, bytes[CHUNK_SIZE - 3..CHUNK_SIZE + 7]);
    }
}

/// A description cut at `length` bytes, or that many before its end.
async fn a_cut_description_is_damage_and_no_absence(length: isize) {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let original = folder.original("track", b"song");
    let path = folder.describe(&original, b"song");
    cut(&objects, &path, length);
    let error = objects.open(&path).await.unwrap_err();
    assert!(matches!(error, KeptObjectError::Malformed(_)), "{error}");
}

coven_foundation::test_cases! {
    tokio::test;
    a_cut_description_is_damage_and_no_absence;
    a_cut_record_is_damage(10);
    a_description_cut_before_its_path_is_damage(60);
    a_description_cut_in_its_hashes_is_damage(-1);
}

/// Cut the file of the object at `path` to `length` bytes, or by that many.
fn cut(objects: &KeptObjects, path: &ObjectPath, length: isize) {
    let file = objects.storage().path().join(path.as_str());
    let whole = std::fs::read(&file).unwrap();
    let length =
        if length < 0 { whole.len() - length.unsigned_abs() } else { length.unsigned_abs() };
    std::fs::write(&file, &whole[..length]).unwrap();
}

/// A damaged description says nothing of the other originals: opening and a
/// new check of the list go on past it.
#[tokio::test]
async fn a_damaged_description_hides_no_other_original() {
    let folder = TestFolder::new().await;
    let gone = b"gone";
    let originals = ["a", "b", "c"].map(|name| folder.original(name, gone));
    let mut paths = originals.each_ref().map(|original| folder.describe(original, gone));
    // The folder lists its objects by name, and the damaged one comes first.
    paths.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    for original in &originals {
        std::fs::remove_file(&original.path).unwrap();
    }
    let objects = folder.objects();
    cut(&objects, &paths[0], -1);
    objects.check_all(STORE).await.unwrap();
    assert_eq!(problems(&objects), [OriginalProblem::Missing; 2]);

    // One of the listed ones is damaged now, and the person puts each
    // original back: the other leaves the list.
    cut(&objects, &paths[1], -1);
    for original in &originals {
        std::fs::write(&original.path, gone).unwrap();
        edit_keeping_time(original, gone);
    }
    objects.check_unavailable().await.unwrap();
    let listed = objects.unavailable();
    assert_eq!(listed.iter().map(|found| &found.object).collect::<Vec<_>>(), [&paths[1]]);
}

#[tokio::test]
async fn closing_ends_each_watch_of_the_list() {
    let folder = TestFolder::new().await;
    let objects = folder.objects();
    let mut watch = objects.watch();
    objects.close();
    assert!(!watch.changed().await);
    assert!(!objects.watch().changed().await, "one made after the close ends too");
}
