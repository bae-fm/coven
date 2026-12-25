use super::*;
use coven_database::{
    DatabaseBuilder, FileColumn, FileLocation, FilePlace, FileRef, FileUpload, Migration,
    Namespace, Provenance, RowIdentity, StoreDatabase, SyncedTable,
};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::FileLease;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::{
    clock::{ClockRef, ClosureClock},
    files::{StoreDirectories, StoreFiles},
    id_source::{StoreId, UuidIds},
};
use coven_storage::test_utils::MemoryStorage;
use std::time::{Duration, SystemTime};

const CHUNK: usize = 64 * 1024;
/// The store of every fixture.
const STORE: StoreId = StoreId(uuid::Uuid::from_u128(1));

/// The namespaces of a fixture whose `files` hold files of `provenance`.
fn namespaces(provenance: Provenance) -> Vec<Namespace> {
    vec![
        Namespace::new("files", provenance, 1 << 30),
        Namespace::new("other", Provenance::AppProvided, 1 << 30),
        Namespace::new("covers", Provenance::AppProvided, 1 << 30),
    ]
}

/// The files of a new device's store with `namespaces`, closed once its
/// creation applied, at the Unix epoch, which no fixture's clock is before:
/// every write reads through slot 1 (§7.1).
async fn made_store(namespaces: Vec<Namespace>) -> StoreFiles {
    let root = tempfile::tempdir().unwrap();
    let ids: IdSourceRef = Arc::new(UuidIds);
    let clock: ClockRef = Arc::new(ClosureClock(|| SystemTime::UNIX_EPOCH));
    let directory =
        StoreDirectories::new(root.path().to_owned(), coven_foundation::task::HeardBugs::shared())
            .create_store_dir(STORE, ids.as_ref())
            .unwrap();
    let database = builder(&directory, &ids, &clock, &namespaces).open().await.unwrap();
    coven_sync_base::test_support::apply_creation(
        &database,
        directory.id(),
        directory.settings().unwrap().device_id,
        &coven_format::test_utils::identity(),
    )
    .await;
    database.close().await.unwrap();
    directory.read_files().unwrap()
}

/// A clock that stays a hundred seconds after the Unix epoch.
fn still_clock() -> ClockRef {
    Arc::new(ClosureClock(|| SystemTime::UNIX_EPOCH + Duration::from_secs(100)))
}

/// The deterministic provider standing in for `provider`, which takes one
/// request up to `single_limit` encrypted bytes.
fn provider_of(
    provider: coven_storage::CloudProvider,
    clock: &ClockRef,
    single_limit: u64,
) -> coven_storage::test_utils::MemoryStorageBuilder {
    MemoryStorage::builder()
        .provider(provider)
        .clock(clock.clone())
        .transfer_limits(single_limit, CHUNK)
}

struct Fixture {
    root: tempfile::TempDir,
    directory: StoreDir,
    ids: IdSourceRef,
    clock: ClockRef,
    send: Arc<coven_sync_base::SequenceState>,
    database: StoreDatabase,
    files: Files,
    storage: Arc<MemoryStorage>,
    namespaces: Vec<Namespace>,
    /// The device's network, which starts on an unmetered one.
    network: coven_foundation::network_watch::TestNetwork,
    /// The app's bug sink, which a test that expects a bug takes it from.
    bugs: Arc<coven_foundation::task::HeardBugs>,
}
impl Fixture {
    /// Pause trailing uploads, or resume them, in a write as the app does.
    async fn set_uploads_paused(&self, paused: bool) {
        let files = self.files.clone();
        self.database.write(move |sql| files.set_uploads_paused(&sql, paused)).await.unwrap();
    }
    /// Move files only on unmetered networks, or on any, in a write as the
    /// app does.
    async fn set_unmetered_only(&self, unmetered_only: bool) {
        let files = self.files.clone();
        self.database
            .write(move |sql| files.set_unmetered_only(&sql, unmetered_only))
            .await
            .unwrap();
    }
    async fn new(provenance: Provenance) -> Self {
        let clock = still_clock();
        Self::with_clock(provenance, clock).await
    }
    async fn with_clock(provenance: Provenance, clock: ClockRef) -> Self {
        Self::with_single_limit(provenance, clock, CHUNK as u64).await
    }
    /// A provider taking one request up to `single_limit` encrypted bytes.
    async fn with_single_limit(provenance: Provenance, clock: ClockRef, single_limit: u64) -> Self {
        Self::with_provider(provenance, clock, single_limit, coven_storage::CloudProvider::Dropbox)
            .await
    }
    /// The same, on the deterministic provider standing in for `provider`.
    async fn with_provider(
        provenance: Provenance,
        clock: ClockRef,
        single_limit: u64,
        provider: coven_storage::CloudProvider,
    ) -> Self {
        let storage = provider_of(provider, &clock, single_limit);
        Self::with_storage(provenance, clock, storage).await
    }
    /// The deterministic provider standing in for S3, keeping each session's
    /// parts by index, so a file's parts go together (§17.9).
    async fn with_parts_together(provenance: Provenance) -> Self {
        let clock = still_clock();
        let storage =
            provider_of(coven_storage::CloudProvider::S3, &clock, CHUNK as u64).independent_parts();
        Self::with_storage(provenance, clock, storage).await
    }
    /// The same, over the provider `storage` builds. The store is a copy of
    /// the one this test process made for `provenance`, opened on `clock`.
    async fn with_storage(
        provenance: Provenance,
        clock: ClockRef,
        storage: coven_storage::test_utils::MemoryStorageBuilder,
    ) -> Self {
        static APP_PROVIDED: tokio::sync::OnceCell<StoreFiles> = tokio::sync::OnceCell::const_new();
        static USER_PROVIDED: tokio::sync::OnceCell<StoreFiles> =
            tokio::sync::OnceCell::const_new();
        let made = match provenance {
            Provenance::AppProvided => &APP_PROVIDED,
            Provenance::UserProvided => &USER_PROVIDED,
        };
        let files = made.get_or_init(|| made_store(namespaces(provenance.clone()))).await;
        Self::over(files, provenance, clock, storage).await
    }
    /// The fixture of a second device beside another fixture's, on a provider
    /// of its own. Its store is made for it, since every copy that `new` opens
    /// is of the same device.
    async fn second_device(provenance: Provenance) -> Self {
        let files = made_store(namespaces(provenance.clone())).await;
        Self::of(&files, provenance).await
    }
    /// The fixture `new` gives, whose store is `made`, a closed store's files.
    async fn of(made: &StoreFiles, provenance: Provenance) -> Self {
        let clock = still_clock();
        let storage = provider_of(coven_storage::CloudProvider::Dropbox, &clock, CHUNK as u64);
        Self::over(made, provenance, clock, storage).await
    }
    /// The same, on `clock` and over the provider `storage` builds.
    async fn over(
        made: &StoreFiles,
        provenance: Provenance,
        clock: ClockRef,
        storage: coven_storage::test_utils::MemoryStorageBuilder,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let ids: IdSourceRef = Arc::new(UuidIds);
        let bugs = coven_foundation::task::HeardBugs::shared();
        let directory = StoreDirectories::new(root.path().to_owned(), bugs.clone())
            .publish_store_files(STORE, made)
            .unwrap();
        let namespaces = namespaces(provenance);
        let database = builder(&directory, &ids, &clock, &namespaces).open().await.unwrap();
        let storage = Arc::new(storage.build().unwrap());
        let send = ready_state();
        let waits = Arc::new(
            coven_sync_base::RetryWaits::open(database.clone(), clock.clone()).await.unwrap(),
        );
        // Sync is started: uploads run only then (§17.4).
        waits.sync_started().await.unwrap();
        let transfers =
            Arc::new(coven_storage::TransferBudget::new(crate::TransferLimits::default()));
        let storage = Arc::new(
            storage
                .with_transfers(transfers.clone())
                .with_publication_gate(send.clone())
                .with_cooldown(waits.clone()),
        );
        let network = coven_foundation::network_watch::TestNetwork::new(true, false);
        let files = paused_files(
            &database,
            &directory,
            storage.clone(),
            send.clone(),
            waits,
            ids.clone(),
            transfers,
            clock.clone(),
            watched(&network),
        )
        .await;
        Self {
            root,
            directory,
            ids,
            clock,
            send,
            database,
            files,
            storage,
            namespaces,
            network,
            bugs,
        }
    }
    /// Write for `device`, as an installation's connection writes for its own
    /// device: the paths of the files it uploads then sit in this
    /// connection's own folder (Appendix E.10). A reopened store keeps it.
    async fn connect_as(&mut self, device: coven_foundation::id_source::DeviceId) {
        self.storage = Arc::new(self.storage.with_device(device));
        self.files
            .set_storage(Some(self.storage.clone()), std::future::ready(Ok(())))
            .await
            .unwrap();
    }

    async fn reopen(&mut self) {
        self.files.close().await;
        self.database.close().await.unwrap();
        self.database = builder(&self.directory, &self.ids, &self.clock, &self.namespaces)
            .open()
            .await
            .unwrap();
        self.send = ready_state();
        let waits = Arc::new(
            coven_sync_base::RetryWaits::open(self.database.clone(), self.clock.clone())
                .await
                .unwrap(),
        );
        waits.sync_started().await.unwrap();
        let transfers =
            Arc::new(coven_storage::TransferBudget::new(crate::TransferLimits::default()));
        self.storage = Arc::new(
            self.storage
                .with_transfers(transfers.clone())
                .with_publication_gate(self.send.clone())
                .with_cooldown(waits.clone()),
        );
        self.files = paused_files(
            &self.database,
            &self.directory,
            self.storage.clone(),
            self.send.clone(),
            waits,
            self.ids.clone(),
            transfers,
            self.clock.clone(),
            watched(&self.network),
        )
        .await;
    }
    /// Stage `bytes` in the namespace named like `table`, and point its row
    /// `id` at the new file.
    async fn attach(&self, table: &str, id: &str, bytes: Vec<u8>) -> FileRef {
        let namespace = table.to_owned();
        let insert = format!(
            "INSERT INTO {table}(id,file) VALUES(?1,?2) ON CONFLICT(id) DO UPDATE SET file=excluded.file"
        );
        let id = id.to_owned();
        let file = self
            .database
            .staged_write::<_, _, _, _, coven_database::DbError>(
                move |batch| Ok(batch.put_file(&namespace, bytes, coven_database::Place::Cloud)),
                move |sql, file| {
                    sql.execute(&insert, (id, file))?;
                    Ok(file)
                },
            )
            .await
            .unwrap();
        self.database.file_ref(file).await.unwrap()
    }
    /// Stage a user's original of these bytes and point row `id` of `files`
    /// at it.
    async fn original(&self, id: &str, bytes: &[u8]) -> FileRef {
        let path = self.root.path().join(id);
        std::fs::write(&path, bytes).unwrap();
        self.original_at(id, &path).await
    }
    /// Stage the user's original at `path` and point row `id` of `files` at
    /// it.
    async fn original_at(&self, id: &str, path: &std::path::Path) -> FileRef {
        let prepared =
            coven_database::prepare_user_file(path, &FileLease::for_test().await, |_| {})
                .await
                .unwrap();
        let id = id.to_owned();
        let file = self
            .database
            .write_as::<_, _, coven_database::DbError>(move |sql| {
                let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
                sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (id, file))?;
                Ok(file)
            })
            .await
            .unwrap();
        self.database.file_ref(file).await.unwrap()
    }
    /// Stage the user's original at `path` on this device only, read whole
    /// once, and point row `id` of `files` at it.
    async fn device_only_original(
        &self,
        id: &str,
        path: &std::path::Path,
    ) -> coven_foundation::id_source::FileId {
        let prepared =
            coven_database::prepare_user_file(path, &FileLease::for_test().await, |_| {})
                .await
                .unwrap();
        let id = id.to_owned();
        self.database
            .write_as::<_, _, coven_database::DbError>(move |sql| {
                let file =
                    sql.put_user_file("files", prepared, coven_database::Place::DeviceOnly)?;
                sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (id, file))?;
                Ok(file)
            })
            .await
            .unwrap()
    }
    async fn drain(&self) {
        self.set_uploads_paused(false).await;
        self.files.inner.drain_uploads_retrying().await.unwrap();
        for upload in self.queue().await.files {
            let file = self.database.file_ref(upload.file).await.unwrap();
            assert_eq!(self.upload_reason(&file).await, None);
        }
    }
    /// Stage these bytes for row `id` of `files` and upload them: the file
    /// is stored, under the id it was staged with.
    async fn uploaded(&self, id: &str, bytes: Vec<u8>) -> FileRef {
        let attached = self.attach("files", id, bytes).await;
        self.drain().await;
        let file = self.database.file_ref(attached.id()).await.unwrap();
        assert!(matches!(file.place(), FilePlace::Cloud { .. }));
        assert!(!self.queued(&file).await);
        file
    }
    /// The upload that switches `file` to the cloud, while it waits.
    async fn upload_of(&self, file: &FileRef) -> Option<FileUpload> {
        self.files
            .inner
            .database
            .uploads()
            .await
            .unwrap()
            .into_iter()
            .find(|upload| upload.files.contains(&file.id()))
    }
    async fn queued(&self, file: &FileRef) -> bool {
        self.upload_of(file).await.is_some()
    }
    /// Where a file's bytes are or go, as its record now stands: its stored
    /// location, or its upload's.
    async fn location(&self, file: &FileRef) -> FileLocation {
        let current = match self.database.file_ref(file.id()).await {
            Ok(current) => current,
            Err(coven_database::DbError::FileAbsent { .. }) => file.clone(),
            Err(error) => panic!("reading the record failed: {error}"),
        };
        match current.place() {
            FilePlace::Cloud { location, .. } => location.clone(),
            FilePlace::DeviceOnly { .. } => {
                self.upload_of(&current).await.expect("an upload stores the file").location
            }
        }
    }
    /// The queue as the app reads it (E7).
    async fn queue(&self) -> UploadQueue {
        self.database.upload_queue_facts(UploadQueue::from_facts).await.unwrap()
    }
    /// The queue as the app's SQL reads it from coven's views (E4), as a
    /// live query.
    fn subscribe_queue(&self) -> coven_database::LiveQuery<ViewedQueue, coven_database::DbError> {
        self.database
            .subscribe(coven_database::test_utils::LiveSql::of(QUEUE, queue_row))
            .process(queue_of)
    }
    /// The same, read once.
    async fn viewed_queue(&self) -> ViewedQueue {
        self.database.read(viewed_queue).await.unwrap()
    }
    /// Every pending record as the app's SQL reads it from `coven_pending`,
    /// as a live query.
    fn subscribe_pending(
        &self,
    ) -> coven_database::LiveQuery<Vec<coven_sync_base::PendingRecord>, coven_database::DbError>
    {
        self.database.subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT record FROM coven_pending ORDER BY position",
            |r| r.get::<_, coven_sync_base::PendingRecord>(0),
        ))
    }
    /// The pending subjects of this device's upload and downloads of a
    /// file's bytes.
    async fn subjects(&self, file: &FileRef) -> [coven_sync_base::PendingSubject; 2] {
        let location = self.location(file).await;
        let (device, object) = (location.uploader(), location.object());
        [
            coven_sync_base::PendingSubject::Upload { device, object },
            coven_sync_base::PendingSubject::Download { device, object },
        ]
    }
    /// This device's pending reasons about its moves, in subject order.
    async fn move_reasons(&self) -> Vec<coven_sync_base::PendingReason> {
        self.database
            .pending::<coven_sync_base::PendingRecord>()
            .await
            .unwrap()
            .into_iter()
            .filter(|record| matches!(record.subject, coven_sync_base::PendingSubject::Move { .. }))
            .map(|record| record.reason)
            .collect()
    }
    /// This device's pending reason about one of its queued files.
    async fn upload_reason(&self, file: &FileRef) -> Option<coven_sync_base::PendingReason> {
        let [subject, _] = self.subjects(file).await;
        self.database
            .pending::<coven_sync_base::PendingRecord>()
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.subject == subject)
            .map(|record| record.reason)
    }
    /// The text of the error the pending record about the file's bytes
    /// keeps as its cause, if any.
    async fn file_cause(&self, file: &FileRef) -> Option<String> {
        let subjects = self.subjects(file).await;
        self.database
            .pending::<coven_sync_base::PendingRecord>()
            .await
            .unwrap()
            .into_iter()
            .find(|record| subjects.contains(&record.subject))
            .and_then(|record| record.cause)
    }
    /// The path of a stored file.
    fn path(&self, file: &FileRef) -> coven_storage::ObjectPath {
        let location = stored(file);
        location.path(self.directory.id())
    }
    async fn close(&self) {
        self.files.close().await;
        self.database.close().await.unwrap();
    }
}
/// Run the storage model's files runner over JSON cases.
fn files_runner(cases: &[serde_json::Value]) -> Vec<serde_json::Value> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let runner = std::env::var("COVEN_FILES_LEAN").expect("Lean files runner");
    let mut child =
        Command::new(runner).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(&serde_json::to_vec(cases).unwrap()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

/// A stored file's location.
fn stored(file: &FileRef) -> &FileLocation {
    match file.place() {
        FilePlace::Cloud { location, .. } => location,
        FilePlace::DeviceOnly { .. } => panic!("the file is not stored"),
    }
}

/// Three synced tables whose rows reference a file each, one per namespace:
/// in `covers`, a file bound to its row (§17.4).
fn tables() -> Vec<SyncedTable> {
    let mut tables: Vec<_> = ["files", "other"]
        .map(|table| {
            SyncedTable::new(table, RowIdentity::SharedKey).file_column(FileColumn::new("file"))
        })
        .into();
    tables.push(
        SyncedTable::new("covers", RowIdentity::SharedKey)
            .file_column(FileColumn::new("file").bound()),
    );
    tables
}

fn builder(
    directory: &StoreDir,
    ids: &IdSourceRef,
    clock: &ClockRef,
    namespaces: &[Namespace],
) -> DatabaseBuilder {
    DatabaseBuilder::new(directory.clone(), coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .id_source(ids.clone())
        .clock(clock.clone())
        .synced_tables(tables())
        .namespaces(namespaces.to_vec())
        .migrations(vec![Migration::addition(
            1,
            "files",
            "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT); CREATE TABLE other(id TEXT NOT NULL PRIMARY KEY,file TEXT); CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        )])
}

#[tokio::test]
async fn ranges_authenticate_cache_batch_and_fail_offline() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let bytes = (0..CHUNK * 30 + 31).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let file = f.uploaded("one", bytes.clone()).await;
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    // Opening reads nothing; a first read elsewhere than chunk zero fetches
    // the header alone, then its chunk (§17.7).
    assert!(f.storage.ranges().await.is_empty());
    assert_eq!(
        stream.read_at(CHUNK as u64 * 4 + 5, 19).await.unwrap(),
        bytes[CHUNK * 4 + 5..CHUNK * 4 + 24]
    );
    let ranges = f.storage.ranges().await;
    assert_eq!(ranges.len(), 2);
    assert_eq!(ranges[0].start(), 0);
    assert_eq!(ranges[0].byte_count(), 11);
    assert_eq!(ranges[1].start(), 11 + 4 * (CHUNK as u64 + 16));
    assert_eq!(ranges[1].byte_count(), CHUNK as u64 + 16);
    let requests = f.storage.request_count();
    assert_eq!(
        stream.read_at(CHUNK as u64 * 4 + 7, 9).await.unwrap(),
        bytes[CHUNK * 4 + 7..CHUNK * 4 + 16]
    );
    assert_eq!(f.storage.request_count(), requests);
    stream.read_at(CHUNK as u64 * 10, CHUNK as u64 * 20).await.unwrap();
    let ranges = f.storage.ranges().await;
    assert!(ranges.iter().all(|range| range.byte_count() <= 1024 * 1024));
    assert_eq!(ranges.len(), 4); // 15 chunks, then five chunks.
    f.storage.set_online(false);
    let Err(FileReadError::Storage(error)) = stream.read_at(0, 1).await else {
        panic!("read discarded the storage failure")
    };
    assert_eq!(error.failure(), coven_storage::StorageFailure::Network);
    assert!(std::error::Error::source(&error).unwrap().is::<std::io::Error>());
    assert_eq!(stream.read_at(CHUNK as u64 * 4, 1).await.unwrap(), bytes[CHUNK * 4..CHUNK * 4 + 1]);
    f.storage.set_online(true);
    let path = f.path(&file);
    f.storage.corrupt_byte(&path, 11 + CHUNK + 16 + 1).await.unwrap();
    assert!(matches!(stream.read_at(CHUNK as u64, 1).await, Err(FileReadError::Integrity { .. })));
    f.close().await;
}

#[tokio::test]
async fn budgets_pins_eviction_and_second_device_reads() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let bytes = vec![51; CHUNK * 3 + 21];
    let file = f.uploaded("first", bytes.clone()).await;
    let second = Fixture::second_device(Provenance::AppProvided).await;
    for write in f.database.test_queued_writes().await.unwrap() {
        coven_sync_base::test_support::apply_write(&second.database, write).await.unwrap();
    }
    let files = Files::new(
        FileDatabase::new(second.database.clone()),
        second.directory.clone(),
        Some(Arc::new(f.storage.with_transfers(second.files.inner.transfers.clone()))),
        second.send.clone(),
        second.files.inner.waits.clone(),
        second.ids.clone(),
        second.files.inner.transfers.clone(),
        coven_foundation::files::FileBudget::for_test(),
        second.clock.clone(),
        coven_foundation::network_watch::NetworkWatch::unwatched().view(),
    );
    let ref2 = second.database.file_ref(file.id()).await.unwrap();
    assert_eq!(files.read_file(&ref2, &FileLease::for_test().await).await.unwrap(), bytes);
    f.database.write(|sql| sql.set_cache_budget("files", 1)).await.unwrap();
    f.files.pin(std::slice::from_ref(&file)).await.unwrap();
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(true)]);
    let progress = f.database.pin_progress(vec![file.clone()]).await.unwrap();
    assert_eq!(progress.files_completed, 1);
    assert_eq!(progress.bytes_cached, file.size());
    let requests = f.storage.request_count();
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), bytes);
    assert_eq!(f.storage.request_count(), requests);
    let id = file.id();
    f.database.write(move |sql| sql.unpin(&[id])).await.unwrap();
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(false)]);
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    stream.read_at(CHUNK as u64, 1).await.unwrap();
    let before = f.storage.request_count();
    let id = file.id();
    f.database.write(move |sql| sql.evict_file(id)).await.unwrap();
    assert_eq!(f.storage.request_count(), before);
    files.close().await;
    second.close().await;
    f.close().await;
}

#[tokio::test]
async fn sequential_reading_starts_read_ahead_and_streams_the_whole_file() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let bytes = vec![69; CHUNK * 20];
    let file = f.uploaded("ahead", bytes.clone()).await;
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    stream.read_at(0, CHUNK as u64).await.unwrap();
    let mut requests = f.storage.subscribe_requests();
    stream.read_at(CHUNK as u64, CHUNK as u64).await.unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let ranges = f.storage.ranges().await;
            if ranges.iter().any(|range| range.start() == 11 + 2 * (CHUNK as u64 + 16)) {
                break;
            }
            requests.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let mut range = stream.read_range(0, bytes.len() as u64).unwrap();
    let mut offset = 0;
    while let Some(part) = range.next().await.unwrap() {
        assert!(part.len() <= 1024 * 1024);
        assert_eq!(part, bytes[offset..offset + part.len()]);
        offset += part.len();
    }
    assert_eq!(offset, bytes.len());
    f.close().await;
}

#[path = "file_upload_abandoned_tests.rs"]
mod abandoned_tests;
#[path = "files_tests/viewed_queue.rs"]
mod viewed_queue;
use viewed_queue::{queue_of, queue_row, viewed_queue, ViewedQueue, QUEUE};
#[path = "file_cache_tests.rs"]
mod cache;
#[path = "file_device_only_tests.rs"]
mod device_only;
#[path = "file_keep_tests.rs"]
mod keep;
#[path = "file_read_partial_tests.rs"]
mod partial_pin;
#[path = "file_read_tests.rs"]
mod read;
#[path = "file_read_parts_tests.rs"]
mod read_parts;
#[path = "file_status_tests.rs"]
mod status;
#[path = "file_storage_tests.rs"]
mod storage_states;
#[path = "file_upload_connections_tests.rs"]
mod upload_connections;
#[path = "file_upload_pool_tests.rs"]
mod upload_pool;
#[path = "file_upload_queue_tests.rs"]
mod upload_queue;
#[path = "file_upload_retry_tests.rs"]
mod upload_retry;
#[path = "file_upload_tests.rs"]
mod uploads;
#[path = "file_read_whole_tests.rs"]
mod whole_pin;

#[tokio::test]
async fn whole_reads_and_pins_check_the_records_hash_after_authenticating_chunks() {
    let a = Fixture::new(Provenance::AppProvided).await;
    let uploaded = a.uploaded("hash", vec![73; CHUNK * 2]).await;
    let b = Fixture::second_device(Provenance::AppProvided).await;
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
    let files = Files::new(
        FileDatabase::new(b.database.clone()),
        b.directory.clone(),
        Some(Arc::new(a.storage.with_transfers(b.files.inner.transfers.clone()))),
        b.send.clone(),
        b.files.inner.waits.clone(),
        b.ids.clone(),
        b.files.inner.transfers.clone(),
        coven_foundation::files::FileBudget::for_test(),
        b.clock.clone(),
        coven_foundation::network_watch::NetworkWatch::unwatched().view(),
    );
    let file = b.database.file_ref(uploaded.id()).await.unwrap();
    let stream = files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    assert_eq!(stream.read_at(23, 1).await.unwrap(), vec![73]);
    assert!(matches!(
        files.read_file(&file, &FileLease::for_test().await).await,
        Err(FileReadError::Integrity { .. })
    ));
    // The read's caller has the refusal; only a pin's is recorded.
    assert!(b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    assert!(matches!(
        files.pin(std::slice::from_ref(&file)).await,
        Err(FileReadError::Integrity { .. })
    ));
    let records = b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(matches!(
        records.as_slice(),
        [coven_sync_base::PendingRecord {
            reason: coven_sync_base::PendingReason::Refused(coven_sync_base::Refusal::ContentHash),
            ..
        }]
    ));
    assert_eq!(stream.read_at(23, 1).await.unwrap(), vec![73]);
    assert_eq!(
        b.database.pending::<coven_sync_base::PendingRecord>().await.unwrap(),
        records,
        "a verified range cannot settle a whole-file hash refusal"
    );
    assert_eq!(b.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(false)]);
    files.close().await;
    b.close().await;
    a.close().await;
}

#[tokio::test]
async fn a_file_from_a_newer_format_requests_an_update() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("future", vec![91; CHUNK]).await;
    let path = f.path(&file);
    let mut bytes = f.storage.read(&path).await.unwrap();
    bytes[1..3].copy_from_slice(&(coven_format::FORMAT_VERSION + 1).to_be_bytes());
    f.storage.delete(&path).await.unwrap();
    f.storage.create(&path, &bytes).await.unwrap();
    // The first read fetches the header with chunk zero and rejects both.
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    let error = match stream.read_at(0, 1).await {
        Ok(_) => panic!("future format was accepted"),
        Err(error) => error,
    };
    assert!(matches!(error, FileReadError::UpdateRequired(_)), "{error}");
    for index in [-1, 0] {
        assert!(f.files.inner.database.cached(&file, index).await.unwrap().is_none());
    }
    f.close().await;
}

/// §17.7: a one-byte uncached file read from offset zero fetches its header
/// and its chunk in one request, caches both, and a later open reads nothing.
#[tokio::test]
async fn a_first_read_from_zero_fetches_the_header_with_the_first_chunks() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("byte", vec![93]).await;
    let requests = f.storage.request_count();
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    assert_eq!(f.storage.request_count(), requests);
    assert_eq!(stream.read_at(0, 1).await.unwrap(), [93]);
    let ranges = f.storage.ranges().await;
    assert_eq!(ranges.len(), 1);
    assert_eq!((ranges[0].start(), ranges[0].byte_count()), (0, 11 + 1 + 16));
    for index in [-1, 0] {
        assert!(f.files.inner.database.cached(&file, index).await.unwrap().is_some());
    }
    let requests = f.storage.request_count();
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), [93]);
    assert_eq!(f.storage.request_count(), requests);
    f.close().await;
}

/// A second device receives the staging write with the file's record, on
/// the staging device only: nothing there can read it, and nothing waits for
/// it. The staging device reads it from its source and reports it uploading.
/// Once the upload completes, one more write switches the record to the
/// cloud, and the second device reads it at once (§17.3, §17.6).
#[tokio::test]
async fn a_file_is_on_its_device_only_until_its_upload_completes() {
    for provenance in [Provenance::AppProvided, Provenance::UserProvided] {
        let a = Fixture::new(provenance.clone()).await;
        let b = Fixture::second_device(provenance.clone()).await;
        a.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
        a.set_uploads_paused(false).await;
        let local = match provenance {
            Provenance::AppProvided => a.attach("files", "waiting", b"content".to_vec()).await,
            Provenance::UserProvided => a.original("waiting", b"content").await,
        };
        let FilePlace::DeviceOnly { device } = local.place() else {
            panic!("a staged file is on its device only");
        };
        let queued = a.files.inner.database.uploads().await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].files, [local.id()]);
        assert!(queued[0].retry.is_none());
        assert_eq!(a.upload_reason(&local).await, None);
        // The staging device reads it from its source, with no storage
        // connected.
        assert_eq!(
            a.files.read_file(&local, &FileLease::for_test().await).await.unwrap(),
            b"content"
        );
        assert_eq!(a.files.file_status(&local).await.unwrap(), FileStatus::Uploading);
        let staging = a.database.test_queued_writes().await.unwrap();
        for write in staging.clone() {
            coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
        }
        // The second device has the record, on the staging device only.
        let remote = b.database.file_ref(local.id()).await.unwrap();
        assert_eq!(remote.place(), FilePlace::DeviceOnly { device });
        assert_eq!(b.files.file_status(&remote).await.unwrap(), FileStatus::DeviceOnly { device });
        assert!(matches!(
            b.files.read_file(&remote, &FileLease::for_test().await).await,
            Err(FileReadError::DeviceOnly { .. })
        ));
        assert!(matches!(
            b.files.pin(std::slice::from_ref(&remote)).await,
            Err(FileReadError::DeviceOnly { .. })
        ));
        assert!(b.files.inner.database.uploads().await.unwrap().is_empty());
        let mut uploads = a.subscribe_queue();
        a.files.set_storage(Some(a.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
        tokio::time::timeout(HANG_GUARD, async {
            while !uploads.next_inline().await.unwrap().unwrap().files.is_empty() {}
        })
        .await
        .unwrap();
        // Completion queued exactly one more write, storing the same file.
        let all = a.database.test_queued_writes().await.unwrap();
        assert_eq!(all.len(), staging.len() + 1);
        let stored_here = a.database.file_ref(local.id()).await.unwrap();
        assert!(matches!(stored_here.place(), FilePlace::Cloud { .. }));
        for write in all.into_iter().skip(staging.len()) {
            coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
        }
        b.files
            .set_storage(
                Some(Arc::new(a.storage.with_transfers(b.files.inner.transfers.clone()))),
                std::future::ready(Ok(())),
            )
            .await
            .unwrap();
        let uploaded = b.database.file_ref(local.id()).await.unwrap();
        assert_eq!(uploaded, stored_here);
        assert_eq!(b.files.file_status(&uploaded).await.unwrap(), FileStatus::Available);
        assert_eq!(
            b.files.read_file(&uploaded, &FileLease::for_test().await).await.unwrap(),
            b"content"
        );
        assert!(b.files.inner.database.uploads().await.unwrap().is_empty());
        b.files.pin(std::slice::from_ref(&uploaded)).await.unwrap();
        let id = uploaded.id();
        b.database.write(move |sql| sql.unpin(&[id])).await.unwrap();
        let id = uploaded.id();
        b.database.write(move |sql| sql.evict_file(id)).await.unwrap();
        assert_eq!(b.database.file_ref(local.id()).await.unwrap(), uploaded);
        assert_eq!(
            b.files.read_file(&uploaded, &FileLease::for_test().await).await.unwrap(),
            b"content"
        );
        b.close().await;
        a.close().await;
    }
}

/// A reference taken while a user's original uploads names the same file
/// once it is stored, and reads then use the cache or storage: changing or
/// removing the original afterwards never reaches it (§17.1, §17.3).
#[tokio::test]
async fn a_reference_taken_while_uploading_reads_storage_once_stored() {
    let f = Fixture::new(Provenance::UserProvided).await;
    let file = f.original("song", b"the staged bytes").await;
    assert!(matches!(file.place(), FilePlace::DeviceOnly { .. }));
    f.drain().await;
    assert!(matches!(
        f.database.file_ref(file.id()).await.unwrap().place(),
        FilePlace::Cloud { .. }
    ));
    let song = f.root.path().join("song");
    std::fs::write(&song, b"changed afterwards, longer").unwrap();
    let id = file.id();
    f.database.write(move |sql| sql.evict_file(id)).await.unwrap();
    let before = f.storage.request_trace().len();
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        b"the staged bytes"
    );
    assert!(f.storage.request_trace().len() > before, "the read used storage");
    std::fs::remove_file(&song).unwrap();
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        b"the staged bytes"
    );
    assert_eq!(f.files.file_status(&file).await.unwrap(), FileStatus::Available);
    f.close().await;
}

/// A store whose reader lock cannot be taken fails a read of a file staged
/// here with `Lock`, not with a missing or damaged file (§17.7).
#[tokio::test]
async fn opening_a_file_whose_store_lock_fails_returns_lock() {
    let f = Fixture::new(Provenance::AppProvided).await;
    f.files.stop_background_for_counts().await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let file = f.attach("files", "waiting", b"kept here".to_vec()).await;
    let readers = f
        .root
        .path()
        .join("stores")
        .join(format!(".{}.readers.lock", StoreId(uuid::Uuid::from_u128(1))));
    std::fs::remove_file(&readers).ok();
    std::fs::create_dir(&readers).unwrap();
    let result = f.files.read_file(&file, &FileLease::for_test().await).await;
    assert!(matches!(result, Err(FileReadError::Lock(_))), "{result:?}");
    std::fs::remove_dir(&readers).unwrap();
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), b"kept here");
    f.close().await;
}

impl Files {
    pub(crate) async fn stop_background_for_counts(&self) {
        // Isolate explicit runs and transfers from the independent workers,
        // retaining the real file owner and its database operations.
        self.worker.stop.send_replace(true);
        if let Some(task) = self.worker.task.lock().await.take() {
            task.ended().await;
        }
    }
}

/// The fixture's file owner, with uploads paused before its worker starts.
/// The worker drains once as it starts, reading the persisted pause; paused
/// only afterwards, that drain could read the setting first and then upload a
/// file the test queues meanwhile.
async fn paused_files(
    database: &StoreDatabase,
    directory: &StoreDir,
    storage: Arc<dyn Storage>,
    send: Arc<coven_sync_base::SequenceState>,
    waits: Arc<coven_sync_base::RetryWaits>,
    ids: IdSourceRef,
    transfers: Arc<coven_storage::TransferBudget>,
    clock: ClockRef,
    network: coven_foundation::network_watch::NetworkView,
) -> Files {
    database.write(|sql| sql.set_uploads_paused(true)).await.unwrap();
    let files = Files::new(
        FileDatabase::new(database.clone()),
        directory.clone(),
        Some(storage),
        send,
        waits,
        ids,
        transfers,
        coven_foundation::files::FileBudget::for_test(),
        clock,
        network,
    );
    // The owner's own copy of the setting, which parts check between sends.
    let owner = files.clone();
    database.write(move |sql| owner.set_uploads_paused(&sql, true)).await.unwrap();
    files
}

/// A view of `network`, as the store's watch would give one.
fn watched(
    network: &coven_foundation::network_watch::TestNetwork,
) -> coven_foundation::network_watch::NetworkView {
    coven_foundation::network_watch::NetworkWatch::start(
        &coven_foundation::network_watch::NetworkSource::Test(network.clone()),
        &(Arc::new(coven_foundation::task::LoggedBugs) as coven_foundation::task::BugSinkRef),
    )
    .unwrap()
    .view()
}

fn ready_state() -> Arc<coven_sync_base::SequenceState> {
    let state = Arc::new(coven_sync_base::SequenceState::new());
    state.registered(true);
    state.set(coven_sync_base::SequenceStatus::Synced { through: 0 });
    state
}
