//! The stores a test opens, and what it needs to name their ids, members and
//! keys, and to follow live queries.

use crate::DatabaseBuilder;
use coven_database_base::{DbError, OpenError, SyncedTable};
use coven_database_transactions::{test_support::store_layout, Migration};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::{StoreDirAccess, StoreLockProbe};
use coven_foundation::{
    files::{StoreDir, StoreFiles},
    id_source::{IdSource, SequentialIds, StoreId},
};

/// A lease of a budget of its own, for a read with no budget to watch.
pub async fn lease() -> coven_foundation::files::FileLease {
    coven_foundation::files::FileLease::for_test().await
}

pub struct TestStore {
    directory: StoreDir,
    _temporary: tempfile::TempDir,
}

pub use coven_database_domains::test_support::{joined, keys, member, store_id, STORE_NAME};

/// `N` stores that a test process makes once and each of its tests copies,
/// with what the making reports of them, such as a snapshot one wrote.
pub struct MadeStores<const N: usize, T = ()>(tokio::sync::OnceCell<([StoreFiles; N], T)>);

impl<const N: usize, T: Clone> MadeStores<N, T> {
    /// Stores not yet made.
    pub const fn new() -> Self {
        Self(tokio::sync::OnceCell::const_new())
    }

    /// Closed copies of the stores that `make` fills on the first call and
    /// returns open. Each copy is the device that `TestStore::with_ids` would
    /// make next from `ids`, so a store the test makes after them is another
    /// device; every call passes ids at the same place in their sequence.
    pub async fn copy(
        &self,
        ids: &dyn IdSource,
        make: impl AsyncFnOnce(&[TestStore; N]) -> ([crate::StoreDatabase; N], T),
    ) -> ([TestStore; N], T) {
        let next = std::array::from_fn(|_| TestStore::with_ids(ids));
        let (files, report) = self
            .0
            .get_or_init(|| async {
                let (databases, report) = make(&next).await;
                for database in databases {
                    database.close().await.unwrap();
                }
                (next.each_ref().map(|store| store.directory.read_files().unwrap()), report)
            })
            .await;
        let copies = files.each_ref().map(TestStore::holding);
        for (copy, next) in copies.iter().zip(&next) {
            assert_eq!(copy.device(), next.device(), "the stores were made from other ids");
        }
        (copies, report.clone())
    }
}

impl TestStore {
    /// A store whose database holds coven's tables and none of an app's, so
    /// its first open runs the app's migrations alone.
    pub fn new() -> Self {
        Self::with_ids(&SequentialIds::new())
    }

    pub fn with_ids(ids: &dyn IdSource) -> Self {
        Self::with_coven_tables(ids, coven_foundation::task::HeardBugs::shared())
    }

    /// A store whose bugs in work nobody waits for go to `bugs`.
    pub fn reporting_to(bugs: coven_foundation::task::BugSinkRef) -> Self {
        Self::with_coven_tables(&SequentialIds::new(), bugs)
    }

    /// A store with no database yet, for a test of what an open makes of a
    /// file coven did not create.
    pub fn without_database() -> Self {
        Self::directory_alone(&SequentialIds::new(), coven_foundation::task::HeardBugs::shared())
    }

    fn with_coven_tables(ids: &dyn IdSource, bugs: coven_foundation::task::BugSinkRef) -> Self {
        let store = Self::directory_alone(ids, bugs);
        coven_database_domains::test_support::copy_coven_tables(&store.database_path());
        store
    }

    fn directory_alone(ids: &dyn IdSource, bugs: coven_foundation::task::BugSinkRef) -> Self {
        let (layout, temporary) = store_layout(bugs);
        // Every test store is a device of the one fixture store that fixture
        // creation entries name. Drawing an id first keeps device ids unchanged.
        ids.new_id();
        let directory = layout.create_store_dir(store_id(), ids).unwrap();
        Self { directory, _temporary: temporary }
    }

    /// A copy of `store`, which is closed.
    pub fn copy_of(store: &TestStore) -> Self {
        Self::holding(&store.directory.read_files().unwrap())
    }

    /// A store holding `files`, a closed store's.
    fn holding(files: &StoreFiles) -> Self {
        let (layout, temporary) = store_layout(coven_foundation::task::HeardBugs::shared());
        let directory = layout.publish_store_files(store_id(), files).unwrap();
        Self { directory, _temporary: temporary }
    }

    pub fn id(&self) -> StoreId {
        self.directory.id()
    }

    pub fn directory(&self) -> StoreDir {
        self.directory.clone()
    }

    /// Told once an open of this store finds an instance of it closing and
    /// waits for that instance to release the store.
    pub fn when_open_waits(&self) -> tokio::sync::oneshot::Receiver<()> {
        coven_foundation::files::when_reached(&coven_foundation::files::writer_lock(
            self.directory.database_path().parent().unwrap(),
            self.id(),
        ))
    }

    pub fn database_path(&self) -> std::path::PathBuf {
        self.directory.database_path()
    }

    /// This store's device.
    pub fn device(&self) -> coven_foundation::id_source::DeviceId {
        self.directory.settings().unwrap().device_id
    }

    /// Record `device` as member `seed`'s, as an applied registration would,
    /// without replaying a log.
    pub fn register(
        database: &crate::StoreDatabase,
        device: coven_foundation::id_source::DeviceId,
        seed: u8,
    ) {
        database.inspect_writer(|db, _| {
            coven_database_domains::test_support::register(db, device, seed)
        });
    }

    /// Supply committed membership for tests of local writes, without replaying a log.
    pub fn join_circle(
        &self,
        database: &crate::StoreDatabase,
        circle: coven_foundation::id_source::CircleId,
    ) {
        let device = self.directory.settings().unwrap().device_id;
        database.inspect_writer(|db, _| {
            coven_database_domains::test_support::join_circle(db, device, circle)
        });
    }

    /// Take this device's member out of `circle`, without replaying a log.
    pub fn leave_circle(
        &self,
        database: &crate::StoreDatabase,
        circle: coven_foundation::id_source::CircleId,
    ) {
        let device = self.directory.settings().unwrap().device_id;
        database.inspect_writer(|db, _| {
            coven_database_domains::test_support::leave_circle(db, device, circle)
        });
    }

    pub fn assert_writer_locked(&self) {
        assert!(matches!(
            self.directory.lock_exclusive(),
            Err(coven_foundation::files::StoreLockError::AlreadyOpen(_))
        ));
    }

    pub fn assert_writer_unlocked(&self) {
        drop(self.directory.lock_exclusive().unwrap());
    }

    pub fn builder(&self, tables: Vec<SyncedTable>, migrations: Vec<Migration>) -> DatabaseBuilder {
        DatabaseBuilder::new(self.directory.clone(), crate::test_utils::BUILD)
            .synced_tables(tables)
            .migrations(migrations)
    }

    pub async fn schema(
        &self,
        tables: Vec<SyncedTable>,
        sql: &'static str,
    ) -> Result<crate::StoreDatabase, OpenError> {
        self.builder(tables, vec![Migration::addition(1, "schema", sql)]).open().await
    }

    /// `builder`, with sync's computations, whose functions coven's setup
    /// lists, and with the fingerprint of coven's setup and `sql`, which the
    /// open checks the store's schema against.
    pub fn checked_builder(
        &self,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
        sql: &[&str],
    ) -> DatabaseBuilder {
        self.builder(tables, migrations)
            .sync_functions(crate::test_support::sync_functions())
            .compiled_schema(&compiled(&[fingerprint(sql)]))
    }

    /// `schema`, opened by `checked_builder` with `sql` as the whole of the
    /// app's setup.
    pub async fn checked_schema(
        &self,
        tables: Vec<SyncedTable>,
        sql: &'static str,
    ) -> Result<crate::StoreDatabase, OpenError> {
        self.checked_builder(tables, vec![Migration::addition(1, "schema", sql)], &[sql])
            .open()
            .await
    }
}

pub use coven_database_transactions::test_support::{
    compiled, database_error, fingerprint, text_key,
};

/// The store audience's row of `table` whose single text key is `id`.
pub fn store_row(table: &str, id: &str) -> coven_merge::RowId {
    coven_merge::RowId {
        table: table.into(),
        key: text_key(id),
        audience: coven_merge::Audience::Store,
    }
}

/// A live query's next result, failing a test it doesn't answer within five
/// seconds or after it closes.
pub async fn next_result<T, E>(query: &mut coven_database_base::LiveQuery<T, E>) -> Result<T, E>
where
    T: Clone + PartialEq + Send + 'static,
    E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
{
    tokio::time::timeout(HANG_GUARD, query.next_inline())
        .await
        .expect("the live query answers in time")
        .expect("the live query is open")
}

/// A live query's next value, failing a test it doesn't answer or answers
/// with an error.
pub async fn next<T, E>(query: &mut coven_database_base::LiveQuery<T, E>) -> T
where
    T: Clone + PartialEq + Send + 'static,
    E: From<DbError> + coven_foundation::task::CarriesBug + std::fmt::Debug + Send + 'static,
{
    next_result(query).await.unwrap()
}

/// A place where a test's live query stops as it reads a row, until the test
/// lets it go on. The test and the query's row reader share it.
pub struct Gate(std::sync::Mutex<Option<Stop>>);

/// The channels of one stop at a `Gate`: the query says it stopped on the
/// first, and goes on when the second answers.
type Stop = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

impl Gate {
    pub fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self(std::sync::Mutex::new(None)))
    }

    /// Make the next row read stop at the gate. The query stops once and
    /// says so on the receiver, and goes on when the sender sends.
    pub fn close(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *self.0.lock().unwrap() = Some((entered, released));
        (entry, release)
    }

    /// Stop here if the gate is closed, and open it.
    pub fn pass(&self) {
        let stop = self.0.lock().unwrap().take();
        if let Some((entered, released)) = stop {
            entered.send(()).unwrap();
            released.recv_timeout(HANG_GUARD).unwrap();
        }
    }
}

/// Run `opening` until `waits` tells that it waits for a closing instance of
/// its store, failing if it finishes first.
pub async fn until_waiting<F: std::future::Future>(
    opening: &mut std::pin::Pin<Box<F>>,
    waits: tokio::sync::oneshot::Receiver<()>,
) {
    tokio::select! {
        biased;
        waited = coven_foundation::clock::within(waits) => {
            waited.expect("the open waits").unwrap();
        }
        _ = opening.as_mut() => panic!("the open finished without waiting"),
    }
}

/// The device `database` writes as.
pub fn local_device(database: &crate::StoreDatabase) -> coven_foundation::id_source::DeviceId {
    database.local_device().unwrap()
}

/// Nothing is left of any staging of `database`: no record, no file, and no
/// database attached to the writer.
pub async fn assert_no_staging(database: &crate::StoreDatabase) {
    assert_eq!(database.staged_snapshot_records().await.unwrap(), 0);
    let attached = database.inspect_writer(|db, _| {
        db.query("SELECT name,file FROM pragma_database_list WHERE name!='temp'", [], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
    });
    let [(_, main)] = attached.as_slice() else { panic!("the writer has {attached:?}") };
    let directory = std::path::Path::new(main).parent().unwrap();
    assert_eq!(staging_files_in(directory), [""; 0]);
}

/// The names of the staging files in the store at `directory` (§16.2).
pub fn staging_files(directory: &StoreDir) -> Vec<String> {
    staging_files_in(directory.staging_database_path(0).parent().unwrap())
}

fn staging_files_in(folder: &std::path::Path) -> Vec<String> {
    let entries = std::fs::read_dir(folder).unwrap();
    let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    names.filter(|name| name.starts_with("snapshots-")).collect()
}
