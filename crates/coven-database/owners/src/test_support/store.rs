//! The stores a test opens, and what it needs to name their ids, members and
//! keys, and to follow live queries.

use crate::DatabaseBuilder;
use coven_database_base::{DbError, OpenError, SyncedTable};
use coven_database_transactions::Migration;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::{StoreDirAccess, StoreLockProbe};
use coven_foundation::{
    files::{StoreDir, StoreDirectories},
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

/// The store name chosen by fixture creation entries.
pub const STORE_NAME: &str = "database tests";

/// The id of [`TestStore::new`]'s store, which fixture creation entries name.
pub fn store_id() -> StoreId {
    StoreId(SequentialIds::new().new_id())
}

pub fn keys(seed: u8) -> coven_format::admin::MemberPublicKeys {
    coven_format::test_utils::keys_from_seed(seed).public_keys()
}
pub fn member(seed: u8) -> coven_foundation::id_source::MemberId {
    coven_foundation::id_source::MemberId(uuid::Uuid::from_bytes([seed; 16]))
}
/// What member `seed`'s admission recorded: a name, and a private circle
/// whose id is `seed` repeated.
pub fn joined(seed: u8) -> coven_database_base::Joined {
    coven_database_base::Joined {
        person: Some(format!("Person {seed}")),
        circle: coven_foundation::id_source::CircleId(uuid::Uuid::from_bytes([seed; 16])),
    }
}

impl TestStore {
    pub fn new() -> Self {
        Self::with_ids(&SequentialIds::new())
    }

    pub fn with_ids(ids: &dyn IdSource) -> Self {
        Self::made(ids, coven_foundation::task::HeardBugs::shared())
    }

    /// A store whose bugs in work nobody waits for go to `bugs`.
    pub fn reporting_to(bugs: coven_foundation::task::BugSinkRef) -> Self {
        Self::made(&SequentialIds::new(), bugs)
    }

    fn made(ids: &dyn IdSource, bugs: coven_foundation::task::BugSinkRef) -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let layout = StoreDirectories::new(temporary.path().to_owned(), bugs);
        // Every test store is a device of the one fixture store that fixture
        // creation entries name. Drawing an id first keeps device ids unchanged.
        ids.new_id();
        let directory = layout.create_store_dir(store_id(), ids).unwrap();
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
        let member = crate::test_support::member(seed);
        database.inspect_writer(|db, _| {
            db.transaction(|db| {
                let mut state = coven_database_domains::store::store_state_tables::read(db)?;
                state.members.entry(member).or_insert(
                    coven_database_base::store_state::StoreMember {
                        keys: crate::test_support::keys(seed),
                        keys_by: coven_foundation::id_source::DeviceId(1),
                        access: Some(coven_format::MemberAccess::S3AccessKey {
                            access_key_id: format!("fixture-key-{seed}"),
                        }),
                        role: coven_format::admin::MemberRole::Member,
                        removed: false,
                        joined: crate::test_support::joined(seed),
                    },
                );
                state.devices.entry(device).or_insert(
                    coven_database_base::store_state::StoreDevice {
                        member,
                        name: "Device".into(),
                        state: coven_database_base::store_state::DeviceState::Active,
                    },
                );
                coven_database_domains::store::store_state_tables::replace(db, &state)
            })
            .unwrap();
        });
    }

    /// Supply committed membership for tests of local writes, without replaying a log.
    pub fn join_circle(
        &self,
        database: &crate::StoreDatabase,
        circle: coven_foundation::id_source::CircleId,
    ) {
        let device = self.directory.settings().unwrap().device_id;
        let member = crate::test_support::member(1);
        database.inspect_writer(|db, _| {
            db.transaction(|db| {
                let mut state = coven_database_domains::store::store_state_tables::read(db)?;
                state.members.entry(member).or_insert(
                    coven_database_base::store_state::StoreMember {
                        keys: crate::test_support::keys(1),
                        keys_by: coven_foundation::id_source::DeviceId(1),
                        access: Some(coven_format::MemberAccess::S3AccessKey {
                            access_key_id: "fixture-access-key".into(),
                        }),
                        role: coven_format::admin::MemberRole::Admin,
                        removed: false,
                        joined: crate::test_support::joined(1),
                    },
                );
                let device = state.devices.entry(device).or_insert(
                    coven_database_base::store_state::StoreDevice {
                        member,
                        name: "Local device".into(),
                        state: coven_database_base::store_state::DeviceState::Active,
                    },
                );
                let member = device.member;
                state
                    .circles
                    .entry(circle)
                    .or_insert(coven_database_base::store_state::StoreCircle {
                        name: "Circle".into(),
                        members: std::collections::BTreeSet::new(),
                        base: 0,
                    })
                    .members
                    .insert(member);
                coven_database_domains::store::store_state_tables::replace(db, &state)
            })
            .unwrap();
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
            .compiled_schema(&[fingerprint(sql)])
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

/// The schema fingerprint an app's build writes for its setup: coven's own,
/// then `sql`.
pub fn fingerprint(sql: &[&str]) -> &'static str {
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.extend(sql.iter().map(|text| (*text).to_owned()));
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    Box::leak(probe.fingerprint().encode().into_boxed_str())
}

/// A row key as coven encodes a single text primary key (format.md D3).
pub fn text_key(id: &str) -> Vec<u8> {
    coven_format::key::encode_key(&[coven_format::value::Value::Text(id.into())]).unwrap()
}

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

pub fn database_error(error: OpenError) -> DbError {
    match error {
        OpenError::Database(error) => error,
        OpenError::Migration(coven_database_base::MigrationError::Failed { source, .. }) => *source,
        error => panic!("expected database error, received {error:?}"),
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
