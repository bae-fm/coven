//! A store that opens by running an app's migrations, with no owner around it.

use crate::migrations::audience_database::AudienceDatabase;
use crate::migrations::migration::MigrationOperation;
use crate::migrations::migration_run::{Installation, MigrationOrigin};
use crate::migrations::schema_preparation::{prepare_schema, Preparation};
use crate::{Migration, MigrationOutcome};
use coven_database_base::app_host_tables::AppHostTables;
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::store_call::{outside_store, StoreCall};
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::{
    CompiledSchema, DbError, OpenError, OpenStep, SqliteSettings, SyncedTable,
};
use coven_database_domains::sql::before_commit::BeforeCommits;
use coven_database_domains::test_support::{store_id, AppStore, AppStoreSetup};
use coven_database_domains::{SqlFunctions, SyncFunctions};
use coven_foundation::clock::{ClockRef, SystemClock};
use coven_foundation::files::{StoreDir, StoreDirAccess, StoreDirectories, StoreFiles};
use coven_foundation::id_source::{DeviceId, IdSource, SequentialIds};
use coven_foundation::progress::{ProgressChannel, ProgressReport};
use coven_foundation::task::{BugSinkRef, HeardBugs};
use sqlive::{Database, Options};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

/// A store's folder, which an app's migrations open again and again.
pub struct MigrationStore {
    directory: StoreDir,
    _temporary: tempfile::TempDir,
}

/// A store that a test process makes once and each of its tests copies.
pub struct MadeStore(OnceLock<StoreFiles>);

impl MadeStore {
    /// A store not yet made.
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// A closed copy of the store `make` fills in a new one, on the first
    /// call, and returns open.
    pub fn copy(&self, make: impl FnOnce(&MigrationStore) -> Migrated) -> MigrationStore {
        let files = self.0.get_or_init(|| {
            let store = MigrationStore::new();
            make(&store).close();
            store.directory.read_files().unwrap()
        });
        let (layout, temporary) = store_layout(HeardBugs::shared());
        let directory = layout.publish_store_files(store_id(), files).unwrap();
        MigrationStore { directory, _temporary: temporary }
    }
}

/// A temporary folder that takes one store, whose bugs go to `bugs`.
pub fn store_layout(bugs: BugSinkRef) -> (StoreDirectories, tempfile::TempDir) {
    let temporary = tempfile::tempdir().unwrap();
    (StoreDirectories::new(temporary.path().to_owned(), bugs), temporary)
}

impl MigrationStore {
    /// A store whose database holds coven's tables and none of the app's.
    pub fn new() -> Self {
        let (layout, temporary) = store_layout(HeardBugs::shared());
        let ids = SequentialIds::new();
        // The id the owners' test stores draw first, so a store's folder
        // names match theirs.
        ids.new_id();
        let directory = layout.create_store_dir(store_id(), &ids).unwrap();
        coven_database_domains::test_support::copy_coven_tables(&directory.database_path());
        Self { directory, _temporary: temporary }
    }

    /// The store's folder.
    pub fn directory(&self) -> StoreDir {
        self.directory.clone()
    }

    /// The store's database file.
    pub fn database_path(&self) -> PathBuf {
        self.directory.database_path()
    }

    /// The store opened with `sql` as its one migration, and `tables`
    /// declared to sync.
    pub fn schema(
        &self,
        tables: Vec<SyncedTable>,
        sql: &'static str,
    ) -> Result<Migrated, OpenError> {
        self.migrate(tables, vec![Migration::addition(1, "schema", sql)]).open()
    }

    /// An open of the store that runs `migrations`, with `tables` declared
    /// to sync.
    pub fn migrate(&self, tables: Vec<SyncedTable>, migrations: Vec<Migration>) -> Migrate<'_> {
        Migrate {
            store: self,
            tables,
            migrations,
            operation: None,
            before_commit: BeforeCommits::default(),
            functions: SqlFunctions::default(),
            sync_functions: None,
            compiled_schema: None,
            host_tables: Vec::new(),
            clock: Arc::new(SystemClock),
            installation: Installation::Own,
            settings: SqliteSettings::default(),
        }
    }
}

impl Default for MigrationStore {
    fn default() -> Self {
        Self::new()
    }
}

/// How one open of a store prepares its schema.
pub struct Migrate<'a> {
    store: &'a MigrationStore,
    tables: Vec<SyncedTable>,
    migrations: Vec<Migration>,
    operation: Option<Box<MigrationOperation>>,
    before_commit: BeforeCommits,
    functions: SqlFunctions,
    sync_functions: Option<SyncFunctions>,
    compiled_schema: Option<CompiledSchema>,
    host_tables: Vec<&'static str>,
    clock: ClockRef,
    installation: Installation,
    settings: SqliteSettings,
}

impl Migrate<'_> {
    /// Journal a raise to a version as `operation` says.
    pub fn migration_operation(
        mut self,
        operation: impl Fn(u32) -> Result<coven_database_domains::NewOperation, DbError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.operation = Some(Box::new(operation));
        self
    }

    /// Run `before_commit` for each change of the tables it names.
    pub fn before_commit(
        mut self,
        tables: &[&'static str],
        before_commit: impl Fn(&coven_database_domains::CommitSql<'_>) -> Result<(), DbError>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.before_commit.register(tables, Box::new(before_commit));
        self
    }

    /// Register the app's SQL functions on each connection.
    pub fn sql_functions(mut self, functions: SqlFunctions) -> Self {
        self.functions = functions;
        self
    }

    /// Register sync's computations, which coven's views call.
    pub fn sync_functions(mut self, functions: SyncFunctions) -> Self {
        self.sync_functions = Some(functions);
        self
    }

    /// Check the schema against the one the app's build compiled against.
    pub fn compiled_schema(mut self, schema: &CompiledSchema) -> Self {
        self.compiled_schema = Some(schema.clone());
        self
    }

    /// Declare the app's host tables.
    pub fn host_tables(mut self, declarations: &[&'static str]) -> Self {
        self.host_tables = declarations.to_vec();
        self
    }

    /// Open as a join, a restore or a reset does: the store this device loads
    /// next replaces its state, so it makes no migration write (§18.4).
    pub fn loading(mut self) -> Self {
        self.installation = Installation::Loading;
        self
    }

    /// Read the time from `clock`.
    pub fn clock(mut self, clock: ClockRef) -> Self {
        self.clock = clock;
        self
    }

    /// Open the store, running the migrations it has not run: the writer,
    /// then the schema the app's declarations read over it.
    pub fn open(self) -> Result<Migrated, OpenError> {
        let device = DeviceId(1);
        let host_tables = AppHostTables::check(&self.host_tables).map_err(DbError::from)?;
        let setup = AppStoreSetup {
            functions: self.functions.clone(),
            sync_functions: self.sync_functions.clone(),
            host_tables: host_tables.clone(),
            settings: self.settings.clone(),
        };
        let observer = StoreHandle::recording_all(HeardBugs::shared());
        let progress = ProgressChannel::<OpenStep>::new();
        let directory = &self.store.directory;
        let (store, outcomes) = AppStore::open_at(
            &self.store.database_path(),
            self.tables.clone(),
            setup,
            |writer, call, shared, tables| -> Result<(_, Vec<MigrationOutcome>), OpenError> {
                let mut progress = ProgressReport::of(&progress, self.clock.clone());
                let (outcomes, schema) = prepare_schema(
                    writer,
                    call,
                    shared,
                    tables,
                    &self.migrations,
                    &self.functions.versions(),
                    self.compiled_schema.as_ref(),
                    Preparation::Writable {
                        fills: &[],
                        waits: None,
                        author: MigrationOrigin(device, self.clock.now(), self.installation),
                        operation: self.operation.as_deref(),
                        audiences: &|live, listed| {
                            AudienceDatabase::stage(
                                directory,
                                &self.settings,
                                &self.functions,
                                self.sync_functions.as_ref(),
                                &observer,
                                &host_tables,
                                device,
                                tables,
                                live,
                                listed,
                                shared,
                            )
                        },
                        before_commit: &self.before_commit,
                    },
                    &mut progress,
                )?;
                Ok((schema, outcomes))
            },
        )?;
        Ok(Migrated { store, outcomes })
    }

    /// Open the store as a reader does: no migration runs, and the schema
    /// must already be at the newest version.
    pub fn open_read_only(self) -> Result<ReadOnlyStore, OpenError> {
        let device = DeviceId(1);
        let host_tables = AppHostTables::check(&self.host_tables).map_err(DbError::from)?;
        let observer = StoreHandle::recording_all(HeardBugs::shared());
        let facts = coven_database_domains::sql::memory_facts::ProcessFacts::new(
            observer.clone(),
            &host_tables,
        )
        .map_err(DbError::from)?;
        let views = coven_database_domains::sql::connection_setup::owned_views(
            device,
            facts,
            self.sync_functions.clone(),
        );
        let connection_setup = coven_database_domains::sql::connection_setup::owned_setup(
            self.functions.clone(),
            Some(views),
        );
        let shared = Arc::new(coven_database_base::sqlite::SharedTables::new());
        let policy_shared = Arc::clone(&shared);
        let policy_tables = self.tables.clone();
        let progress = ProgressChannel::<OpenStep>::new();
        let (database, ()) = Database::open_with(
            &self.store.database_path(),
            observer,
            Options {
                settings: self.settings.clone(),
                readers: std::num::NonZeroUsize::MIN,
                prepare_on_reader: true,
                policy: Arc::new(move || {
                    CovenPolicy::sharing(&policy_tables, &policy_shared)
                        .reading_host_tables(&host_tables)
                }),
                setup: connection_setup,
                capture: None,
                checkpoint_pages: None,
                statistics: false,
            },
            |first| -> Result<(), OpenError> {
                outside_store(|call| {
                    prepare_schema(
                        first,
                        call,
                        &shared,
                        &self.tables,
                        &self.migrations,
                        &self.functions.versions(),
                        self.compiled_schema.as_ref(),
                        Preparation::ReadOnly { before_commit: &self.before_commit },
                        &mut ProgressReport::of(&progress, self.clock.clone()),
                    )
                    .map(|_| ())
                })
            },
        )?;
        Ok(ReadOnlyStore { database })
    }
}

/// A store whose open ran its migrations.
pub struct Migrated {
    /// The store's database, over the schema the migrations left.
    pub store: AppStore,
    /// The migrations this open committed, each classified.
    pub outcomes: Vec<MigrationOutcome>,
}

impl Migrated {
    /// The version the store's schema has reached.
    pub fn schema_version(&self) -> u32 {
        self.store.on_writer(|writer, call| {
            coven_database_base::transaction_constants::schema_version(writer, call).unwrap()
        })
    }

    /// Close the store, so that the next open finds what it committed.
    pub fn close(self) {
        self.store.close();
    }

    /// Make this store's device the creator of a store.
    pub fn connect(&self) {
        self.store.on_writer(|writer, _| {
            coven_database_domains::test_support::create_store(writer, self.store.device)
        });
    }

    /// Record the device as a member of `circle`.
    pub fn join_circle(&self, circle: coven_foundation::id_source::CircleId) {
        self.store.on_writer(|writer, _| {
            coven_database_domains::test_support::join_circle(writer, self.store.device, circle)
        });
    }

    /// Run `sql` as one local write.
    pub fn sql(&self, sql: &str) -> Result<(), DbError> {
        crate::test_support::local_write(&self.store, |files| {
            files.execute_batch(sql)?;
            Ok::<_, DbError>(())
        })
    }

    /// The number of rows of `table`.
    pub fn count(&self, table: &str) -> i64 {
        self.store.on_writer(|writer, _| {
            writer.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)).unwrap()
        })
    }

    /// The upload queue's records, exactly as they upload.
    pub fn records(&self) -> Vec<coven_format::write::WriteRecord> {
        self.store
            .on_writer(|writer, _| {
                writer
                    .query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| {
                        r.get::<_, Vec<u8>>(0)
                    })
                    .unwrap()
            })
            .into_iter()
            .map(|bytes| coven_format::write_stream::decode_plaintext(&bytes).unwrap())
            .collect()
    }
}

/// A row key as coven encodes a single text primary key (format.md D3).
pub fn text_key(id: &str) -> Vec<u8> {
    coven_format::key::encode_key(&[coven_format::value::Value::Text(id.into())]).unwrap()
}

/// A store opened to read, which ran no migration.
pub struct ReadOnlyStore {
    database: Database<CovenPolicy>,
}

impl ReadOnlyStore {
    /// The version the store's schema has reached.
    pub fn schema_version(&self) -> u32 {
        self.database.host(|reader| {
            outside_store(|call: &StoreCall<'_>| {
                coven_database_base::transaction_constants::schema_version(reader, call)
            })
            .unwrap()
        })
    }

    /// The statements the open's checks ran, on its first reader.
    #[cfg(test)]
    pub fn checked_statements(&self) -> Vec<sqlive::ProfiledStatement> {
        self.database.reader().unwrap().host(|reader| reader.profiled_statements())
    }

    /// Close the store.
    pub fn close(self) {
        let failures = self.database.close();
        assert!(failures.is_empty(), "closing the store failed: {failures:?}");
    }
}

/// The error of a failed open that names the database's: the open's own, or
/// the one a migration failed with.
pub fn database_error(error: OpenError) -> DbError {
    match error {
        OpenError::Database(error) => error,
        OpenError::Migration(coven_database_base::MigrationError::Failed { source, .. }) => *source,
        error => panic!("expected database error, received {error:?}"),
    }
}

/// The notes table, and a table of rows that stay on the device.
pub const NOTES: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT ''); CREATE TABLE local_rows(id TEXT NOT NULL PRIMARY KEY);";

/// The declaration of `NOTES`' synced table.
pub fn notes() -> Vec<SyncedTable> {
    vec![SyncedTable::new("notes", coven_database_base::RowIdentity::SharedKey)]
}

/// The declaration of a notes table whose keys are UUIDs.
pub fn notes_tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("notes", coven_database_base::RowIdentity::IndependentUuid)]
}

/// The migration that creates that table.
pub fn notes_migrations() -> Vec<Migration> {
    vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '')",
    )]
}

/// The schema fingerprint an app's build writes for its setup: coven's own,
/// then `sql`.
pub fn fingerprint(sql: &[&str]) -> &'static str {
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.extend(sql.iter().map(|text| (*text).to_owned()));
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    Box::leak(probe.fingerprint().encode().into_boxed_str())
}

/// The schema that the fingerprint `texts` of an app's build give together.
pub fn compiled(texts: &[&str]) -> CompiledSchema {
    CompiledSchema::new(texts).unwrap()
}
