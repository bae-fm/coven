//! A database of coven's tables and a test's own tables, for a test of a
//! module that works on app rows.

use crate::files::reserved_names::ReservedNames;
use crate::sql::before_commit::BeforeCommits;
use crate::sql::memory_facts::ProcessFacts;
use crate::{SqlFunctions, SyncFunctions};
use coven_database_base::app_host_tables::AppHostTables;
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::{SharedTables, StoreSql};
use coven_database_base::store_call::{StoreCall, TestRecords};
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{BuildId, DbError, SqliteSettings, SyncedTable};
use coven_foundation::id_source::DeviceId;
use sqlive::{Database, Options, PolicyError};
use std::path::Path;
use std::sync::Arc;

/// A database of coven's tables and the tables a test declares, opened as a
/// store opens one: coven's functions and views, a writer that records its
/// commits, then the test's tables. What a write of the store needs from the
/// process comes with it.
pub struct AppStore {
    /// The database, whose writer records its commits.
    pub database: Database<CovenPolicy>,
    /// The declarations of the test's tables, read over the schema.
    pub schema: WriteSchema,
    /// The device that writes.
    pub device: DeviceId,
    /// The process's facts, which coven's views read.
    pub facts: ProcessFacts,
    /// The names of copies reserved in the store.
    pub reservations: ReservedNames,
    /// The app's before-commit function, which the store has none of.
    pub before_commit: BeforeCommits,
    tests: TestRecords,
    _directory: Option<tempfile::TempDir>,
}

/// What a store opens with besides its tables: the functions and facts its
/// connections register, and SQLite's settings.
#[derive(Default)]
pub struct AppStoreSetup {
    /// The app's SQL functions.
    pub functions: SqlFunctions,
    /// Sync's computations, which coven's views call.
    pub sync_functions: Option<SyncFunctions>,
    /// The app's host table declarations.
    pub host_tables: AppHostTables,
    /// SQLite's settings.
    pub settings: SqliteSettings,
}

impl AppStore {
    /// Open a database of coven's tables and the tables `schema_sql` creates,
    /// of which `tables` declares the ones that sync.
    pub fn open(tables: Vec<SyncedTable>, schema_sql: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store.db");
        super::copy_coven_tables(&path);
        let (mut store, ()) = Self::open_at(
            &path,
            tables,
            AppStoreSetup::default(),
            |writer, _, _, tables| -> Result<(Schema, ()), DbError> {
                // What the app's migrations and the open do: create the
                // tables, register their columns and keys, and prepare the
                // write schema over them.
                let schema = writer.transaction(|db| {
                    db.app_batch(schema_sql)?;
                    let listed = db.main_tables()?;
                    let schema = Schema::listed(db, &listed)?
                        .with_files(&coven_database_base::file_table::declared(tables));
                    coven_database_base::row_queries::register_schema(db, &schema, tables)?;
                    db.refresh_policy(sqlive::Refresh::Listed(&listed))?;
                    Ok::<_, DbError>(schema)
                })?;
                Ok((schema, ()))
            },
        )
        .unwrap();
        store._directory = Some(directory);
        store
    }

    /// Open the store's database at `database`, a file that outlives the
    /// store, as a store opens one: coven's functions and views, a writer
    /// that records its commits, then what `prepare` makes of the schema.
    /// `prepare`, which gets the listing of the tables that the database's
    /// connections share, returns the schema it leaves over the declarations
    /// `tables`, with whatever else it reports. Opening the same file again,
    /// once the earlier store closed, finds the earlier store's database.
    pub fn open_at<T, E>(
        database: &Path,
        tables: Vec<SyncedTable>,
        setup: AppStoreSetup,
        prepare: impl FnOnce(
            &mut StoreSql,
            &StoreCall<'_>,
            &Arc<SharedTables>,
            &[SyncedTable],
        ) -> Result<(Schema, T), E>,
    ) -> Result<(Self, T), E>
    where
        E: From<DbError> + From<PolicyError<CovenPolicy>>,
    {
        let handle = StoreHandle::recording_all(coven_foundation::task::HeardBugs::shared());
        let device = DeviceId(1);
        let facts = ProcessFacts::new(handle.clone(), &setup.host_tables).map_err(DbError::from)?;
        let views = {
            let facts = facts.clone();
            crate::sql::connection_setup::owned_views(device, facts, setup.sync_functions)
        };
        let connection_setup =
            crate::sql::connection_setup::owned_setup(setup.functions, Some(views));
        let recorded = coven_database_base::file_table::synced(&tables)
            .iter()
            .map(|table| table.name.to_ascii_lowercase())
            .collect();
        let shared = Arc::new(SharedTables::new());
        let policy_shared = Arc::clone(&shared);
        let policy_tables = tables.clone();
        let host_tables = setup.host_tables;
        let tests = TestRecords::new();
        let (database, (schema, reported)) = Database::open_with(
            database,
            handle.clone(),
            Options {
                settings: setup.settings,
                readers: std::num::NonZeroUsize::MIN,
                prepare_on_reader: false,
                policy: Arc::new(move || {
                    CovenPolicy::sharing(&policy_tables, &policy_shared)
                        .reading_host_tables(&host_tables)
                }),
                setup: connection_setup,
                capture: Some(recorded),
                checkpoint_pages: None,
                statistics: false,
            },
            |writer: &mut StoreSql| -> Result<(WriteSchema, T), E> {
                let call = StoreCall::new(None, Some(BuildId(1)), &tests);
                let (schema, reported) = prepare(writer, &call, &shared, &tables)?;
                let schema = WriteSchema::of(writer, &call, tables.clone(), schema)?;
                coven_database_base::write_schema::prepare_evaluators(writer, &schema)?;
                Ok((schema, reported))
            },
        )?;
        let store = Self {
            database,
            schema,
            device,
            facts,
            reservations: ReservedNames::new(handle),
            before_commit: BeforeCommits::default(),
            tests,
            _directory: None,
        };
        Ok((store, reported))
    }

    /// Close the database's connections. Opening its file again finds what
    /// the store committed.
    pub fn close(self) {
        let failures = self.database.close();
        assert!(failures.is_empty(), "closing the store failed: {failures:?}");
    }

    /// Run `run` on the writer, in a call that knows this store's device, as
    /// the store runs a write.
    pub fn on_writer<R>(&self, run: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> R) -> R {
        self.database.host(|writer| {
            let device = writer.observes_commits().then_some(self.device);
            run(writer, &StoreCall::new(device, Some(BuildId(1)), &self.tests))
        })
    }

    /// Run `run` inside one write of the writer: a transaction that commits
    /// when `run` returns, with the call it runs in and the declarations of
    /// the test's tables.
    pub fn in_write<R>(&self, run: impl FnOnce(&StoreSql, &StoreCall<'_>, &WriteSchema) -> R) -> R {
        self.on_writer(|writer, call| {
            writer.transaction(|db| Ok::<_, DbError>(run(db, call, &self.schema))).unwrap()
        })
    }
}
