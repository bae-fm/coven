//! Compose locked writers and read-only connections at the database boundary.

use super::*;
use coven_database_base::sqlite::StoreSql;
use coven_foundation::files::StoreDirAccess;
use sqlive::{Database, Options};
use std::num::NonZeroUsize;

/// The read-only connections of a store's database beside its writer.
const READERS: NonZeroUsize = NonZeroUsize::new(4).expect("four is not zero");

use coven_database_base::{AutoVacuum, CompiledSchema, OpenError, OpenStep};
use coven_database_domains::NewOperation;
use coven_database_transactions::migrations::migration::MigrationOperation;
use coven_foundation::progress::{ProgressChannel, ProgressReport, ProgressWatch};

/// What opening the store took that a rebuild needs again: the app's
/// newest table declarations, migrations, namespaces, SQLite choices and
/// host tables (§18.3).
#[derive(Clone)]
pub(crate) struct OpenInputs {
    pub(crate) tables: Vec<SyncedTable>,
    pub(crate) migrations: Vec<Migration>,
    pub(crate) namespaces: Vec<coven_database_base::Namespace>,
    pub(crate) sqlite: coven_database_base::SqliteSettings,
    pub(crate) functions: coven_database_domains::SqlFunctions,
    pub(crate) sync_functions: Option<coven_database_domains::SyncFunctions>,
    pub(crate) host_tables: Vec<&'static str>,
    pub(crate) build: coven_database_base::BuildId,
}

impl OpenInputs {
    /// The versions of the app's breaking migrations, in order.
    pub(crate) fn breaking(&self) -> Vec<u32> {
        use coven_database_transactions::migrations::migration::MigrationKind;
        self.migrations
            .iter()
            .filter(|migration| matches!(migration.kind, MigrationKind::Breaking(_)))
            .map(|migration| migration.version)
            .collect()
    }
}

/// Choices needed to open the database part of a store.
pub struct DatabaseBuilder {
    directory: StoreDir,
    build: coven_database_base::BuildId,
    tables: Option<Vec<SyncedTable>>,
    namespaces: Vec<coven_database_base::Namespace>,
    migrations: Option<Vec<Migration>>,
    migration_operation: Option<Box<MigrationOperation>>,
    unregistered_waits:
        Option<coven_database_transactions::migrations::schema_preparation::UnregisteredWaits>,
    joining_write: Option<Box<coven_database_transactions::local::joining_write::JoiningHook>>,
    before_commit: coven_database_domains::sql::before_commit::BeforeCommits,
    /// The app's fills, in the order it declared them.
    fills: Vec<coven_database_base::Fill>,
    installation: coven_database_transactions::migrations::migration_run::Installation,
    clock: Option<ClockRef>,
    ids: Option<IdSourceRef>,
    sqlite: coven_database_base::SqliteSettings,
    functions: coven_database_domains::SqlFunctions,
    sync_functions: Option<coven_database_domains::SyncFunctions>,
    compiled_schema: Option<CompiledSchema>,
    /// The app's host table declarations (E1).
    host_tables: Vec<&'static str>,
    progress: ProgressChannel<OpenStep>,
    /// How many cores to take the computer to have, when a test says.
    #[cfg(any(test, feature = "test-utils"))]
    cores: Option<std::num::NonZeroUsize>,
    #[cfg(test)]
    upkeep_threads: Option<usize>,
    #[cfg(any(test, feature = "test-utils"))]
    refuse_close: bool,
    #[cfg(any(test, feature = "test-utils"))]
    unsynced_commits: bool,
}

impl DatabaseBuilder {
    /// Begin an open using a directory supplied by the store layout, by the
    /// build of coven `build`, which its pending records name (§19.1).
    pub fn new(directory: StoreDir, build: coven_database_base::BuildId) -> Self {
        Self {
            directory,
            build,
            tables: None,
            namespaces: Vec::new(),
            migrations: None,
            migration_operation: None,
            unregistered_waits: None,
            joining_write: None,
            before_commit: Default::default(),
            fills: Vec::new(),
            installation: coven_database_transactions::migrations::migration_run::Installation::Own,
            clock: None,
            ids: None,
            sqlite: coven_database_base::SqliteSettings::default(),
            functions: coven_database_domains::SqlFunctions::default(),
            sync_functions: None,
            compiled_schema: None,
            host_tables: Vec::new(),
            progress: ProgressChannel::new(),
            #[cfg(any(test, feature = "test-utils"))]
            cores: None,
            #[cfg(test)]
            upkeep_threads: None,
            #[cfg(any(test, feature = "test-utils"))]
            refuse_close: false,
            #[cfg(any(test, feature = "test-utils"))]
            unsynced_commits: false,
        }
    }

    /// Take the computer to have `cores` cores.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn cores(mut self, cores: std::num::NonZeroUsize) -> Self {
        self.cores = Some(cores);
        self
    }

    /// Have SQLite refuse to close the opened store's writer.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn refuse_close(mut self) -> Self {
        self.refuse_close = true;
        self
    }

    /// Open the store's writer with `synchronous = OFF`, so no commit of it
    /// waits for a sync to disk (sqlive's `leave_commits_unsynced`), for a
    /// test that makes many commits.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn unsynced_commits(mut self) -> Self {
        self.unsynced_commits = true;
        self
    }

    /// Let `started` upkeep threads start, and have the system refuse the next.
    #[cfg(test)]
    pub(crate) fn refuse_upkeep_thread_after(mut self, started: usize) -> Self {
        self.upkeep_threads = Some(started);
        self
    }

    /// The steps a writable open reports as it runs them, each with how
    /// much of it is done (§4). A read-only open runs none.
    pub fn subscribe_progress(&self) -> ProgressWatch<OpenStep> {
        self.progress.watch()
    }

    /// The tables that sync, described at the newest app schema version.
    pub fn synced_tables(mut self, tables: Vec<SyncedTable>) -> Self {
        self.tables = Some(tables);
        self
    }

    /// The file namespaces, each with its kind and cache budget (§17.1).
    pub fn namespaces(mut self, namespaces: Vec<coven_database_base::Namespace>) -> Self {
        self.namespaces = namespaces;
        self
    }

    /// The complete app migration sequence, numbered from one.
    pub fn migrations(mut self, migrations: Vec<Migration>) -> Self {
        self.migrations = Some(migrations);
        self
    }

    /// Open an installation that loads its store from storage, for a join,
    /// restore or reset: until it has applied a slot, its breaking migrations
    /// make no migration write, since the load replaces what they changed
    /// (§18.4).
    pub fn loading_store(mut self) -> Self {
        self.installation =
            coven_database_transactions::migrations::migration_run::Installation::Loading;
        self
    }

    /// Open a rebuild's store for the migrations it hasn't run: their
    /// breaking migrations make the migration write `write` (§18.3).
    pub(crate) fn rebuilding(
        mut self,
        write: coven_database_transactions::migrations::migration_run::RebuildWrite,
    ) -> Self {
        self.installation =
            coven_database_transactions::migrations::migration_run::Installation::Rebuilding(write);
        self
    }

    /// Give sync's type of pending record. An installation that isn't
    /// registered and has loaded its store records one as a breaking migration
    /// starts an audience's wait (§18.3), and fails to open without it.
    /// Standalone database users may omit this; the application composition
    /// root supplies it.
    pub fn pending_records<P: coven_database_base::PendingValue>(mut self) -> Self {
        self.unregistered_waits = Some(
            coven_database_transactions::migrations::schema_preparation::unregistered_waits::<P>,
        );
        self
    }

    /// Let sync describe the operation that publishes a breaking migration batch.
    /// The database commits its step 1 with the schema, converted waiting writes
    /// and migration write. A factory error rolls all of them back. Standalone
    /// database users may omit this; the application composition root supplies it.
    pub fn migration_operation<F>(mut self, operation: F) -> Self
    where
        F: Fn(u32) -> Result<NewOperation, DbError> + Send + Sync + 'static,
    {
        self.migration_operation = Some(Box::new(operation));
        self
    }

    /// The app's write for a member's device as its registration applies
    /// (§13.2): it runs as a local write, with the facts of its member's
    /// latest admission, in the transaction that first applies this device's
    /// registration, or, where audiences then wait for their rebuild, in the
    /// one after which none waits (§18.3). It runs only while the member reads
    /// the circle it is given. Without one, nothing runs.
    pub fn joining_write<F>(mut self, write: F) -> Self
    where
        F: Fn(
                &coven_database_transactions::JoiningWrite<'_>,
                &coven_database_transactions::Joining,
            ) -> Result<(), DbError>
            + Send
            + Sync
            + 'static,
    {
        self.joining_write = Some(Box::new(write));
        self
    }

    /// Register one of the app's before-commit functions (§9.4), with the
    /// tables it follows: coven runs it last in each transaction whose
    /// statements may write one of them, a local write, a bulk write, an
    /// applied slot, a snapshot load or a migration as the store opens, so
    /// the app stores what its own rules compute from them in the same
    /// transaction. Functions run in the order registered, each once, after
    /// every other change of the transaction, the writes of the functions
    /// before it included. A function writes device-local tables only, and
    /// its error fails the transaction. Opening requires at least one
    /// unqualified name of a main-schema table per function.
    pub fn before_commit<F>(mut self, tables: &[&str], function: F) -> Self
    where
        F: Fn(&coven_database_domains::CommitSql<'_>) -> Result<(), DbError>
            + Send
            + Sync
            + 'static,
    {
        self.before_commit.register(tables, Box::new(function));
        self
    }

    /// Give SQL that fills the local tables which some of the app's triggers
    /// keep (§9.4). A load that brings most of the rows those triggers follow
    /// drops them, and runs the SQL once, in the transaction that loads.
    /// Fills run in the order given, so a later one can read an earlier one's
    /// tables. An open that writes refuses one that couldn't stand in for its
    /// triggers, with `SchemaError::Fill`.
    pub fn fill(mut self, fill: coven_database_base::Fill) -> Self {
        self.fills.push(fill);
        self
    }

    /// The clock used when stamping a local write (§7.2).
    pub fn clock(mut self, clock: ClockRef) -> Self {
        self.clock = Some(clock);
        self
    }

    /// The source of fresh names for this store's owned file bytes (Appendix C.3).
    pub fn id_source(mut self, ids: IdSourceRef) -> Self {
        self.ids = Some(ids);
        self
    }

    /// SQLite settings for every connection to the store's database; unset
    /// ones keep SQLite's defaults, except that `checkpoint_fullfsync` is on
    /// for macOS and iOS (§4).
    pub fn sqlite_settings(mut self, settings: coven_database_base::SqliteSettings) -> Self {
        self.sqlite = settings;
        self
    }

    /// The app's collations and scalar functions, registered on every
    /// connection to the store's database before any app SQL runs on it (§4).
    pub fn sql_functions(mut self, functions: coven_database_domains::SqlFunctions) -> Self {
        self.functions = functions;
        self
    }

    /// Sync's computations of the sync state and of each upload's phase,
    /// which `coven_sync_state` and `coven_upload_phases` call as
    /// `_coven_sync_state` and `_coven_upload_phase`, registered on every
    /// connection with the functions coven's views call (§17.9, §19.1).
    /// coven's own builder always gives them; a store opened without them
    /// fails each read of either view.
    pub fn sync_functions(mut self, functions: coven_database_domains::SyncFunctions) -> Self {
        self.sync_functions = Some(functions);
        self
    }

    /// The schema the app's build compiled its statements against (§4.2). The
    /// open checks the store's schema against it once its migrations are done,
    /// in a read-only open too, and fails with `DbError::CompiledSchemaDiffers`
    /// when it differs. Without it, the open compares nothing, and each
    /// compiled read fails with `DbError::CompiledSchemaUnchecked`.
    pub fn compiled_schema(mut self, schema: &CompiledSchema) -> Self {
        self.compiled_schema = Some(schema.clone());
        self
    }

    /// The app's host tables, each declared by one `CREATE TABLE` with a
    /// primary key, whose rows this process keeps in memory: every connection
    /// of the opened store reads them beside coven's, each open starts them
    /// empty, and only `StoreDatabase::change_host_tables` changes their
    /// rows (E1). A declaration that makes anything but one such table, or
    /// names it with coven's prefix, fails the open with
    /// `SchemaError::HostTableDeclaration`.
    pub fn host_tables(mut self, declarations: &[&'static str]) -> Self {
        self.host_tables = declarations.to_vec();
        self
    }

    /// The sync functions that `open` received, or none, which a rebuild
    /// passes again when it opens its copy of the store.
    pub(crate) fn sync_functions_as_opened(
        mut self,
        functions: Option<coven_database_domains::SyncFunctions>,
    ) -> Self {
        self.sync_functions = functions;
        self
    }

    /// Open one writer under the store lock and four read-only connections.
    /// Create coven's internal tables when the database holds none, then rebuild the indexes a new
    /// version of SQLite or of the app's collations and functions changes,
    /// then migrate the app's schema.
    pub async fn open(self) -> Result<StoreDatabase, OpenError> {
        let lock = self.directory.lock_for_open().await?;
        self.open_locked(lock).await
    }

    /// Open under a lock already held by the facade while checking restored
    /// device identity. The lock must protect this builder's directory.
    pub async fn open_locked(self, lock: StoreLock) -> Result<StoreDatabase, OpenError> {
        let closing = lock.closing_guard();
        let bugs = self.directory.bugs().clone();
        let result = finish_blocking(
            blocking_completing("open the store", bugs, move || self.open_graph(lock)).await,
        );
        // Cancellation drops the guard while SQLite can still be opening.
        // A returned database carries its own guard across its owning clones.
        closing.disarm();
        result
    }

    /// Open read-only connections under a shared deletion guard, without
    /// migrating or rebuilding, including from a second process while the
    /// writer is open.
    pub async fn open_read_only(self) -> Result<StoreDatabase<ReadOnly>, OpenError> {
        let bugs = self.directory.bugs().clone();
        finish_blocking(
            blocking_completing("open the store read-only", bugs, move || self.open_read_graph())
                .await,
        )
    }

    fn open_graph(self, lock: StoreLock) -> Result<StoreDatabase, OpenError> {
        let tables =
            self.tables.ok_or(OpenError::MissingConfiguration { field: "synced_tables" })?;
        let migrations =
            self.migrations.ok_or(OpenError::MissingConfiguration { field: "migrations" })?;
        coven_foundation::task::operation_step("checking the store's lock");
        // Refuse a directory that is not a store before creating its database.
        coven_foundation::files::verify_lock(&self.directory, &lock)?;
        let storage = lock.kept_storage();
        // A crash left the files that its loads staged in. Nothing reads them, so
        // one that can't be deleted takes space alone.
        if let Err(error) = self.directory.remove_staging_databases() {
            tracing::warn!(%error, "deleting the staging files of an earlier open failed");
        }
        let settings = lock.settings()?;
        let clock = match self.clock {
            Some(clock) => clock,
            None => Arc::new(SystemClock),
        };
        let ids = match self.ids {
            Some(ids) => ids,
            None => Arc::new(UuidIds),
        };
        let started = clock.elapsed();
        let host_tables =
            coven_database_base::app_host_tables::AppHostTables::check(&self.host_tables)
                .map_err(DbError::from)?;
        let open_inputs = OpenInputs {
            tables: tables.clone(),
            migrations: migrations.clone(),
            namespaces: self.namespaces.clone(),
            sqlite: self.sqlite.clone(),
            functions: self.functions.clone(),
            sync_functions: self.sync_functions.clone(),
            host_tables: self.host_tables.clone(),
            build: self.build,
        };
        let path = self.directory.database_path();
        // Commits are reported here once the writer observes them, after
        // migrating; the transfers in flight report their starts and ends.
        let observer = store_observer(self.directory.bugs());
        #[cfg(test)]
        observer.refuse_upkeep_thread_after(self.upkeep_threads);
        let facts = coven_database_domains::sql::memory_facts::ProcessFacts::new(
            observer.clone(),
            &host_tables,
        )?;
        let views = coven_database_domains::sql::connection_setup::owned_views(
            settings.device_id,
            facts.clone(),
            self.sync_functions.clone(),
        );
        let recorded = coven_database_base::file_table::synced(&tables)
            .iter()
            .map(|table| table.name.to_ascii_lowercase())
            .collect();
        // The writer observes no commits while it opens, so the StoreCall
        // its opening runs with carries no device.
        let opening = coven_database_base::store_call::TestRecords::new();
        coven_foundation::task::operation_step("opening the store's database");
        // Every connection registers the functions coven's views call,
        // because the app's migrations may read the views.
        let setup = coven_database_domains::sql::connection_setup::owned_setup(
            self.functions.clone(),
            Some(views),
        );
        let shared = Arc::new(coven_database_base::sqlite::SharedTables::new());
        let policy_shared = Arc::clone(&shared);
        let policy_tables = tables.clone();
        let policy_host_tables = host_tables.clone();
        let opened = Database::open_with(
            &path,
            observer.clone(),
            Options {
                settings: self.sqlite.clone(),
                readers: READERS,
                prepare_on_reader: false,
                policy: Arc::new(move || {
                    CovenPolicy::sharing(&policy_tables, &policy_shared)
                        .reading_host_tables(&policy_host_tables)
                }),
                setup,
                capture: Some(recorded),
                checkpoint_pages: self.sqlite.checkpoint_pages(),
                statistics: true,
            },
            |writer| -> Result<_, OpenError> {
                #[cfg(any(test, feature = "test-utils"))]
                if self.unsynced_commits {
                    writer.leave_commits_unsynced()?;
                }
                let call = &coven_database_base::store_call::StoreCall::new(
                    None,
                    Some(self.build),
                    &opening,
                );
                let mut progress = ProgressReport::of(&self.progress, clock.clone());
                let migrating = clock.elapsed();
                coven_foundation::task::operation_step(
                    "preparing the schema and running migrations",
                );
                let (outcomes, schema) =
                    coven_database_transactions::migrations::schema_preparation::prepare_schema(
                        writer,
                        call,
                        &shared,
                        &tables,
                        &migrations,
                        &self.functions.versions(),
                        self.compiled_schema.as_ref(),
                        coven_database_transactions::migrations::schema_preparation::Preparation::Writable {
                            author: coven_database_transactions::migrations::migration_run::MigrationOrigin(
                                settings.device_id,
                                clock.now(),
                                self.installation.clone(),
                            ),
                            operation: self.migration_operation.as_deref(),
                            waits: self.unregistered_waits,
                            audiences: &|live, listed| {
                                coven_database_transactions::migrations::audience_database::AudienceDatabase::stage(
                                    &self.directory,
                                    &self.sqlite,
                                    &self.functions,
                                    self.sync_functions.as_ref(),
                                    &observer,
                                    &host_tables,
                                    settings.device_id,
                                    &tables,
                                    live,
                                    listed,
                                    &shared,
                                )
                            },
                            before_commit: &self.before_commit,
                            fills: &self.fills,
                        },
                        &mut progress,
                    )?;
                coven_foundation::task::operation_step("reading the store's state after migrating");
                coven_database_domains::files::cache_records::declare_budgets(
                    writer,
                    &self.namespaces,
                )?;
                coven_database_domains::files::file_removals::finish_at_open(
                    writer,
                    call,
                    &self.directory,
                    &storage,
                )?;
                let db = &*writer;
                coven_database_base::pending::forget_causes(db)?;
                coven_database_base::reload_gate::retry_rebuilds(db)?;
                let mut write_schema = coven_database_base::write_schema::WriteSchema::of(
                    db,
                    call,
                    tables.clone(),
                    schema,
                )?;
                write_schema.conversions =
                    coven_database_transactions::migrations::migration_receive::read(
                        db,
                        &migrations,
                    )?;
                write_schema.owners_since =
                    coven_database_transactions::migrations::migration_receive::owners_since(
                        &write_schema.declarations,
                        &migrations,
                        &write_schema.conversions,
                    )?;
                write_schema.namespaces = self.namespaces;
                write_schema.fills = self.fills;
                coven_database_base::write_schema::prepare_evaluators(db, &write_schema)?;
                let migrated = clock.elapsed();
                coven_foundation::task::operation_step(
                    "gathering statistics, then starting commit capture and upkeep threads",
                );
                Ok((outcomes, write_schema, migrating, migrated))
            },
        );
        let (mut database, (outcomes, write_schema, migrating, migrated)) = opened?;
        // The readers evaluate rules too, as they apply a slot or write a
        // snapshot.
        database
            .prepare_readers(coven_database_base::write_schema::evaluator_tables(
                &write_schema.schema,
                &write_schema.rules,
            ))
            .map_err(DbError::from)?;
        let opened = clock.elapsed();
        #[cfg(any(test, feature = "test-utils"))]
        if self.refuse_close {
            database.host(|writer| writer.leave_statement_open());
        }
        // The input database holds only coven's tables, which no app setting
        // or function reaches. Its connections serve the store's handle, so a
        // failure in it fails the store.
        coven_foundation::task::operation_step("opening the input database");
        let functions = coven_database_domains::SqlFunctions::default();
        let input_setup =
            coven_database_domains::sql::connection_setup::owned_setup(functions, None);
        let input_shared = Arc::new(coven_database_base::sqlite::SharedTables::new());
        let (input, ()) = Database::open_with(
            &self.directory.input_database_path(),
            observer.clone(),
            Options {
                settings: coven_only_settings(),
                readers: NonZeroUsize::MIN,
                prepare_on_reader: false,
                policy: Arc::new(move || CovenPolicy::sharing(&[], &input_shared)),
                setup: input_setup,
                capture: None,
                checkpoint_pages: Some(sqlive::CHECKPOINT_PAGES),
                statistics: false,
            },
            |input| -> Result<(), DbError> {
                let version: u32 = input.query_row("PRAGMA application_id", [], |r| r.get(0))?;
                match version {
                    0 => input.transaction(|db| {
                        Ok::<_, DbError>(db.batch(
                                &coven_database_base::internal_schema::initial_input_schema(),
                            )?)
                    }),
                    2 => Ok(()),
                    _ => Err(DbError::DamagedDatabase),
                }
            },
        )?;
        // The database files' sizes as they opened, which a checkpoint
        // changes from now on (§17.8).
        let mut sizes = super::library_bytes::DatabaseSizes::new(
            database.checkpointed_size(),
            input.checkpointed_size(),
        );
        database.host(|writer| super::library_bytes::record_opened(writer, &mut sizes))?;
        // Record each archive that resets kept and that no row names yet
        // (§19.3).
        database.host(|writer| super::archive_bytes::record_opened(writer, &self.directory))?;
        // One thread decodes a snapshot when the system can't count its cores.
        let cores = std::thread::available_parallelism().unwrap_or_else(|error| {
            tracing::warn!(%error, "counting the computer's cores failed");
            std::num::NonZeroUsize::MIN
        });
        #[cfg(any(test, feature = "test-utils"))]
        let cores = self.cores.unwrap_or(cores);
        let staging_files = input_database::staging::StagingFiles::new(
            self.directory.clone(),
            tables,
            host_tables,
            self.functions,
            self.sqlite,
        );
        let inputs = input_database::InputDatabase::new(input, cores, staging_files)?;
        tracing::info!(
            migrations = migrations.len(),
            migrating = ?(migrated - migrating),
            opening = ?(opened - migrated),
            total = ?(clock.elapsed() - started),
            "opened the database"
        );
        let storage_size = storage.size();
        let store = StoreDatabase {
            observer: observer.clone(),
            closing: Arc::new(lock.closing_guard()),
            until_closing: Arc::new(tokio::sync::watch::Sender::new(())),
            facts: facts.clone(),
            writer: WriterParts {
                file_tasks: Arc::new(tokio::sync::RwLock::new(())),
                slot_observations: Arc::new(tokio::sync::watch::Sender::new(())),
                #[cfg(any(test, feature = "test-utils"))]
                close_waits: Arc::new(Mutex::new(None)),
                #[cfg(any(test, feature = "test-utils"))]
                abandoned_stagings: Arc::new(Mutex::new(Vec::new())),
            },
            bugs: self.directory.bugs().clone(),
            inner: Arc::new(RwLock::new(Some(DatabaseInner {
                inputs,
                staging: Arc::new(
                    coven_database_domains::files::reserved_names::ReservedNames::new(
                        observer.clone(),
                    ),
                ),
                access: DatabaseAccess {
                    database,
                    observer,
                    write_schema,
                    directory: self.directory,
                    device: settings.device_id,
                    storage,
                    build: self.build,
                    lock,
                    tests: coven_database_base::store_call::TestRecords::new(),
                    #[cfg(any(test, feature = "test-utils"))]
                    local_open_gate: Mutex::new(None),
                },
                migrations: outcomes,
                raise_operation: self.migration_operation,
                joining_write: self.joining_write,
                before_commit: self.before_commit,
                open_inputs,
                clock,
                ids,
                facts,
                #[cfg(any(test, feature = "test-utils"))]
                removal_gate: Mutex::new(None),
                #[cfg(any(test, feature = "test-utils"))]
                flush_hook: Mutex::new(None),
                #[cfg(any(test, feature = "test-utils"))]
                retry_end_failures: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(any(test, feature = "test-utils"))]
                applied_slot_failures: std::sync::atomic::AtomicUsize::new(0),
            }))),
        };
        store.follow_database_sizes(sizes);
        store.follow_storage_size(storage_size);
        Ok(store)
    }
    fn open_read_graph(self) -> Result<StoreDatabase<ReadOnly>, OpenError> {
        let tables =
            self.tables.ok_or(OpenError::MissingConfiguration { field: "synced_tables" })?;
        let migrations =
            self.migrations.ok_or(OpenError::MissingConfiguration { field: "migrations" })?;
        let lock = self.directory.lock_read_only()?;
        let settings = self.directory.settings()?;
        let path = self.directory.database_path();
        // Only the cache connection commits, and nothing subscribes to it.
        let observer = store_observer(self.directory.bugs());
        // A read-only handle transfers nothing: every file reads as waiting.
        // Nor does it watch the network: none is known (api.md E4). Nor does
        // it sync: it shows sync not running, with the location its open
        // records (`record_location`). The app's host tables start empty, as
        // in every open.
        let host_tables =
            coven_database_base::app_host_tables::AppHostTables::check(&self.host_tables)
                .map_err(DbError::from)?;
        let facts = coven_database_domains::sql::memory_facts::ProcessFacts::new(
            observer.clone(),
            &host_tables,
        )?;
        let views = coven_database_domains::sql::connection_setup::owned_views(
            settings.device_id,
            facts.clone(),
            self.sync_functions.clone(),
        );
        // A read-only open runs no step, so nothing reaches `progress`.
        let clock = match self.clock {
            Some(clock) => clock,
            None => Arc::new(SystemClock),
        };
        let setup = coven_database_domains::sql::connection_setup::owned_setup(
            self.functions.clone(),
            Some(views),
        );
        let policy_tables = tables.clone();
        let policy_host_tables = host_tables.clone();
        let shared = Arc::new(coven_database_base::sqlite::SharedTables::new());
        let policy_shared = Arc::clone(&shared);
        // The checks run on a reader. The cache connection, writable, opens
        // only once they pass.
        let (database, schema) = Database::open_with(
            &path,
            observer.clone(),
            Options {
                settings: self.sqlite.clone(),
                readers: READERS,
                prepare_on_reader: true,
                policy: Arc::new(move || {
                    CovenPolicy::sharing(&policy_tables, &policy_shared)
                        .reading_host_tables(&policy_host_tables)
                }),
                setup,
                capture: None,
                checkpoint_pages: None,
                statistics: false,
            },
            |first| {
                let mut schema = coven_database_base::store_call::outside_store(|call| {
                    let (_, schema) = coven_database_transactions::migrations::schema_preparation::prepare_schema(
                        first,
                        call,
                        &shared,
                        &tables,
                        &migrations,
                        &self.functions.versions(),
                        self.compiled_schema.as_ref(),
                        coven_database_transactions::migrations::schema_preparation::Preparation::ReadOnly {
                            before_commit: &self.before_commit,
                        },
                        &mut ProgressReport::of(&self.progress, clock),
                    )?;
                    Ok::<_, OpenError>(coven_database_base::write_schema::WriteSchema::of(
                        first,
                        call,
                        tables.clone(),
                        schema,
                    )?)
                })?;
                schema.namespaces = self.namespaces;
                Ok::<_, OpenError>(schema)
            },
        )?;
        Ok(StoreDatabase {
            observer: observer.clone(),
            closing: Arc::new(lock.closing_guard()),
            until_closing: Arc::new(tokio::sync::watch::Sender::new(())),
            facts,
            writer: (),
            bugs: self.directory.bugs().clone(),
            inner: Arc::new(RwLock::new(Some(DatabaseAccess {
                database,
                observer,
                lock,
                write_schema: schema,
                storage: KeptStorage::reading(&self.directory),
                directory: self.directory,
                device: settings.device_id,
                build: self.build,
                tests: coven_database_base::store_call::TestRecords::new(),
                #[cfg(any(test, feature = "test-utils"))]
                local_open_gate: Mutex::new(None),
            }))),
        })
    }
}

/// The operation journal of a database a device reset discarded (§19.3), read
/// in place and read-only on a blocking thread, never opened as a store. A
/// journal SQLite reports damaged, or whose records don't decode, is
/// `DamagedDatabase`. Like `read_store_name`, it reads only coven's table and
/// needs none of the app's collations or functions. A caller that stops
/// waiting leaves the read to finish, and its panic goes to `bugs` (E15).
pub async fn discarded_operations(
    path: std::path::PathBuf,
    bugs: &coven_foundation::task::BugSinkRef,
) -> Result<Vec<coven_database_domains::OperationRecord>, DbError> {
    finish_blocking(
        blocking_completing("read the discarded operations", bugs.clone(), move || {
            let db = coven_only(&path, true, None)?;
            coven_database_domains::sending::operation::read(&db)
        })
        .await,
    )
}

/// The slot a store's database recorded when it stopped because another
/// installation uses its device id (§19.3), read in place and read-only on a
/// blocking thread, never opened as a store. A reset reads it before it
/// records its replacement. A database SQLite reports damaged is
/// `DamagedDatabase`. Like `discarded_operations`, it reads only coven's
/// table. A caller that stops waiting leaves the read to finish, and its
/// panic goes to `bugs` (E15).
pub async fn read_device_id_in_use(
    path: std::path::PathBuf,
    bugs: &coven_foundation::task::BugSinkRef,
) -> Result<Option<coven_merge::Slot>, DbError> {
    finish_blocking(
        blocking_completing("read the device id in use record", bugs.clone(), move || {
            let db = coven_only(&path, true, None)?;
            coven_database_base::device_reset::read_in_use(&db)
        })
        .await,
    )
}

/// Read the name for a local store listing without migrations or a writer.
/// It reads only coven's `_coven_store_state`, and SQLite looks a collation
/// or function up only for a statement that uses it, so the app's aren't
/// needed. A caller that stops waiting leaves the read to finish, and its
/// panic goes to the store's bug sink (E15).
pub async fn read_store_name(directory: StoreDir) -> Result<String, OpenError> {
    let bugs = directory.bugs().clone();
    finish_blocking(
        blocking_completing("read the store name", bugs, move || {
            let _lock = directory.lock_read_only()?;
            let database = coven_only(&directory.database_path(), true, None)?;
            Ok(coven_database_domains::store::store_state_tables::name(&database)?)
        })
        .await,
    )
}

/// What a closed store's sync state is computed from, which counts its unsent
/// work, in one committed snapshot of its database, read through a connection of
/// its own while `lock`, the store's writer lock, shows that no handle has it
/// open (api.md E1, E5). It reads only coven's tables, so the app's
/// declarations aren't needed; coven's tables must be at this coven's
/// version, as a read-only open requires. Nothing is sent or downloaded and
/// no network is watched, as for a read-only handle. A caller that stops
/// waiting leaves the read to finish, and its panic goes to the store's bug
/// sink (E15).
pub async fn closed_sync_facts<P: coven_database_base::PendingValue + Clone + Send + 'static>(
    directory: StoreDir,
    lock: coven_foundation::files::ClosedStoreLock,
) -> Result<coven_database_domains::SyncFacts<P>, OpenError> {
    let bugs = directory.bugs().clone();
    finish_blocking(
        blocking_completing("read the closed store's sync status", bugs, move || {
            let _lock = lock;
            let settings = directory.settings()?;
            let observer = store_observer(directory.bugs());
            // Only coven's tables are read here, so the app's host tables
            // aren't needed.
            let facts = coven_database_domains::sql::memory_facts::ProcessFacts::new(
                observer,
                &coven_database_base::app_host_tables::AppHostTables::default(),
            )?;
            let views = |setup: &Setup<'_, coven_database_base::app_policy::CovenPolicy>| {
                // Sync computes a closed store's state from the facts in
                // Rust, and no app SQL reads the view here.
                coven_database_domains::sql::coven_functions::register_views(
                    setup,
                    settings.device_id,
                    &facts,
                    None,
                )
            };
            let mut database = coven_only(&directory.database_path(), true, Some(&views))?;
            coven_database_base::store_call::outside_store(|call| {
                let database = &mut database;
                coven_database_domains::sql::sql_versions::prepare_internal_schema(database)?;
                let db = &*database;
                let _constants =
                    coven_database_base::transaction_constants::keep_constants(db, call);
                db.read_snapshot(|db| {
                    Ok::<_, OpenError>(coven_database_domains::sql::sync_facts::read(db)?)
                })
            })
        })
        .await,
    )
}

/// The local creation name in a reset's discarded database. The reset owner
/// holds its directory lease while reading this setting. Like
/// `read_store_name`, it reads only `_coven_store_state` and needs none of
/// the app's collations or functions. A caller that stops waiting leaves
/// the read to finish, and its panic goes to `bugs` (E15).
pub async fn discarded_store_name(
    path: std::path::PathBuf,
    bugs: &coven_foundation::task::BugSinkRef,
) -> Result<String, DbError> {
    finish_blocking(
        blocking_completing("read the discarded store name", bugs.clone(), move || {
            let database = coven_only(&path, true, None)?;
            coven_database_domains::store::store_state_tables::name(&database)
        })
        .await,
    )
}

/// The observer of a store's commits: no live query reads the tables coven
/// keeps beside its rows (`internal_schema::UNRECORDED`).
fn store_observer(bugs: &coven_foundation::task::BugSinkRef) -> StoreHandle {
    StoreHandle::new(
        bugs.clone(),
        coven_database_base::internal_schema::UNRECORDED
            .iter()
            .map(|table| (*table).to_owned())
            .collect(),
    )
}

/// The settings of a database of coven's own tables only, such as the
/// input database or a discarded one: no app table, SQLite setting or
/// function reaches it.
fn coven_only_settings() -> coven_database_base::SqliteSettings {
    // The input database is a cache held to its byte budget (§21.1), and the
    // next received range reuses its freed pages; giving them back would
    // shrink and regrow the file.
    coven_database_base::SqliteSettings { auto_vacuum: Some(AutoVacuum::Off), ..Default::default() }
}

/// A lone connection to a database of coven's own tables only, such as a
/// discarded one, which registers coven's `views` when given.
pub(crate) fn coven_only(
    path: &std::path::Path,
    read_only: bool,
    views: Option<&coven_database_domains::sql::coven_functions::Views<'_>>,
) -> Result<StoreSql, DbError> {
    let functions = coven_database_domains::SqlFunctions::default();
    let setup = coven_database_domains::sql::connection_setup::setup(&functions, views);
    let connection =
        StoreSql::open(path, read_only, CovenPolicy::new(&[]), &coven_only_settings(), &setup)?;
    Ok(connection)
}

#[cfg(test)]
#[path = "database_builder_tests.rs"]
pub(crate) mod tests;
