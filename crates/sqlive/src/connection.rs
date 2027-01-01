//! A connection to a database, the host's SQL capability. `HostSql` never
//! returns or lends out SQLite's connection.

#[path = "app_statements.rs"]
mod app_statements;
#[path = "attached_database.rs"]
mod attached_database;
#[path = "bulk_write.rs"]
mod bulk_write;
#[path = "database_file.rs"]
mod database_file;
#[path = "event_capture.rs"]
mod event_capture;
#[path = "fill_then_index.rs"]
mod fill_then_index;
#[path = "live_judging.rs"]
mod live_judging;
#[path = "live_statement.rs"]
mod live_statement;
#[path = "main_tables.rs"]
mod main_tables;
#[path = "page_cache.rs"]
mod page_cache;
#[path = "pre_update_changes.rs"]
mod pre_update_changes;
#[path = "rolled_back.rs"]
mod rolled_back;
#[path = "schema_cookie.rs"]
mod schema_cookie;
#[path = "statement_accesses.rs"]
mod statement_accesses;
#[cfg(any(test, feature = "profiles"))]
#[path = "statement_profiles.rs"]
mod statement_profiles;
#[path = "stream_capture.rs"]
mod stream_capture;
#[path = "table_shapes.rs"]
pub(crate) mod table_shapes;
#[path = "transaction_capture.rs"]
mod transaction_capture;
#[path = "write_transaction.rs"]
mod write_transaction;
#[path = "write_with.rs"]
mod write_with;
#[cfg(any(test, feature = "profiles"))]
pub use statement_profiles::ProfiledStatement;
#[cfg(any(test, feature = "test-utils"))]
#[path = "test_hooks.rs"]
mod test_hooks;
use app_statements::StepsOf;
pub(crate) use app_statements::{KeptStatements, SchemaChecked};
pub use event_capture::Operation;
pub use fill_then_index::{trigger_event, TriggerEvent};
pub use live_statement::LiveStatement;
pub use main_tables::{ListedColumn, ListedTable, MainTables, Rowid};
pub use schema_cookie::CookieScope;

use crate::host_judge::HostAttachment;
use std::collections::BTreeSet;
use std::path::Path;

use std::sync::Arc;

use rusqlite::{fallible_iterator::FallibleIterator, Batch, Connection, OpenFlags, Params, Row};

use crate::authorization::PolicyError;
use crate::authorization::SqlAuthorization;
use crate::authorization::{Policy, Refresh};
use crate::connection_setup::Setup;
use crate::CompiledStatement;

/// Statements kept prepared per connection, the host's and the app's: a
/// local write in coven runs about a hundred distinct ones of its own, which
/// a smaller cache would evict before reuse, beside the app's.
const STATEMENT_CACHE: usize = 512;

/// Whether a statement run through `app_query` belongs to a read, whose
/// statements a test can record, rather than a write or a migration.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Recorded {
    /// A read's statement, which a test's statement log records.
    Yes,
    /// A write's or a migration's statement.
    No,
}

/// A connection to a database, as its host runs SQL on it: the host's own
/// statements and the app's, each judged by the authorizer and the host's
/// policy `P`.
pub struct HostSql<P: Policy> {
    #[cfg(any(test, feature = "test-utils"))]
    work: std::cell::RefCell<Option<crate::test_records::ConnectionWorkCounter>>,
    /// Where this connection's reads push the statements they run.
    #[cfg(any(test, feature = "test-utils"))]
    statement_log: std::cell::RefCell<Option<crate::test_records::StatementLog>>,
    connection: Connection,
    authorization: SqlAuthorization<P>,
    /// What the host adds to the authorizer's rules, shared with the
    /// authorizer.
    policy: Arc<P>,
    /// Whether the app's settings set `threads`, the helper threads of a sort,
    /// which a fill then keeps (`fill_then_index.rs`).
    app_chose_threads: bool,
    /// The fewest rows of a fill that goes without indexes, where a test sets it.
    #[cfg(any(test, feature = "test-utils"))]
    fewest_filled_rows: std::cell::Cell<Option<u64>>,
    /// Stops a statement that runs too long (`live_judging.rs`).
    steps: live_judging::StepLimit,
    /// The most steps one of this connection's app reads may run, where a test
    /// sets it.
    #[cfg(any(test, feature = "test-utils"))]
    most_read_steps: std::cell::Cell<Option<usize>>,
    app_statements: app_statements::AppStatements,
    /// The schema cookie while a transaction that runs no DDL but a fill's
    /// holds it.
    cookie: schema_cookie::SchemaCookie,
    /// The open handle this connection serves: it receives the commits and
    /// failures after which the handle refuses calls. None while opening, when
    /// a failure fails the open and drops the connection instead.
    serving: Option<Serving<P::Failure>>,
    /// The main schema's tables as last read, with the schema they were
    /// read in (table_shapes.rs).
    shapes: std::cell::RefCell<Option<(i64, Arc<table_shapes::TableShapes>)>>,
    /// The writer's checkpointer, woken after each commit (SPEC.md section 10).
    checkpoints: Option<crate::upkeep::Wake>,
    /// The database's watch of its main file's size, to which this connection
    /// sends the size after each checkpoint it runs through `wal_checkpoint`.
    /// The writer and the checkpointer hold it; a reader holds none.
    checkpointed_sizes: Option<tokio::sync::watch::Sender<u64>>,
    /// The writer's keeper of the planner's statistics, woken as its
    /// commits change rows (SPEC.md section 10).
    statistics: Option<crate::planner_statistics::ChangeWake>,
    streaming: std::cell::Cell<bool>,
    /// The tables whose rows the host keeps in memory, with the rows as each
    /// of this connection's transactions takes them (`host_tables.rs`).
    host_tables: Option<(crate::HostTables, crate::snapshot_rows::SnapshotRows)>,
    /// Orders this connection's commits against the snapshots of the reads
    /// beside it: the database's connections share it.
    commit_order: Arc<crate::snapshot_rows::CommitOrder>,
    #[cfg(any(test, feature = "test-utils"))]
    commit_points: std::cell::RefCell<Option<crate::test_records::CommitPointObserver>>,
    /// What a test runs at each named point this connection passes
    /// (`test_hooks.rs`).
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) test_points:
        std::cell::RefCell<Option<crate::test_records::TestPointObserver<Self>>>,
    #[cfg(any(test, feature = "profiles"))]
    scans: Arc<std::sync::Mutex<Vec<ProfiledStatement>>>,
    /// How many profiles are open: a profile inside another, as a
    /// migration's inside the open's, leaves the outer one tracing.
    #[cfg(any(test, feature = "profiles"))]
    profiles: std::cell::Cell<usize>,
    /// Panic in the next call of a write transaction's hook, as a bug in
    /// what it captures would.
    #[cfg(any(test, feature = "test-utils"))]
    hook_panics: Arc<std::sync::atomic::AtomicBool>,
}

/// The connection's role after opening.
struct Serving<F> {
    handle: crate::Handle<F>,
    /// The tables whose operations a write keeps whole, lowercase.
    /// Only a writer that observes its commits keeps this set.
    recorded: Option<Arc<BTreeSet<String>>>,
}

impl<P: Policy> HostSql<P> {
    #[cfg(any(test, feature = "test-utils"))]
    /// Count this connection's work into `counter` from now on.
    pub fn test_track_work(&self, counter: crate::test_records::ConnectionWorkCounter) {
        *self.work.borrow_mut() = Some(counter);
    }

    /// Stop this connection's lookups past `steps` steps from now on, not past
    /// `LOOKUP_STEPS`.
    #[cfg(test)]
    pub(crate) fn test_limit_lookups(&mut self, steps: i32) {
        self.steps = live_judging::StepLimit::install(&mut self.connection, steps).unwrap();
    }

    /// Stop each of this connection's app reads that runs past `most` steps
    /// from now on, rounded up to a multiple of `LOOKUP_STEPS`; it fails as
    /// interrupted.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_limit_read_steps(&self, most: Option<usize>) {
        self.most_read_steps.set(most);
    }

    #[cfg(any(test, feature = "test-utils"))]
    /// Record the statements this connection's reads run into `log` from
    /// now on.
    pub fn test_record_statements(&self, log: crate::test_records::StatementLog) {
        *self.statement_log.borrow_mut() = Some(log);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn record_work(
        &self,
        update: impl FnOnce(&mut crate::test_records::ConnectionWork),
    ) {
        if let Some(counter) = self.work.borrow().as_ref() {
            counter.record(update);
        }
    }

    /// A connection to the database at `path`, for reading only when
    /// `read_only`, whose authorizer asks `policy` after its own rules.
    /// `setup` registers what the connection needs, given its policy, before
    /// any SQL runs. The connection keeps what it learns of its statements,
    /// their judgments and footprints, for itself.
    pub fn open(
        path: &Path,
        read_only: bool,
        policy: P,
        settings: &crate::SqliteSettings,
        setup: &dyn Fn(&Setup<'_, P>, &P) -> rusqlite::Result<()>,
    ) -> Result<Self, PolicyError<P>> {
        let kept = Arc::new(KeptStatements::new());
        Self::open_sharing(path, read_only, policy, settings, setup, kept)
    }

    /// [`Self::open`], keeping what it learns of its statements in `kept`,
    /// which the database's other connections share.
    pub(crate) fn open_sharing(
        path: &Path,
        read_only: bool,
        policy: P,
        settings: &crate::SqliteSettings,
        setup: &dyn Fn(&Setup<'_, P>, &P) -> rusqlite::Result<()>,
        kept: Arc<KeptStatements>,
    ) -> Result<Self, PolicyError<P>> {
        let policy = Arc::new(policy);
        let authorization = SqlAuthorization::new(Arc::clone(&policy), kept.checked());
        let flags = if read_only {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        };
        // The flags leave out SQLite's URI reading: the path names a file in
        // the host's directory, never a SQLite URI or an in-memory database
        // that a caller picked.
        crate::sqlite_temporary::opening()?;
        let path = crate::sqlite_path::sqlite_path(path)?;
        let mut connection =
            Connection::open_with_flags(&path, flags | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
        connection.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        connection.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DML, false)?;
        connection.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)?;
        // SQL that could damage the database file fails: writing a virtual
        // table's shadow tables directly, `PRAGMA writable_schema` and
        // `PRAGMA schema_version = N`, and turning the journal off
        // (SPEC.md section 10).
        connection.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
        // A statement's plan never reads the values bound to it. Otherwise
        // SQLite marks a statement whose plan looked at a bound value, and
        // the statement cache clearing its bindings as each use ends makes
        // SQLite parse and plan it again on its next use, once per row of a
        // commit's lookups.
        connection.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
        let host_tables = std::cell::RefCell::new(None);
        setup(&Setup::new(&connection, &authorization, &host_tables), &policy)?;
        let host_tables = host_tables.into_inner();
        connection.authorizer(Some(authorization.callback()))?;
        let steps = live_judging::StepLimit::install(&mut connection, crate::LOOKUP_STEPS)?;
        let db = Self {
            #[cfg(any(test, feature = "test-utils"))]
            work: std::cell::RefCell::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            statement_log: std::cell::RefCell::new(None),
            connection,
            authorization,
            policy,
            app_chose_threads: settings.threads.is_some(),
            #[cfg(any(test, feature = "test-utils"))]
            fewest_filled_rows: std::cell::Cell::new(None),
            steps,
            #[cfg(any(test, feature = "test-utils"))]
            most_read_steps: std::cell::Cell::new(None),
            app_statements: app_statements::AppStatements::new(kept),
            cookie: schema_cookie::SchemaCookie::default(),
            serving: None,
            shapes: std::cell::RefCell::new(None),
            checkpoints: None,
            checkpointed_sizes: None,
            statistics: None,
            streaming: std::cell::Cell::new(false),
            host_tables,
            commit_order: Arc::new(crate::snapshot_rows::CommitOrder::new()),
            #[cfg(any(test, feature = "test-utils"))]
            commit_points: std::cell::RefCell::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            test_points: std::cell::RefCell::new(None),
            #[cfg(any(test, feature = "profiles"))]
            scans: Arc::new(std::sync::Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "profiles"))]
            profiles: std::cell::Cell::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            hook_panics: Arc::default(),
        };
        db.configure(settings, read_only)?;
        db.refresh_policy(Refresh::Opening)?;
        Ok(db)
    }

    /// The most arguments an SQL function call can pass on this connection.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn function_argument_limit(&self) -> Result<usize, PolicyError<P>> {
        Ok(self.connection.limit(rusqlite::limits::Limit::SQLITE_LIMIT_FUNCTION_ARG)? as usize)
    }

    /// The most bytes a string or BLOB can hold on this connection.
    pub fn length_limit(&self) -> rusqlite::Result<i32> {
        self.connection.limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH)
    }

    /// Open the BLOB in `column` of the row `rowid` of the main schema's
    /// `table`, for reading only when `read_only`.
    pub fn open_blob(
        &self,
        table: &str,
        column: &str,
        rowid: i64,
        read_only: bool,
    ) -> rusqlite::Result<rusqlite::blob::Blob<'_>> {
        let _scope = self.authorization.internal();
        self.connection.blob_open(rusqlite::MAIN_DB, table, column, rowid, read_only)
    }

    /// Fail the handle this connection serves with `failure`, so every later
    /// call and live query reports it. A connection that serves no handle
    /// yet fails nothing.
    pub fn fail_handle(&self, failure: P::Failure) {
        if let Some(serving) = &self.serving {
            serving.handle.fail(failure);
        }
    }

    /// Run `run` with this connection's policy in `scope`, leaving the scope
    /// on every path out of `run`, a panic's included.
    pub fn within<T>(&self, scope: P::Scope, run: impl FnOnce() -> T) -> T {
        self.policy.enter(&scope);
        let _entered = EnteredScope { policy: &*self.policy, scope };
        run()
    }

    /// Have this connection's policy read the schema again (`Policy::refresh`).
    pub fn refresh_policy(&self, extent: Refresh<'_>) -> rusqlite::Result<()> {
        self.policy.refresh(self, extent)
    }

    /// Whether SQLite opened the main database for reading only.
    pub fn read_only(&self) -> rusqlite::Result<bool> {
        self.connection.is_readonly(rusqlite::MAIN_DB)
    }

    /// Whether this connection is a writer that observes its commits.
    pub fn observes_commits(&self) -> bool {
        self.with_observation(|observation| observation.is_some())
    }

    /// Lend the writer's observation inputs while `run` uses them.
    fn with_observation<T>(
        &self,
        run: impl FnOnce(Option<(&crate::Handle<P::Failure>, &Arc<BTreeSet<String>>)>) -> T,
    ) -> T {
        let observation = match &self.serving {
            Some(Serving { handle, recorded: Some(recorded) }) => Some((handle, recorded)),
            _ => None,
        };
        run(observation)
    }

    /// Run `run` on this connection. Tests trace its statements, ending the
    /// profile on every path out of `run`, a panic's included, so a profile
    /// is never left open; one inside another nests (sqlite_tests.rs).
    pub fn with_profile<T>(&mut self, run: impl FnOnce(&mut Self) -> T) -> T {
        #[cfg(not(any(test, feature = "profiles")))]
        return run(self);
        #[cfg(any(test, feature = "profiles"))]
        {
            struct Profiled<'a, P: Policy>(&'a mut HostSql<P>);
            impl<P: Policy> Drop for Profiled<'_, P> {
                fn drop(&mut self) {
                    self.0.end_profile();
                }
            }
            self.start_profile();
            let profiled = Profiled(self);
            run(&mut *profiled.0)
        }
    }

    /// Fail the handle when removing a transaction's `hook` failed: what the
    /// connection would call next is unknown. Removal never panics, since it
    /// runs as a transaction drops, perhaps during an unwind.
    pub(crate) fn removed_hook(&self, hook: &'static str, removed: rusqlite::Result<()>) {
        if let Err(error) = removed {
            tracing::error!(hook, %error, "removing a transaction's hook failed");
            self.fail_handle(P::Failure::from(crate::EngineFailure::Hook(error.into())));
        }
    }

    /// Run the host's own statements in `sql`, one after another, each
    /// judged on its own. A statement the authorizer refuses fails with what
    /// refused it.
    pub fn batch(&self, sql: &str) -> Result<(), PolicyError<P>> {
        let mut batch = Batch::new(&self.connection, sql);
        loop {
            let ran = {
                let _scope = self.authorization.internal();
                batch.next().and_then(|statement| {
                    let Some(mut statement) = statement else { return Ok(false) };
                    // One step runs a write, as `execute_batch` steps each
                    // statement once.
                    statement.raw_query().next()?;
                    Ok(true)
                })
            };
            if !self.judged(ran)? {
                return Ok(());
            }
        }
    }

    /// The collation a column declares, BINARY when it names none.
    pub fn column_collation(&self, table: &str, column: &str) -> Result<String, PolicyError<P>> {
        let _scope = self.authorization.internal();
        let (_, collation, _, _, _) =
            self.connection.column_metadata(Some("main"), table, column)?;
        Ok(collation.map_or_else(|| "BINARY".into(), |c| c.to_string_lossy().into_owned()))
    }

    /// The columns `sql` reads and the functions it calls, as SQLite
    /// resolves them while preparing it; it never runs.
    pub fn reads(&self, sql: &str) -> Result<crate::authorization::StatementReads, PolicyError<P>> {
        let _scope = self.authorization.internal();
        let reads = self.authorization.observe_reads();
        self.connection.prepare(sql)?;
        Ok(reads.reads())
    }

    /// Run the host's own statement `sql` with `params`, returning the rows
    /// it changed.
    pub fn execute<Q: Params>(&self, sql: &str, params: Q) -> Result<usize, PolicyError<P>> {
        let _scope = self.authorization.internal();
        let changed = self.with_statement(sql, |statement| {
            statement.execute(params).map_err(crate::Error::from)
        })?;
        self.bound_stream_cache()?;
        Ok(changed)
    }

    /// The first row of the host's own query `sql` with `params`, through
    /// `map`.
    pub fn query_row<T, Q: Params>(
        &self,
        sql: &str,
        params: Q,
        map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, PolicyError<P>> {
        let _scope = self.authorization.internal();
        self.authorization.begin_read_statement();
        let result = self.with_statement(sql, |statement| {
            statement.query_row(params, map).map_err(crate::Error::from)
        });
        self.authorization.record_statement(&crate::Scopes::default());
        result
    }

    /// Every row of the host's own query `sql` with `params`, through `map`.
    pub fn query<T, Q: Params>(
        &self,
        sql: &str,
        params: Q,
        mut map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, PolicyError<P>> {
        let mut values = Vec::new();
        self.for_each::<_, PolicyError<P>>(sql, params, |row| {
            values.push(map(row)?);
            Ok(())
        })?;
        Ok(values)
    }

    /// Stream rows to a consumer with its own error type.
    pub fn for_each<Q: Params, E: From<PolicyError<P>>>(
        &self,
        sql: &str,
        params: Q,
        mut visit: impl FnMut(&Row<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let _scope = self.authorization.internal();
        self.authorization.begin_read_statement();
        let result = self.with_statement(sql, |statement| {
            let mut rows = statement.query(params).map_err(crate::Error::from)?;
            while let Some(row) = rows.next().map_err(crate::Error::from)? {
                visit(row)?;
            }
            Ok(())
        });
        self.authorization.record_statement(&crate::Scopes::default());
        result
    }

    /// `prepared`, or the error the authorizer refused it with.
    fn judged<T>(&self, prepared: rusqlite::Result<T>) -> Result<T, PolicyError<P>> {
        Ok(self.authorization.app_result(prepared)?)
    }

    /// Run the host's own SQL on the connection's cached statement, which
    /// SQLite parses once per connection (`host_statement`).
    fn with_statement<T, E: From<PolicyError<P>>>(
        &self,
        sql: &str,
        run: impl FnOnce(&mut rusqlite::Statement<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut statement = self.host_statement(sql)?;
        // The statement profile reports each execution's own full scans.
        #[cfg(any(test, feature = "profiles"))]
        statement.reset_status(rusqlite::StatementStatus::FullscanStep);
        run(&mut statement)
    }

    /// Prepare `sql` as the host's own statement, compiling every trigger
    /// it would fire and those they fire in turn, and drop it unrun. What
    /// the authorizer refused in an app trigger it compiles is the error.
    pub fn prepare_host(&self, sql: &str) -> Result<(), PolicyError<P>> {
        let prepared = {
            let _scope = self.authorization.internal();
            self.connection.prepare(sql).map(drop)
        };
        self.judged(prepared)
    }

    /// Prepare the app statement `sql`, judged as an app statement is, and
    /// drop it unrun: what preparing it tells the policy is the result.
    pub fn prepare_app(&self, sql: &str) -> rusqlite::Result<()> {
        let sql = self.authorization.check_sql(sql)?;
        self.begin_app_statement()?;
        self.authorization.app_result(self.connection.prepare(sql)).map(drop)
    }

    /// Run the app's statement `sql` with `params`, judged as the app's,
    /// returning the rows it changed.
    pub fn app_execute<Q: Params>(&self, sql: &str, params: Q) -> rusqlite::Result<usize> {
        let sql = self.authorization.check_sql(sql)?;
        self.begin_app_statement()?;
        let mut statement = self.authorization.app_result(self.app_statement(sql))?;
        let _scope = self.authorization.step();
        let changed = self.counting_write(sql, &mut statement, |statement| {
            self.counting_steps(statement, StepsOf::AppWrite, |statement| statement.execute(params))
        });
        let changed = self.authorization.app_result(changed)?;
        drop(statement);
        self.bound_stream_cache()?;
        Ok(changed)
    }

    /// Run the app's statements in `sql`, one after another, each judged as
    /// the app's.
    pub fn app_batch(&self, sql: &str) -> rusqlite::Result<()> {
        self.app_batch_each(sql, |_, step| step())
    }

    /// Run the app's statements in `sql` one at a time, handing `each` the
    /// text of each as SQLite expanded it and a call that steps it through
    /// its rows. `each` runs that call once, between whatever it does before
    /// and after the statement.
    pub fn app_batch_each(
        &self,
        sql: &str,
        mut each: impl FnMut(&str, &mut dyn FnMut() -> rusqlite::Result<()>) -> rusqlite::Result<()>,
    ) -> rusqlite::Result<()> {
        let sql = self.authorization.check_sql(sql)?;
        let mut batch = Batch::new(&self.connection, sql);
        loop {
            self.begin_app_statement()?;
            let Some(mut statement) = self.authorization.app_result(batch.next())? else {
                return Ok(());
            };
            let text = statement.expanded_sql().expect("prepared SQL");
            let mut step = || {
                // Step every row, so SQLite reports an error that a later
                // row raises.
                let result = self.counting_steps(&mut statement, StepsOf::AppWrite, |statement| {
                    let mut rows = statement.raw_query();
                    let _scope = self.authorization.step();
                    while rows.next()?.is_some() {}
                    Ok(())
                });
                self.authorization.app_result(result)
            };
            each(&text, &mut step)?;
        }
    }

    /// SQLite's count of changes to the main schema, read afresh.
    pub fn schema_cookie(&self) -> rusqlite::Result<i64> {
        let _scope = self.authorization.internal();
        self.connection.prepare_cached("PRAGMA main.schema_version")?.query_row([], |r| r.get(0))
    }

    /// Run one migration step inside the open migration transaction. The
    /// policy records which tables its statements write as SQLite prepares
    /// them (coven.md §18.1).
    pub fn migrating<T, E: From<PolicyError<P>>>(
        &self,
        run: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        assert!(!self.observes_commits(), "migrations precede commit observation");
        let result = run()?;
        self.require_transaction()?;
        Ok(result)
    }

    /// The first row of the app's query `sql` with `params`, through `map`;
    /// a read's statement when `recorded` says so.
    pub fn app_query_row<T, Q: Params>(
        &self,
        recorded: Recorded,
        sql: &str,
        params: Q,
        map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let mut map = Some(map);
        let mut value = None;
        self.app_rows(recorded, AppRead::Sql(sql), params, |row| {
            let map = map.take().expect("the first row ends the read");
            value = Some(map(row)?);
            Ok(false)
        })?;
        value.ok_or(rusqlite::Error::QueryReturnedNoRows)
    }

    /// Every row of the app's query `sql` with `params`, through `map`; a
    /// read's statement when `recorded` says so.
    pub fn app_query<T, Q: Params>(
        &self,
        recorded: Recorded,
        sql: &str,
        params: Q,
        map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        self.app_every_row(recorded, AppRead::Sql(sql), params, map)
    }

    /// Every row of the compiled app read `statement` with `params`, through
    /// `map`, as `app_query` reads them, with the footprint the statement
    /// brings: sqlive builds none. A database whose open passed no check of
    /// its schema (`check_compiled_schema`) fails the read with
    /// `CompiledSchemaUnchecked`.
    pub fn app_query_compiled<T, Q: Params>(
        &self,
        recorded: Recorded,
        statement: CompiledStatement,
        params: Q,
        map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        let read = AppRead::Compiled { sql: statement.sql, footprint: statement.footprint };
        self.app_every_row(recorded, read, params, map)
    }

    fn app_every_row<T, Q: Params>(
        &self,
        recorded: Recorded,
        read: AppRead<'_>,
        params: Q,
        mut map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        let mut values = Vec::new();
        self.app_rows(recorded, read, params, |row| {
            values.push(map(row)?);
            Ok(true)
        })?;
        Ok(values)
    }

    /// Run an app statement and hand `each` its rows in order, under the
    /// authorizer's read and step scopes, until the rows end or `each`
    /// answers false.
    fn app_rows<Q: Params>(
        &self,
        recorded: Recorded,
        read: AppRead<'_>,
        params: Q,
        each: impl FnMut(&Row<'_>) -> rusqlite::Result<bool>,
    ) -> rusqlite::Result<()> {
        let sql = match read {
            AppRead::Sql(sql) | AppRead::Compiled { sql, .. } => sql,
        };
        let sql = self.authorization.check_sql(sql)?;
        self.begin_app_statement()?;
        let result = (|| {
            let mut statement = self.app_statement(sql)?;
            // A database whose open passed no check of its schema fails a
            // one-shot compiled read too, though only a live query's run uses
            // the footprint (`live_rows`).
            if let AppRead::Compiled { footprint, .. } = read {
                self.compiled_footprint(footprint)?;
            }
            let owner = crate::authorization::Owner::App;
            self.counting_write(sql, &mut statement, |statement| {
                self.run_rows(recorded, owner, statement, None, params, &[], each)
            })
        })();
        self.authorization.app_result(result)
    }

    /// Run the prepared `statement` of a live query's run, bound to `values`,
    /// and hand `each` its rows in order until they end or `each` answers
    /// false: the run records each table it read in the scope `footprint` gives
    /// these values, or whole with no footprint.
    fn run_bound(
        &self,
        owner: crate::authorization::Owner,
        statement: &mut rusqlite::Statement<'_>,
        footprint: Option<Arc<crate::Footprint>>,
        values: &[crate::SqlValue],
        each: impl FnMut(&Row<'_>) -> rusqlite::Result<bool>,
    ) -> rusqlite::Result<()> {
        let params = rusqlite::params_from_iter(values);
        self.run_rows(Recorded::Yes, owner, statement, footprint, params, values, each)
    }

    /// Run the prepared `statement` with `params`, whose values are
    /// `parameters` where `footprint` reads them, and hand `each` its rows in
    /// order until they end or `each` answers false, under the authorizer's
    /// step scope, counting an app statement's steps. In a live query's run,
    /// each table it read is recorded in the scope `footprint` gives this run.
    fn run_rows<Q: Params>(
        &self,
        recorded: Recorded,
        owner: crate::authorization::Owner,
        statement: &mut rusqlite::Statement<'_>,
        footprint: Option<Arc<crate::Footprint>>,
        params: Q,
        parameters: &[crate::SqlValue],
        mut each: impl FnMut(&Row<'_>) -> rusqlite::Result<bool>,
    ) -> rusqlite::Result<()> {
        // A run that returns as many rows as its LIMIT depends only on the
        // rows up to its last one (SPEC.md section 6).
        let last_row = footprint.as_ref().and_then(|footprint| footprint.last_row(parameters));
        let mut last = None;
        let run = |statement: &mut rusqlite::Statement<'_>| {
            let mut rows = statement.query(params)?;
            let mut returned = 0;
            loop {
                let row = {
                    let _scope = self.authorization.step();
                    self.authorization.app_result(rows.next())?
                };
                let Some(row) = row else { return Ok(()) };
                returned += 1;
                if let Some(last_row) = last_row.as_ref().filter(|found| found.limit == returned) {
                    last = Some(last_row.values(row)?);
                }
                if !each(row)? {
                    return Ok(());
                }
            }
        };
        // The work counts are the app's.
        #[cfg(any(test, feature = "test-utils"))]
        if self.most_read_steps.get().is_some() {
            statement.reset_status(rusqlite::StatementStatus::VmStep);
        }
        let result = match owner {
            crate::authorization::Owner::Host => run(statement),
            _ => self.counting_steps(statement, StepsOf::AppRead, |statement| {
                #[cfg(any(test, feature = "test-utils"))]
                if let Some(most) = self.most_read_steps.get() {
                    let outer = self.steps.arm(most);
                    let result = run(statement);
                    self.steps.disarm(outer);
                    return result;
                }
                run(statement)
            }),
        };
        self.record_app_statement(footprint.as_deref(), parameters, last.as_deref());
        #[cfg(any(test, feature = "test-utils"))]
        if recorded == Recorded::Yes {
            if let Some(log) = self.statement_log.borrow().as_ref() {
                log.push(statement.expanded_sql().expect("prepared SQL"));
            }
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        let _ = recorded;
        result
    }

    /// Wake `checkpoints` after each commit this writer makes
    /// (SPEC.md section 10).
    pub(crate) fn signal_commits(&mut self, checkpoints: crate::upkeep::Wake) {
        self.checkpoints = Some(checkpoints);
    }

    /// Send the main database file's size to `sizes` after each checkpoint
    /// run through `wal_checkpoint`.
    pub(crate) fn send_checkpointed_sizes(&mut self, sizes: tokio::sync::watch::Sender<u64>) {
        self.checkpointed_sizes = Some(sizes);
    }

    /// Tell `statistics` of the rows each commit this writer makes changed
    /// (SPEC.md section 10).
    pub(crate) fn signal_changes(&mut self, statistics: crate::planner_statistics::ChangeWake) {
        self.statistics = Some(statistics);
    }

    /// The rows this connection's statements have changed since it opened,
    /// their triggers' included, as SQLite counts them.
    pub fn changed_rows(&self) -> u64 {
        self.connection.total_changes()
    }

    /// Order this connection's commits and snapshots with `order`, which the
    /// other connections to its database share.
    pub(crate) fn share_commit_order(&mut self, order: Arc<crate::snapshot_rows::CommitOrder>) {
        self.commit_order = order;
    }

    /// Whether the connection's setup registered host tables.
    pub(crate) fn reads_host_tables(&self) -> bool {
        self.host_tables.is_some()
    }

    /// The open transaction reads the host tables' rows as they are now,
    /// until it ends.
    fn take_host_rows(&self) {
        if let Some((_, rows)) = &self.host_tables {
            rows.take();
        }
    }

    /// The transaction ended: the next statement reads the host tables' rows
    /// afresh.
    fn forget_host_rows(&self) {
        if let Some((_, rows)) = &self.host_tables {
            rows.forget();
        }
    }

    /// Judge the changes to the host tables the connection's setup
    /// registered on this connection, which serves its database's handle.
    pub(crate) fn judge_host_changes(self) -> Result<HostAttachment<P>, PolicyError<P>> {
        let (tables, _) = self.host_tables.clone().expect("the connection reads host tables");
        HostAttachment::attach(tables, self)
    }

    /// Serve the handle once the connection opens. A writer given `recorded`
    /// also captures its commits and keeps each operation on those tables.
    pub(crate) fn serve(
        &mut self,
        handle: crate::Handle<P::Failure>,
        recorded: Option<BTreeSet<String>>,
    ) {
        self.authorization.serve(handle.clone());
        self.serving = Some(Serving { handle, recorded: recorded.map(Arc::new) });
    }

    /// The scope in which the app's write SQL runs.
    pub fn write_scope(&self) -> crate::authorization::WriteSql<'_, P> {
        self.authorization.write()
    }

    /// The scope in which app SQL the host runs inside a transaction of its
    /// own writes: the policy judges each statement as in the local scope
    /// (`StatementScope::local`), and SQLite prepares each afresh. Inside a
    /// bulk write, the tables it changes count among the bulk write's.
    pub fn local_scope(&self) -> crate::authorization::LocalSql<'_, P> {
        self.authorization.local()
    }

    /// The tables of `main` that the statements of the write transaction in
    /// progress may write so far, lowercase: each statement prepared or run
    /// again in it, with the triggers and foreign-key actions SQLite
    /// compiles into them. A statement that matches no row still counts.
    pub fn tables_written(&self) -> std::collections::BTreeSet<String> {
        self.authorization.written()
    }

    /// Take the tables [`Self::tables_written`] gives, leaving none, so the
    /// caller can tell what the statements that follow may write; it gives
    /// them back with [`Self::restore_tables_written`].
    pub fn take_tables_written(&self) -> std::collections::BTreeSet<String> {
        self.authorization.take_written()
    }

    /// Add `tables`, which [`Self::take_tables_written`] took, to the tables
    /// the transaction's statements may write.
    pub fn restore_tables_written(&self, tables: &std::collections::BTreeSet<String>) {
        self.authorization.replay_writes(tables);
    }

    /// Refuse with `TransactionEnded` unless a transaction is open: a
    /// statement may have committed or rolled back the one its caller began.
    pub fn require_transaction(&self) -> Result<(), PolicyError<P>> {
        if self.connection.is_autocommit() {
            Err(crate::Error::TransactionEnded)
        } else {
            Ok(())
        }
    }

    fn begin_app_statement(&self) -> rusqlite::Result<()> {
        self.require_transaction()
            .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))?;
        // Migrations may create, rename or rebuild tables between app statements.
        // Ordinary writes reuse what the policy read without querying SQLite's
        // schema.
        self.refresh_policy(Refresh::Changed)?;
        self.authorization.begin_app_call();
        Ok(())
    }

    /// Close the connection, failing if SQLite still holds a statement of
    /// it.
    pub fn close(self) -> Result<(), PolicyError<P>> {
        self.connection.close().map_err(|(_connection, error)| error.into())
    }

    /// Prepare a statement and never finalize it, so SQLite refuses to close
    /// this connection, as it does with `SQLITE_BUSY`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn leave_statement_open(&self) {
        let mut statement = std::ptr::null_mut();
        // SAFETY: the handle is this live connection's and the text is a
        // NUL-terminated literal. This function never uses or finalizes the
        // statement.
        let prepared = unsafe {
            rusqlite::ffi::sqlite3_prepare_v2(
                self.connection.handle(),
                c"SELECT 1".as_ptr(),
                -1,
                &mut statement,
                std::ptr::null_mut(),
            )
        };
        assert_eq!(prepared, rusqlite::ffi::SQLITE_OK);
    }

    /// Call `callback` at each point this connection's write transactions
    /// pass as they commit, from now on.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_commit_point(
        &self,
        callback: impl Fn(crate::test_records::CommitPoint) + Send + 'static,
    ) {
        *self.commit_points.borrow_mut() = Some(Box::new(callback));
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn commit_point(&self, point: crate::test_records::CommitPoint) {
        if let Some(callback) = self.commit_points.borrow().as_ref() {
            callback(point);
        }
    }
}

/// An app read: its SQL, whose footprint sqlive builds, or a compiled
/// statement's SQL and the encoded footprint it brings.
#[derive(Clone, Copy)]
enum AppRead<'a> {
    Sql(&'a str),
    Compiled { sql: &'static str, footprint: &'static [u8] },
}

/// A connection's policy inside one scope (`Connection::within`), which it
/// leaves when dropped.
struct EnteredScope<'a, P: Policy> {
    policy: &'a P,
    scope: P::Scope,
}

impl<P: Policy> Drop for EnteredScope<'_, P> {
    fn drop(&mut self) {
        self.policy.leave(&self.scope);
    }
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod tests;
