//! The statements each connection keeps prepared, the app's and the host's,
//! and what the database keeps of each.
//!
//! SQLite compiles into each statement every trigger it can fire, and the
//! views those read, so preparing an app write can cost far more than running
//! it. The authorizer judges a statement and learns what it reads only as
//! SQLite prepares it, so sqlive keeps that judgment for each later run of the
//! prepared statement: a run from the cache, in a one-shot read, a live
//! query's run or a write that the judgment allows, records the same reads.
//! The app's statements and the host's are judged by different rules, so each
//! keeps judgments of its own.
//!
//! A statement's judgment, and what it lets a live query narrow (its footprint),
//! depend on its SQL, the schema, and the SQL functions and whole views its
//! connection was set up with. A database sets each of its connections up
//! alike, so they share one map of statements, with one entry for each
//! statement against each schema that holds both: a judgment one connection
//! learned holds on each, and one connection builds each footprint for all. Each
//! connection keeps only its prepared statements, in SQLite's cache. The
//! footprints of one schema look their names up in one read of it (`MainSchema`),
//! which the map keeps beside them. A compiled statement brings the footprint its
//! compiler built, which holds true of the schema once the database's open
//! found it to be the one the compiler built against
//! (`check_compiled_schema`): the database keeps the record of that check, and
//! each compiled footprint decoded once, apart from the map.

use super::HostSql;
use crate::authorization::{AppKeeping, Judgment, Policy, PolicyError};
use crate::FootprintSize;
use crate::MainSchema;
use crate::ReadReport;
use crate::{CompiledFootprint, Footprint, SchemaFingerprint};
use panic_as_error::locks::{lock_unpoisoned, wait_unpoisoned};
use rusqlite::{CachedStatement, Statement};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

/// How many statements a database keeps judgments and footprints of: more than an
/// app and its host run, but bounded for SQL built with values in its text.
const RECORDED: usize = 512;

/// What the database keeps of each statement, by the schema and its SQL: how
/// the authorizer judged it, and what it lets a live query narrow. A
/// database's connections share one; a connection opened outside a database
/// keeps its own.
pub(crate) struct KeptStatements {
    kept: Mutex<Kept>,
    /// Whether the database's open found its schema to be the one the app's
    /// build compiled against (`HostSql::check_compiled_schema`), shared with
    /// each connection's authorizer, which refuses a change to the main schema
    /// from then on.
    checked: Arc<AtomicBool>,
    /// The footprints of the compiled statements, decoded, by the address of
    /// the footprint's bytes: equal bytes at two addresses give equal
    /// footprints. They hold true of the schema the check passed on, which
    /// stays while the database is open, so no schema keys them. No bound
    /// keeps them: an app compiles a fixed set of statements.
    compiled: Mutex<HashMap<usize, Arc<Footprint>>>,
    /// Held by the one caller reading a schema, apart from `kept`, so that
    /// the callers of footprints already built don't wait for the read.
    reading: Mutex<()>,
    /// Woken as each build ends, for the callers waiting for its footprint.
    ended: Condvar,
    /// What a test runs as the next caller waits.
    #[cfg(test)]
    next_wait: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// What the map keeps for each schema cookie.
struct Kept(BTreeMap<i64, SchemaStatements>);

/// What the map keeps for one schema.
#[derive(Default)]
struct SchemaStatements {
    /// The schema, once a build has read it.
    schema: Option<Arc<MainSchema>>,
    /// Each statement, by its SQL.
    statements: HashMap<String, KeptStatement>,
}

/// A connection's view of whether the database's open found its schema to be
/// the one the app's build compiled against (`HostSql::check_compiled_schema`),
/// which its authorizer reads to refuse a change to the main schema from then
/// on.
pub(crate) struct SchemaChecked(Arc<AtomicBool>);

impl SchemaChecked {
    /// Whether the check passed.
    pub(crate) fn passed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// What the map keeps of one statement against one schema.
#[derive(Default)]
struct KeptStatement {
    /// What the authorizer learned of it as SQLite prepared it, by whom it
    /// judged it as.
    judgments: HashMap<JudgedAs, Judgment>,
    /// Its footprint, once a live query's run has asked for it.
    footprint: Option<FootprintState>,
}

enum FootprintState {
    /// A connection builds the footprint now.
    Building,
    Built(Arc<Footprint>),
}

impl Kept {
    /// Make way for the first footprint of `schema`, when the map keeps none:
    /// drop what every earlier schema kept, whose last readers are ending,
    /// and leave a later schema's kept.
    fn enter(&mut self, schema: i64) {
        if !self.0.contains_key(&schema) {
            self.0 = self.0.split_off(&schema);
        }
    }

    /// The entry of `sql` against `schema`, made after `enter`. Once the
    /// map holds [`RECORDED`] statements, every one goes but those whose footprint
    /// is being built, which their builds end.
    fn entry(&mut self, schema: i64, sql: &str) -> &mut KeptStatement {
        self.enter(schema);
        if self.0.values().map(|of| of.statements.len()).sum::<usize>() >= RECORDED {
            for of in self.0.values_mut() {
                of.statements
                    .retain(|_, kept| matches!(kept.footprint, Some(FootprintState::Building)));
            }
        }
        self.0.entry(schema).or_default().statements.entry(sql.to_owned()).or_default()
    }

    /// The statement `sql` against `schema`, when the map keeps it.
    fn statement(&self, schema: i64, sql: &str) -> Option<&KeptStatement> {
        self.0.get(&schema).and_then(|of| of.statements.get(sql))
    }

    /// End a build of `sql`'s footprint against `schema`, keeping what it built,
    /// unless a later schema dropped that one meanwhile.
    fn end(&mut self, schema: i64, sql: &str, built: Option<Arc<Footprint>>) {
        let Some(of) = self.0.get_mut(&schema) else { return };
        let Some(statement) = of.statements.get_mut(sql) else { return };
        statement.footprint = built.map(FootprintState::Built);
    }
}

impl KeptStatements {
    /// A map that holds no statement yet.
    pub(crate) fn new() -> Self {
        Self {
            kept: Mutex::new(Kept(BTreeMap::new())),
            checked: Arc::new(AtomicBool::new(false)),
            compiled: Mutex::new(HashMap::new()),
            reading: Mutex::new(()),
            ended: Condvar::new(),
            #[cfg(test)]
            next_wait: Mutex::new(None),
        }
    }

    /// The footprint of `sql` against `schema`, which `build` builds when none is
    /// kept. One caller builds a footprint at a time: the others wait for it, and
    /// one of them builds it when that build fails or panics. Builds of
    /// different footprints run beside each other.
    fn footprint(
        &self,
        schema: i64,
        sql: &str,
        build: impl FnOnce() -> rusqlite::Result<Arc<Footprint>>,
    ) -> rusqlite::Result<Arc<Footprint>> {
        let mut kept = lock_unpoisoned(&self.kept);
        loop {
            match kept.statement(schema, sql).and_then(|statement| statement.footprint.as_ref()) {
                Some(FootprintState::Built(footprint)) => return Ok(Arc::clone(footprint)),
                Some(FootprintState::Building) => {
                    #[cfg(test)]
                    if let Some(run) = lock_unpoisoned(&self.next_wait).take() {
                        run();
                    }
                    kept = wait_unpoisoned(&self.ended, kept);
                }
                None => break,
            }
        }
        kept.entry(schema, sql).footprint = Some(FootprintState::Building);
        drop(kept);
        let mut building = FootprintBuild { statements: self, schema, sql, built: None };
        let footprint = build()?;
        building.built = Some(Arc::clone(&footprint));
        Ok(footprint)
    }

    /// The schema `cookie` counts, for a footprint being built against it, which
    /// `read` reads when the map keeps none. A caller waits while another
    /// reads, and reads itself when that read fails or panics. A read that
    /// ends after a later schema dropped its entry is kept for no other build.
    fn schema(
        &self,
        cookie: i64,
        read: impl FnOnce() -> rusqlite::Result<MainSchema>,
    ) -> rusqlite::Result<Arc<MainSchema>> {
        let _reading = lock_unpoisoned(&self.reading);
        let kept = lock_unpoisoned(&self.kept).0.get(&cookie).and_then(|of| of.schema.clone());
        if let Some(schema) = kept {
            return Ok(schema);
        }
        let schema = Arc::new(read()?);
        if let Some(of) = lock_unpoisoned(&self.kept).0.get_mut(&cookie) {
            of.schema = Some(Arc::clone(&schema));
        }
        Ok(schema)
    }

    /// The record that the database's open found its schema to be the one the
    /// app's build compiled against, which each connection's authorizer reads.
    pub(crate) fn checked(&self) -> SchemaChecked {
        SchemaChecked(Arc::clone(&self.checked))
    }

    /// The compiled footprint whose bytes are `encoded`, which `decode` decodes
    /// when no connection has yet. Two connections that decode one footprint
    /// at once each do, and the first kept is the database's.
    fn compiled(
        &self,
        encoded: &'static [u8],
        decode: impl FnOnce() -> rusqlite::Result<Footprint>,
    ) -> rusqlite::Result<Arc<Footprint>> {
        let address = encoded.as_ptr() as usize;
        if let Some(footprint) = lock_unpoisoned(&self.compiled).get(&address) {
            return Ok(Arc::clone(footprint));
        }
        let footprint = Arc::new(decode()?);
        Ok(Arc::clone(lock_unpoisoned(&self.compiled).entry(address).or_insert(footprint)))
    }

    /// Replay into `authorization` the reads of `sql`'s judgment as
    /// `judged_as` against `schema`, when the map keeps one that `allows`.
    /// Whether it kept one.
    fn replay(
        &self,
        schema: i64,
        judged_as: JudgedAs,
        sql: &str,
        allows: impl Fn(&Judgment) -> bool,
        authorization: &crate::authorization::SqlAuthorization<impl Policy>,
    ) -> bool {
        let kept = lock_unpoisoned(&self.kept);
        let judgment = kept.statement(schema, sql).and_then(|of| of.judgments.get(&judged_as));
        match judgment.filter(|judgment| allows(judgment)) {
            Some(judgment) => {
                authorization.replay_reads(&judgment.reads);
                authorization.replay_writes(&judgment.writes);
                true
            }
            None => false,
        }
    }

    /// Keep `judgment`, which the authorizer learned of `sql` as `judged_as`
    /// as SQLite prepared it against `schema`.
    fn judged(&self, schema: i64, judged_as: JudgedAs, sql: &str, judgment: Judgment) {
        lock_unpoisoned(&self.kept).entry(schema, sql).judgments.insert(judged_as, judgment);
    }

    /// How many judgments and whether a footprint the map keeps of `sql` against
    /// `schema`, for tests of what the database keeps.
    #[cfg(test)]
    fn kept_of(&self, schema: i64, sql: &str) -> Option<(usize, bool)> {
        let kept = lock_unpoisoned(&self.kept);
        let statement = kept.statement(schema, sql)?;
        Some((
            statement.judgments.len(),
            matches!(statement.footprint, Some(FootprintState::Built(_))),
        ))
    }

    /// Run `run` as the next caller waits for a footprint being built.
    #[cfg(test)]
    fn on_next_wait(&self, run: impl FnOnce() + Send + 'static) {
        assert!(lock_unpoisoned(&self.next_wait).replace(Box::new(run)).is_none());
    }
}

/// One footprint's build, which ends as it drops, whether it built the footprint,
/// failed or panicked, and wakes the callers waiting for it.
struct FootprintBuild<'a> {
    statements: &'a KeptStatements,
    schema: i64,
    sql: &'a str,
    built: Option<Arc<Footprint>>,
}

impl Drop for FootprintBuild<'_> {
    fn drop(&mut self) {
        lock_unpoisoned(&self.statements.kept).end(self.schema, self.sql, self.built.take());
        self.statements.ended.notify_all();
    }
}

pub(super) struct AppStatements {
    /// The schema the statements in SQLite's cache were prepared against.
    schema: Cell<Option<i64>>,
    /// What the database keeps of each statement, shared with its other
    /// connections.
    kept: Arc<KeptStatements>,
    /// App statements SQLite prepared, for tests of the cache.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fresh: Cell<usize>,
    /// The host's statements SQLite prepared to be kept, for tests of the
    /// cache.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) host_fresh: Cell<usize>,
}

impl AppStatements {
    /// No statement prepared yet, keeping what it learns of each in `kept`.
    pub(super) fn new(kept: Arc<KeptStatements>) -> Self {
        Self {
            schema: Cell::new(None),
            kept,
            #[cfg(any(test, feature = "test-utils"))]
            fresh: Cell::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            host_fresh: Cell::new(0),
        }
    }
}

impl<P: Policy> HostSql<P> {
    /// One app statement, from the cache when this connection prepared it
    /// before against the same schema, in the same context, and its judgment
    /// allows it here. A connection that serves no handle is opening or
    /// migrating, where the schema is changing: it prepares each statement
    /// afresh. Once it serves one, the statement is kept or prepared afresh
    /// where `app_keeping` names.
    pub(super) fn app_statement(&self, sql: &str) -> rusqlite::Result<AppStatement<'_>> {
        if self.serving.is_none() {
            return self.fresh_statement(sql, None);
        }
        let schema = self.app_schema_cookie()?;
        let context = match self.authorization.app_keeping() {
            AppKeeping::Kept(context) => context,
            AppKeeping::Fresh => return self.fresh_statement(sql, Some(schema)),
        };
        self.keep_for_schema(schema);
        let judged_as = JudgedAs::App { policy: context.policy, local: context.local };
        let allows = |judgment: &Judgment| judgment.allows(context);
        let statement = self.kept_statement(schema, judged_as, sql, allows)?;
        Ok(AppStatement::Cached { statement, schema })
    }

    /// The app statement `sql` prepared for this use alone, which runs
    /// against the schema `schema` counts, when the schema is not changing.
    fn fresh_statement(
        &self,
        sql: &str,
        schema: Option<i64>,
    ) -> rusqlite::Result<AppStatement<'_>> {
        #[cfg(any(test, feature = "test-utils"))]
        self.app_statements.fresh.set(self.app_statements.fresh.get() + 1);
        Ok(AppStatement::Fresh { statement: self.connection.prepare(sql)?, schema })
    }

    /// The host's own statement `sql`, from the cache when this connection
    /// prepared it before as the host's, and, in a live query's run, against
    /// the same schema. A run records what it reads either way.
    pub(super) fn host_statement(&self, sql: &str) -> Result<CachedStatement<'_>, PolicyError<P>> {
        // Outside a live query's run nothing uses what a statement reads, so
        // only the first one needs a schema to keep its judgment for: a later
        // run that finds another drops the statements prepared against the
        // schema before.
        let schema = match self.app_statements.schema.get() {
            Some(schema) if !self.authorization.capturing_reads() => schema,
            _ => {
                let schema = self.app_schema_cookie()?;
                self.keep_for_schema(schema);
                schema
            }
        };
        let statement = self.kept_statement(schema, JudgedAs::Host, sql, |_| true);
        Ok(self.authorization.app_result(statement)?)
    }

    /// Drop every statement in SQLite's cache unless it was prepared against
    /// `schema`: a statement prepared against another schema is no longer
    /// judged as it would be now. The database drops the judgments of a
    /// schema as the first statement of a later one is kept.
    fn keep_for_schema(&self, schema: i64) {
        if self.app_statements.schema.get() != Some(schema) {
            self.connection.flush_prepared_statement_cache();
            self.app_statements.schema.set(Some(schema));
        }
    }

    /// The cached statement `sql`, judged as `judged_as` against `schema`:
    /// SQLite prepares it unless the cache holds it and the database keeps a
    /// judgment of it that `allows`, whose reads are then recorded as
    /// preparing it would record them.
    fn kept_statement(
        &self,
        schema: i64,
        judged_as: JudgedAs,
        sql: &str,
        allows: impl Fn(&Judgment) -> bool,
    ) -> rusqlite::Result<CachedStatement<'_>> {
        let prepare = || self.authorization.judging(|| self.connection.prepare_cached(sql));
        let (statement, judgment) = prepare();
        let mut statement = statement?;
        let judgment = match judgment {
            Some(judgment) => judgment,
            None => {
                let kept = &self.app_statements.kept;
                if kept.replay(schema, judged_as, sql, &allows, &self.authorization) {
                    return Ok(statement);
                }
                // The cache holds a statement SQLite prepared to be judged
                // another way, or one whose judgment is gone.
                statement.discard();
                let (prepared, judgment) = prepare();
                statement = prepared?;
                // SQLite prepared this one, so it asked the authorizer about
                // nothing, as for `VACUUM`: sqlive can't judge it, or know
                // what it reads.
                judgment.ok_or_else(|| {
                    let refused: PolicyError<P> = crate::Error::StatementForbidden {
                        operation: "a statement SQLite asks nothing about",
                    };
                    rusqlite::Error::UserFunctionError(Box::new(refused))
                })?
            }
        };
        #[cfg(any(test, feature = "test-utils"))]
        {
            let count = match judged_as {
                JudgedAs::App { .. } => &self.app_statements.fresh,
                JudgedAs::Host => &self.app_statements.host_fresh,
            };
            count.set(count.get() + 1);
        }
        self.app_statements.kept.judged(schema, judged_as, sql, judgment);
        Ok(statement)
    }

    /// What `statement` lets the live query reading it narrow; `None`
    /// outside a live query's read.
    pub(super) fn live_footprint(
        &self,
        sql: &str,
        statement: &Statement<'_>,
        schema: Option<i64>,
    ) -> rusqlite::Result<Option<Arc<crate::Footprint>>> {
        if !self.authorization.capturing_reads() {
            return Ok(None);
        }
        self.footprint(sql, statement, schema).map(Some)
    }

    /// End the statement begun last: each table it read in the scope `footprint`
    /// gives it for this run, which returned `last` as the ORDER BY's values
    /// of the row the footprint's `last_row` names, or whole.
    pub(super) fn record_app_statement(
        &self,
        footprint: Option<&crate::Footprint>,
        parameters: &[crate::SqlValue],
        last: Option<&[crate::SqlValue]>,
    ) {
        let scopes = match footprint {
            Some(footprint) => footprint.scopes(parameters, last),
            None => crate::Scopes::default(),
        };
        self.authorization.record_statement(&scopes);
    }

    /// Run `run` on `statement`, counting the SQLite virtual machine steps it
    /// ran as `steps` (WorkCounts).
    pub(super) fn counting_steps<T>(
        &self,
        statement: &mut Statement<'_>,
        steps: StepsOf,
        run: impl FnOnce(&mut Statement<'_>) -> T,
    ) -> T {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let (result, ran) = steps_of(statement, run);
            self.record_work(|work| match steps {
                StepsOf::AppRead => {
                    work.app_read_steps += ran;
                    work.app_read_statements += 1;
                }
                StepsOf::AppWrite => work.app_write_steps += ran,
                StepsOf::Lookup => work.lookup_steps += ran,
            });
            result
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        {
            let _ = steps;
            run(statement)
        }
    }

    /// Run `run` on `statement`, prepared from the app's `sql`, counting what it
    /// ran and changed under `sql` when it writes and ends without an error
    /// (`WriteWork`).
    pub(super) fn counting_write<T>(
        &self,
        sql: &str,
        statement: &mut Statement<'_>,
        run: impl FnOnce(&mut Statement<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(counter) = self.work.borrow().as_ref().filter(|_| !statement.readonly()) {
            let (result, steps) = steps_of(statement, run);
            let result = result?;
            let rows = usize::try_from(self.connection.changes()).expect("a count of rows");
            counter.record_write(sql, crate::test_records::WriteWork { steps, rows });
            return Ok(result);
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        let _ = sql;
        run(statement)
    }

    /// What `statement`, prepared from `sql`, lets a live query narrow. When
    /// `schema` names the schema the statement was prepared against, the footprint
    /// is kept for the database while the schema stays; the footprint depends on
    /// the SQL and the schema alone, so an app statement and a host statement
    /// of the same text share it.
    pub(super) fn footprint(
        &self,
        sql: &str,
        statement: &Statement<'_>,
        schema: Option<i64>,
    ) -> rusqlite::Result<Arc<Footprint>> {
        let Some(cookie) = schema else {
            return self.build_footprint(None, sql, statement);
        };
        self.app_statements
            .kept
            .footprint(cookie, sql, || self.build_footprint(Some(cookie), sql, statement))
    }

    /// Check that the database's schema is the one the app's build compiled
    /// its statements against: `built`, which the schema this connection reads
    /// now, its host tables among its tables, and the functions and
    /// collations registered on it must match. An object or function the
    /// policy calls the host's own (`Policy::host_object`) and `built` doesn't
    /// list is left out. Once the check passes, the database runs compiled
    /// reads, and every connection's authorizer refuses a statement that
    /// changes the main schema, the host's own included: the schema stays the
    /// one the check passed on while the database is open.
    ///
    /// # Errors
    ///
    /// `CompiledSchemaDiffers`, naming each entry that differs, when the
    /// schema differs.
    pub fn check_compiled_schema(&self, built: &SchemaFingerprint) -> Result<(), PolicyError<P>> {
        let host = self.host_tables.as_ref().map(|(tables, _)| tables.schema());
        let database =
            self.authorization.unrecorded(|| SchemaFingerprint::read(&self.connection, host))?;
        if let Some(differs) = built.differences(&database, |name| self.policy.host_object(name)) {
            return Err(crate::Error::CompiledSchemaDiffers(differs));
        }
        self.app_statements.kept.checked.store(true, Ordering::Release);
        Ok(())
    }

    /// The footprint a compiled statement brings as `encoded`, decoded once
    /// for the database. A database whose open passed no check of its schema
    /// (`check_compiled_schema`) fails the statement with
    /// `CompiledSchemaUnchecked`: the footprint could narrow by a column or a
    /// key the database doesn't hold.
    pub(super) fn compiled_footprint(
        &self,
        encoded: &'static [u8],
    ) -> rusqlite::Result<Arc<Footprint>> {
        let failed = |error: PolicyError<P>| rusqlite::Error::UserFunctionError(Box::new(error));
        if !self.app_statements.kept.checked.load(Ordering::Acquire) {
            return Err(failed(crate::Error::CompiledSchemaUnchecked));
        }
        self.app_statements.kept.compiled(encoded, || {
            CompiledFootprint::decode(encoded)
                .map_err(|error| failed(crate::Error::UndecodableFootprint(error)))
        })
    }

    /// The main schema as this connection's footprints look it up, its host
    /// tables among its tables.
    fn read_schema(&self) -> rusqlite::Result<MainSchema> {
        let mut schema = MainSchema::read(&self.connection)?;
        if let Some((tables, _)) = &self.host_tables {
            schema.add_host_tables(tables.schema());
        }
        Ok(schema)
    }

    /// Build `statement`'s footprint against the schema `cookie` counts, or, with
    /// no cookie to keep a read under, against a read of its own.
    fn build_footprint(
        &self,
        cookie: Option<i64>,
        sql: &str,
        statement: &Statement<'_>,
    ) -> rusqlite::Result<Arc<Footprint>> {
        let started = Instant::now();
        let footprint = self.authorization.unrecorded(|| {
            let schema = match cookie {
                Some(cookie) => self.app_statements.kept.schema(cookie, || self.read_schema())?,
                None => Arc::new(self.read_schema()?),
            };
            Footprint::build(&self.connection, &schema, sql, statement)
        })?;
        let built_in = started.elapsed();
        let FootprintSize { sources, cores, edges } = footprint.size;
        tracing::debug!(sources, cores, edges, ?built_in, "sqlive built a footprint");
        if let Some(whole) = ReadReport::of(&footprint).whole() {
            tracing::debug!(sql, %whole, "a live query's statement reads tables or views whole");
        }
        #[cfg(any(test, feature = "test-utils"))]
        self.record_work(|work| {
            work.footprints_built += 1;
            work.footprint_size += footprint.size;
            work.footprint_time += built_in;
        });
        Ok(Arc::new(footprint))
    }
}

/// Whom the authorizer judged a kept statement as.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum JudgedAs {
    /// The host's own statement.
    Host,
    /// The app's, by the policy `Policy::statement_key` names, and whether in
    /// the host's local scope, which the policy judges by rules of its own.
    App { policy: u64, local: bool },
}

/// Whose statement's steps a connection ran (WorkCounts).
#[derive(Clone, Copy)]
pub(super) enum StepsOf {
    /// The app's own statement that returns rows.
    AppRead,
    /// The app's own statement run for its changes.
    AppWrite,
    /// sqlive's lookup judging whether a write reruns a live query
    /// (SPEC.md section 7).
    Lookup,
}

/// An app statement, kept prepared or prepared for this use alone.
pub(super) enum AppStatement<'connection> {
    /// Kept prepared, against the schema `schema`.
    Cached { statement: CachedStatement<'connection>, schema: i64 },
    /// Prepared for this use alone, against the schema `schema` counts, or
    /// against a schema that is changing, with no cookie.
    Fresh { statement: Statement<'connection>, schema: Option<i64> },
}

impl AppStatement<'_> {
    /// The schema the statement was prepared against, `None` while the schema
    /// is changing (opening or migrating).
    pub(super) fn schema(&self) -> Option<i64> {
        match self {
            Self::Cached { schema, .. } => Some(*schema),
            Self::Fresh { schema, .. } => *schema,
        }
    }
}

impl<'connection> std::ops::Deref for AppStatement<'connection> {
    type Target = Statement<'connection>;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Cached { statement, .. } => statement,
            Self::Fresh { statement, .. } => statement,
        }
    }
}

impl std::ops::DerefMut for AppStatement<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Cached { statement, .. } => statement,
            Self::Fresh { statement, .. } => statement,
        }
    }
}

/// What `run` gives on `statement`, and the SQLite virtual machine steps it
/// ran. SQLite counts a statement's steps from its preparation, so a kept
/// statement's count includes its earlier runs.
#[cfg(any(test, feature = "test-utils"))]
fn steps_of<T>(
    statement: &mut Statement<'_>,
    run: impl FnOnce(&mut Statement<'_>) -> T,
) -> (T, usize) {
    let before = statement.get_status(rusqlite::StatementStatus::VmStep);
    let result = run(statement);
    let after = statement.get_status(rusqlite::StatementStatus::VmStep);
    (result, after.wrapping_sub(before) as u32 as usize)
}

#[cfg(test)]
#[path = "app_statements_tests.rs"]
mod tests;
