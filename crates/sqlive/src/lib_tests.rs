//! A database over plain tables for sqlive's own tests: a writer, its
//! readers and live queries, under `NoPolicy`, in a directory of its own.

use crate::{
    Database, Handle, HandleFailure, HostSql, LiveQuery, NoPolicy, Options, PolicyError,
    ReconfigurableLiveQuery, Values,
};
use panic_as_error::locks::{lock_unpoisoned, read_unpoisoned, write_unpoisoned};
use panic_as_error::{Bug, BugSink, BugSinkRef, CarriesBug};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

/// The error a test's call fails with.
pub(crate) type TestError = PolicyError<NoPolicy>;

/// A run that fails before it records a read names nothing whose change
/// would undo its failure, so the next commit runs it again.
#[tokio::test]
async fn a_live_query_whose_reader_did_not_open_runs_after_the_next_commit() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows("SELECT id FROM items", no_values(), |r| r.get::<_, i64>(0));
    // No reader is open yet, and the setup of one that opens now fails.
    db.refuse_new_connections(true);
    assert!(next_result(&mut query).await.is_err());
    db.refuse_new_connections(false);
    db.commit("INSERT INTO items VALUES (1)");
    assert!(query.is_marked_for_rerun());
    assert_eq!(next(&mut query).await, [1]);
    db.close();
}

#[tokio::test]
async fn a_live_query_whose_read_did_not_begin_runs_after_the_next_commit() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows("SELECT id FROM items", no_values(), |r| r.get::<_, i64>(0));
    let on_readers = |sql| {
        db.with_database(|database| database.each_reader(|reader| reader.batch(sql).unwrap()))
    };
    // A reader already in a transaction refuses the run's own.
    on_readers("BEGIN");
    assert!(next_result(&mut query).await.is_err());
    on_readers("ROLLBACK");
    db.commit("INSERT INTO items VALUES (1)");
    assert!(query.is_marked_for_rerun());
    assert_eq!(next(&mut query).await, [1]);
    db.close();
}

/// A commit that lands while such a run fails runs the query again, with no
/// later commit.
#[test]
fn a_commit_during_a_run_that_fails_before_reading_runs_the_query_again() {
    let bugs = Arc::<HeardBugs>::default();
    let handle = Handle::<HandleFailure>::new(bugs.clone(), Vec::new());
    let writes = handle.clone();
    let mut query = LiveQuery::new(ReconfigurableLiveQuery::new(
        (),
        Arc::new(move |(), _| {
            let judged = writes.judge(Vec::new(), None, &mut |_| unreachable!()).unwrap();
            writes.commit(judged, None);
            Err::<(), _>(QueryError(crate::Error::Closed))
        }),
        QueryError,
        &handle,
        bugs,
    ));
    assert!(query.run_changed().unwrap().is_err());
    assert!(query.is_marked_for_rerun());
}

/// A table of ids, and a query of them that has answered.
fn answered_ids(sql: &str) -> (TestDatabase, LiveQuery<Vec<i64>, QueryError>) {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows(sql, no_values(), |r| r.get::<_, i64>(0));
    query.run_changed().unwrap().unwrap();
    (db, query)
}

/// A write marks the query it changes before its call returns, and another
/// thread reads the mark while the query has yet to run.
#[test]
fn a_write_sets_the_mark_of_a_query_it_changes_before_it_returns() {
    let (db, query) = answered_ids("SELECT id FROM items");
    let mark = query.mark();
    assert!(!mark.is_set());
    db.commit("INSERT INTO items VALUES (1)");
    std::thread::spawn(move || assert!(mark.is_set())).join().unwrap();
    db.close();
}

#[test]
fn a_write_leaves_the_mark_of_a_query_it_does_not_change_unset() {
    let (db, query) = answered_ids("SELECT id FROM items WHERE id = 1");
    let mark = query.mark();
    db.commit("INSERT INTO items VALUES (2)");
    assert!(!mark.is_set());
    db.close();
}

/// A commit made while a run reads is judged as the read ends.
#[test]
fn a_commit_during_a_run_sets_the_mark_by_its_return_and_the_next_run_clears_it() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let (mut query, entered, release) = db.subscribe_paused(
        "SELECT id FROM items",
        no_values(),
        |r| r.get::<_, i64>(0),
        PauseAt::AfterSql,
    );
    let mark = query.mark();
    let run = std::thread::spawn(move || {
        query.run_changed().unwrap().unwrap();
        query
    });
    entered.blocking_recv().unwrap();
    db.commit("INSERT INTO items VALUES (1)");
    assert!(!mark.is_set());
    release.send(()).unwrap();
    let mut query = run.join().unwrap();
    assert!(mark.is_set());
    query.run_changed().unwrap().unwrap();
    assert!(!mark.is_set());
    db.close();
}

/// A `changed` future keeps the query's subscription after the query drops.
#[test]
fn a_query_mark_reads_unset_after_its_query_drops() {
    let (db, query) = answered_ids("SELECT id FROM items");
    let mark = query.mark();
    let changed = query.changed();
    db.commit("INSERT INTO items VALUES (1)");
    assert!(mark.is_set());
    drop(query);
    assert!(!mark.is_set());
    #[cfg(debug_assertions)]
    assert_eq!(db.handle().undelivered_live_queries(), 0);
    drop(changed);
    db.close();
}

#[test]
fn a_comparison_panic_ends_a_blocking_live_query() {
    #[derive(Clone)]
    struct Value;

    impl PartialEq for Value {
        fn eq(&self, _other: &Self) -> bool {
            panic!("comparing live results failed")
        }
    }

    let bugs = Arc::<HeardBugs>::default();
    let handle = Handle::<HandleFailure>::new(bugs.clone(), Vec::new());
    let mut query = LiveQuery::new(ReconfigurableLiveQuery::new(
        (),
        Arc::new(|(), commits| {
            commits.finish(vec![crate::TableRead::new(
                "items".into(),
                BTreeSet::new(),
                crate::RowScope::All,
                false,
            )]);
            Ok(Value)
        }),
        QueryError,
        &handle,
        bugs,
    ));
    assert!(matches!(query.next_blocking(), Some(Ok(Value))));
    let changes =
        vec![crate::RowChange { table: "items".into(), column: String::new(), rows: None }];
    let judged = handle.judge(changes, None, &mut |_| panic!("the query has no lookup")).unwrap();
    handle.commit(judged, None);

    assert!(matches!(query.next_blocking(), Some(Err(QueryError(crate::Error::Bug(_))))));
    assert!(query.next_blocking().is_none());
    #[cfg(debug_assertions)]
    assert_eq!(handle.undelivered_live_queries(), 0);
}

/// The error a test's live query fails with: sqlive's own, which may carry
/// the bug of a run that panicked.
#[derive(Debug)]
pub(crate) struct QueryError(pub(crate) TestError);

impl From<TestError> for QueryError {
    fn from(error: TestError) -> Self {
        Self(error)
    }
}

impl From<rusqlite::Error> for QueryError {
    fn from(error: rusqlite::Error) -> Self {
        Self(error.into())
    }
}

impl CarriesBug for QueryError {
    fn bug(&self) -> Option<&Bug> {
        match &self.0 {
            crate::Error::Bug(bug) | crate::Error::HandleFailed(bug) => Some(bug),
            _ => None,
        }
    }
}

/// The app's reads on one connection, as a one-shot read runs them.
#[derive(Clone, Copy)]
pub(crate) struct TestRead<'a>(pub(crate) &'a HostSql<NoPolicy>);

impl TestRead<'_> {
    /// The first row of the app's query `sql`, through `map`.
    pub(crate) fn query_row<T, Q: rusqlite::Params>(
        &self,
        sql: &str,
        params: Q,
        map: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        self.0.app_query_row(crate::Recorded::Yes, sql, params, map)
    }

    /// Every row of the app's query `sql`, through `map`.
    pub(crate) fn query<T, Q: rusqlite::Params>(
        &self,
        sql: &str,
        params: Q,
        map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Vec<T>> {
        self.0.app_query(crate::Recorded::Yes, sql, params, map)
    }
}

/// One statement of a test's live query, with the values it binds.
#[derive(Clone)]
pub(crate) struct TestStatement {
    kind: StatementKind,
    values: Values,
}

#[derive(Clone)]
enum StatementKind {
    App(String),
    Compiled(crate::CompiledStatement),
    Host(String),
}

impl TestStatement {
    fn live(&self) -> crate::LiveStatement<'_> {
        let values = self.values.clone();
        match &self.kind {
            StatementKind::App(sql) => crate::LiveStatement::app(sql, values),
            StatementKind::Compiled(statement) => {
                crate::LiveStatement::compiled(*statement, values)
            }
            StatementKind::Host(sql) => crate::LiveStatement::host(sql, values),
        }
    }
}

/// The app's SELECT `sql`, bound to `values`.
pub(crate) fn app(sql: impl Into<String>, values: Values) -> TestStatement {
    TestStatement { kind: StatementKind::App(sql.into()), values }
}

/// The compiled read `statement`, bound to `values`.
pub(crate) fn compiled_read(statement: crate::CompiledStatement, values: Values) -> TestStatement {
    TestStatement { kind: StatementKind::Compiled(statement), values }
}

/// The host's own SELECT `sql`, bound to `values`.
pub(crate) fn host(sql: impl Into<String>, values: Values) -> TestStatement {
    TestStatement { kind: StatementKind::Host(sql.into()), values }
}

/// No values, for a statement with no parameters.
pub(crate) fn no_values() -> Values {
    Values::Positional(Vec::new())
}

/// `values`, bound in order.
pub(crate) fn at(values: &[&dyn rusqlite::ToSql]) -> Values {
    Values::positional(values).unwrap()
}

/// Each of `values`, bound in order.
pub(crate) fn each_at<T: rusqlite::ToSql>(values: impl IntoIterator<Item = T>) -> Values {
    let values = values.into_iter().map(|value| crate::SqlValue::of(&value));
    Values::Positional(values.collect::<rusqlite::Result<_>>().unwrap())
}

/// `values`, bound by name.
pub(crate) fn named(values: &[(&'static str, &dyn rusqlite::ToSql)]) -> Values {
    Values::named(values).unwrap()
}

/// The first row of `rows`, a live query's result, as `query_row` reads it,
/// or `QueryReturnedNoRows`.
pub(crate) fn first<T>(rows: Vec<T>) -> Result<T, QueryError> {
    let first = rows.into_iter().next();
    Ok(first.ok_or(rusqlite::Error::QueryReturnedNoRows)?)
}

/// `sql` with the footprint `probe` builds of it, as a compiler ships it, when
/// sqlive can analyze it. The test keeps each for as long as it runs.
pub(crate) fn compiled(probe: &crate::SchemaProbe, sql: &str) -> Option<crate::CompiledStatement> {
    let footprint = probe.compiled_footprint(sql).unwrap().ok()?.encode();
    let sql: &'static str = Box::leak(sql.to_owned().into_boxed_str());
    Some(crate::CompiledStatement::new(sql, footprint.leak()))
}

/// The bugs a test's handle hands its sink.
#[derive(Default)]
pub(crate) struct HeardBugs(Mutex<Vec<Bug>>);

impl HeardBugs {
    /// The bugs heard so far, which the sink then forgets.
    pub(crate) fn take(&self) -> Vec<Bug> {
        std::mem::take(&mut *lock_unpoisoned(&self.0))
    }
}

impl BugSink for HeardBugs {
    fn report(&self, bug: &Bug) {
        lock_unpoisoned(&self.0).push(bug.clone());
    }
}

/// An app collation: its name and the order it gives two strings.
pub(crate) type Collation = (&'static str, fn(&str, &str) -> std::cmp::Ordering);

/// An app function: the stand-in a build registers for it, which gives its
/// name, argument count and determinism, and what it computes.
pub(crate) type Function =
    (crate::StandInFunction, fn(&rusqlite::functions::Context<'_>) -> rusqlite::Result<i64>);

/// What a test database opens with beyond its schema.
#[derive(Clone)]
pub(crate) struct TestOptions {
    /// The SQLite settings of every connection.
    pub(crate) settings: crate::SqliteSettings,
    /// The read-only connections beside the writer.
    pub(crate) readers: NonZeroUsize,
    /// The tables whose rows the test keeps in memory.
    pub(crate) host_tables: Option<crate::HostTables>,
    /// Checkpoint the WAL on a thread of its own at this many frames.
    pub(crate) checkpoint_pages: Option<std::num::NonZeroU32>,
    /// Keep the planner's statistics.
    pub(crate) statistics: bool,
    /// The tables whose changes no write records, since no live query reads
    /// them.
    pub(crate) unrecorded: Vec<String>,
    /// The tables, lowercase, whose operations a write keeps whole.
    pub(crate) captured: BTreeSet<String>,
    /// Open the first reader before the writer, and leave the journal as it
    /// is, as a database whose opening must not write does.
    pub(crate) prepare_on_reader: bool,
    /// The app's collations, each registered on every connection as it
    /// opens: its name and the order it gives two strings.
    pub(crate) collations: Vec<Collation>,
    /// The app's functions, each registered on every connection as it opens.
    pub(crate) functions: Vec<Function>,
    /// The schema fingerprint the open checks once the writer has run the
    /// schema (`HostSql::check_compiled_schema`).
    pub(crate) compiled_schema: Option<crate::SchemaFingerprint>,
}

impl TestOptions {
    /// These options, with an open that checks the database's schema against
    /// the fingerprint of a build of `schema` (`fingerprint`).
    pub(crate) fn checking(self, schema: &str) -> Self {
        let compiled_schema = Some(self.fingerprint(schema));
        Self { compiled_schema, ..self }
    }

    /// The fingerprint of a build of `schema`, as a compiler gives an app
    /// the fingerprint of the schema it compiled the app's statements
    /// against: with a stand-in for every function a test database registers,
    /// and the collations these options register.
    pub(crate) fn fingerprint(&self, schema: &str) -> crate::SchemaFingerprint {
        let pause = crate::StandInFunction {
            name: "test_pause".into(),
            arguments: 0,
            deterministic: false,
        };
        let functions: Vec<crate::StandInFunction> = std::iter::once(pause)
            .chain(self.functions.iter().map(|(stand_in, _)| stand_in.clone()))
            .collect();
        let collations: Vec<String> =
            self.collations.iter().map(|(name, _)| (*name).to_owned()).collect();
        let probe = crate::SchemaProbe::open(&[schema.to_owned()], &functions, &collations)
            .expect("the schema runs");
        probe.fingerprint().clone()
    }
}

impl Default for TestOptions {
    fn default() -> Self {
        Self {
            settings: crate::SqliteSettings::default(),
            readers: NonZeroUsize::new(2).expect("two readers"),
            host_tables: None,
            checkpoint_pages: None,
            statistics: false,
            unrecorded: Vec::new(),
            captured: BTreeSet::new(),
            prepare_on_reader: false,
            collations: Vec::new(),
            functions: Vec::new(),
            compiled_schema: None,
        }
    }
}

/// A database of plain tables in a temporary directory, whose writes the
/// handle's live queries observe.
pub(crate) struct TestDatabase {
    /// Shared with the live queries, which find it gone once it closes.
    database: Arc<RwLock<Option<Database<NoPolicy>>>>,
    handle: Handle<HandleFailure>,
    bugs: Arc<HeardBugs>,
    path: PathBuf,
    /// The pause the next run of a live query `subscribe_paused` made waits
    /// in.
    pause: Arc<Mutex<Option<Pause>>>,
    /// While set, the setup of a connection that opens fails.
    refused: Arc<AtomicBool>,
    // Dropped last: the connections close before their directory goes.
    directory: tempfile::TempDir,
}

impl TestDatabase {
    /// A database whose writer created `schema`.
    pub(crate) fn open(schema: &str) -> Self {
        Self::open_with(schema, TestOptions::default())
    }

    /// A database whose writer created `schema`, opened with `options`.
    pub(crate) fn open_with(schema: &str, options: TestOptions) -> Self {
        Self::open_in(tempfile::tempdir().expect("a temporary directory"), schema, options)
    }

    /// The database in `directory`, opened with `options`, whose writer then
    /// ran `schema`.
    fn open_in(directory: tempfile::TempDir, schema: &str, options: TestOptions) -> Self {
        // The directory as SQLite names it, with every symbolic link in its
        // path resolved.
        let path =
            directory.path().canonicalize().expect("the directory exists").join("test.sqlite");
        let bugs = Arc::<HeardBugs>::default();
        let handle = Handle::new(Arc::clone(&bugs) as BugSinkRef, options.unrecorded);
        let pause = Arc::<Mutex<Option<Pause>>>::default();
        let armed = Arc::clone(&pause);
        let refused = Arc::<AtomicBool>::default();
        let refusing = Arc::clone(&refused);
        let (host_tables, collations) = (options.host_tables.clone(), options.collations.clone());
        let functions = options.functions.clone();
        let (database, ()) = Database::open_with(
            &path,
            handle.clone(),
            Options {
                settings: options.settings,
                readers: options.readers,
                prepare_on_reader: options.prepare_on_reader,
                policy: Arc::new(|| NoPolicy),
                setup: Arc::new(move |setup, _| {
                    if refusing.load(Ordering::Relaxed) {
                        return Err(rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                            None,
                        ));
                    }
                    if let Some(tables) = &host_tables {
                        setup.host_tables(tables)?;
                    }
                    for (name, compare) in &collations {
                        setup.collation(name, *compare)?;
                    }
                    for (stand_in, compute) in &functions {
                        let mut flags = rusqlite::functions::FunctionFlags::SQLITE_UTF8;
                        if stand_in.deterministic {
                            flags |= rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC;
                        }
                        setup.named_function(
                            &stand_in.name,
                            stand_in.arguments,
                            flags,
                            *compute,
                        )?;
                    }
                    let armed = Arc::clone(&armed);
                    setup.scalar_function(
                        "test_pause",
                        0,
                        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                        move |_| {
                            if let Some(pause) = lock_unpoisoned(&armed).take() {
                                pause.entered.send(()).expect("the test waits for the pause");
                                pause
                                    .released
                                    .recv_timeout(HANG_GUARD)
                                    .expect("the test ends the pause");
                            }
                            Ok(0)
                        },
                    )?;
                    Ok(())
                }),
                capture: Some(options.captured),
                checkpoint_pages: options.checkpoint_pages,
                statistics: options.statistics,
            },
            |writer| {
                writer.batch(schema)?;
                match &options.compiled_schema {
                    Some(schema) => writer.check_compiled_schema(schema),
                    None => Ok(()),
                }
            },
        )
        .expect("the test database opens");
        Self {
            database: Arc::new(RwLock::new(Some(database))),
            handle,
            bugs,
            path,
            pause,
            refused,
            directory,
        }
    }

    /// Set whether the setup of a connection that opens from now on fails.
    pub(crate) fn refuse_new_connections(&self, refused: bool) {
        self.refused.store(refused, Ordering::Relaxed);
    }

    /// The database's file.
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// The handle the database's connections serve.
    pub(crate) fn handle(&self) -> &Handle<HandleFailure> {
        &self.handle
    }

    /// The bugs the handle heard so far, which it then forgets.
    pub(crate) fn take_bugs(&self) -> Vec<Bug> {
        self.bugs.take()
    }

    /// Run `run` on the database's connections.
    pub(crate) fn with_database<T>(&self, run: impl FnOnce(&Database<NoPolicy>) -> T) -> T {
        let database = read_unpoisoned(&self.database);
        run(database.as_ref().expect("the test database is open"))
    }

    /// Run `run` on the writer.
    pub(crate) fn host<T>(&self, run: impl FnOnce(&mut HostSql<NoPolicy>) -> T) -> T {
        self.with_database(|database| database.host(run))
    }

    /// Run `run` on a reader.
    pub(crate) fn read<T>(&self, run: impl FnOnce(&HostSql<NoPolicy>) -> T) -> T {
        self.with_database(|database| database.reader().unwrap().host(run))
    }

    /// Run `sql` as the app's write, in one transaction that the live queries
    /// then judge. The write records each of its row operations on the
    /// captured tables, one at a time, and the host adds nothing more to the
    /// transaction.
    pub(crate) fn write(&self, sql: &str) -> Result<(), TestError> {
        self.write_app(|writer| writer.app_batch(sql))
    }

    /// Run `app`, the app's statements in the write scope, as [`Self::write`]
    /// runs its SQL.
    pub(crate) fn write_app<T>(
        &self,
        app: impl FnOnce(&HostSql<NoPolicy>) -> rusqlite::Result<T>,
    ) -> Result<T, TestError> {
        self.host(|writer| {
            writer.with_profile(|writer| {
                writer.write_with(
                    |writer, _operations| {
                        let _write = writer.write_scope();
                        app(writer).map_err(TestError::from)
                    },
                    |_writer, _operations, result| Ok(result),
                )
            })
        })
    }

    /// Run `sql` as the app's bulk write, which no pre-update hook watches.
    pub(crate) fn bulk(&self, sql: &str) -> Result<(), TestError> {
        self.host(|writer| {
            writer.bulk_write(|writer| writer.app_batch(sql).map_err(TestError::from))
        })
    }

    /// Run `sql` as the host's own SQL in one transaction on the writer,
    /// which the live queries then judge.
    pub(crate) fn commit(&self, sql: &str) {
        self.host(|writer| {
            writer.with_profile(|writer| writer.transaction(|writer| writer.batch(sql)))
        })
        .unwrap_or_else(|error| panic!("{sql} commits: {error}"));
    }

    /// The single value `sql` reads on the writer.
    pub(crate) fn value<T: rusqlite::types::FromSql>(&self, sql: &str) -> T {
        self.host(|writer| writer.query_row(sql, [], |row| row.get(0)).expect(sql))
    }

    /// Run `read`, the app's one-shot read, on a reader.
    pub(crate) fn read_app<T>(
        &self,
        read: impl FnOnce(TestRead<'_>) -> Result<T, QueryError>,
    ) -> Result<T, QueryError> {
        self.read(|reader| reader.read_snapshot(|reader| read(TestRead(reader))))
    }

    /// A live query of the app's SELECT `sql` bound to `values`, which gives
    /// every row through `map`, and runs again when a commit changes what it
    /// read.
    pub(crate) fn subscribe_rows<T>(
        &self,
        sql: impl Into<String>,
        values: Values,
        map: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T> + Send + Sync + 'static,
    ) -> LiveQuery<Vec<T>, QueryError>
    where
        T: Send + 'static,
    {
        self.subscribe(vec![app(sql, values)], move |_, row| map(row))
    }

    /// A live query of the app's SELECT `sql` bound to `values`, as
    /// `subscribe_rows`, whose next run pauses once its snapshot has begun,
    /// before or after `sql` runs as `at` says: the run tells the receiver
    /// it returns that it paused, and goes on once the sender is told.
    pub(crate) fn subscribe_paused<T>(
        &self,
        sql: impl Into<String>,
        values: Values,
        map: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T> + Send + Sync + 'static,
        at: PauseAt,
    ) -> (
        LiveQuery<Vec<T>, QueryError>,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    )
    where
        T: Clone + PartialEq + Send + 'static,
    {
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *lock_unpoisoned(&self.pause) = Some(Pause { entered, released });
        let pause = host("SELECT test_pause()", no_values());
        let (statements, read) = match at {
            PauseAt::BeforeSql => (vec![pause, app(sql, values)], 1),
            PauseAt::AfterSql => (vec![app(sql, values), pause], 0),
        };
        let query = self
            .subscribe(
                statements,
                move |index, row| {
                    if index == read {
                        map(row).map(Some)
                    } else {
                        Ok(None)
                    }
                },
            )
            .process(|rows| Ok(rows.into_iter().flatten().collect()));
        (query, entry, release)
    }

    /// A live query of `statements`, read on one snapshot, which gives every
    /// row of each through `map` with the statement's place in the list.
    pub(crate) fn subscribe<T>(
        &self,
        statements: Vec<TestStatement>,
        map: impl Fn(usize, &rusqlite::Row<'_>) -> rusqlite::Result<T> + Send + Sync + 'static,
    ) -> LiveQuery<Vec<T>, QueryError>
    where
        T: Send + 'static,
    {
        LiveQuery::new(self.subscribe_reconfigurable((), move |()| statements.clone(), map))
    }

    /// A live query whose request the test can replace: `statements` gives
    /// the statements each request reads.
    pub(crate) fn subscribe_reconfigurable<Q, T>(
        &self,
        request: Q,
        statements: impl Fn(&Q) -> Vec<TestStatement> + Send + Sync + 'static,
        map: impl Fn(usize, &rusqlite::Row<'_>) -> rusqlite::Result<T> + Send + Sync + 'static,
    ) -> ReconfigurableLiveQuery<Q, Vec<T>, QueryError>
    where
        Q: Clone + PartialEq + Send + Sync + 'static,
        T: Send + 'static,
    {
        let database = Arc::clone(&self.database);
        ReconfigurableLiveQuery::new(
            request,
            Arc::new(move |request, completion| {
                let slot = read_unpoisoned(&database);
                let database = slot.as_ref().ok_or(QueryError(crate::Error::Closed))?;
                let reader = database.reader()?;
                let statements = statements(request);
                let live: Vec<_> = statements.iter().map(TestStatement::live).collect();
                let mut rows = Vec::new();
                reader.host(|reader| {
                    reader.live_read(
                        &mut |reads, lookups| completion.finish_judging(reads, lookups),
                        &live,
                        |index, row| {
                            rows.push(map(index, row)?);
                            Ok(())
                        },
                    )
                })?;
                Ok(rows)
            }),
            QueryError,
            &self.handle,
            Arc::clone(&self.bugs) as BugSinkRef,
        )
    }

    /// Close the database, failing on any connection's failure.
    pub(crate) fn close(self) {
        drop(self.close_keeping_file());
    }

    /// Close the database, failing on any connection's failure, and keep
    /// its directory: the file at [`Self::path`] stays until it drops.
    pub(crate) fn close_keeping_file(self) -> tempfile::TempDir {
        let (directory, failures) = self.shut();
        assert!(failures.is_empty(), "closing failed: {failures:?}");
        directory
    }

    /// Close the database, and open its file again with `options`.
    pub(crate) fn reopen(self, options: TestOptions) -> Self {
        Self::open_in(self.close_keeping_file(), "", options)
    }

    /// Close the handle and every connection, keep the directory, and return
    /// it with the errors closing failed with.
    fn shut(self) -> (tempfile::TempDir, Vec<TestError>) {
        // As a host closes: its handle first, so no live query runs while
        // the connections close.
        self.handle.close();
        let database = write_unpoisoned(&self.database).take().expect("the test database is open");
        (self.directory, database.close())
    }
}

/// Where a live query's run pauses (`subscribe_paused`).
#[derive(Clone, Copy)]
pub(crate) enum PauseAt {
    /// Before the query's SQL runs, so that the run knows nothing yet of what
    /// it reads.
    BeforeSql,
    /// After the query's SQL ran, before the run ends.
    AfterSql,
}

/// A run's pause: whom it tells that it paused, and what it waits on.
struct Pause {
    entered: tokio::sync::oneshot::Sender<()>,
    released: std::sync::mpsc::Receiver<()>,
}

/// How long a test waits for a live query's answer before it fails.
pub(crate) const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(5);

/// A live query's next result, failing a test it doesn't answer within five
/// seconds or after it closes.
pub(crate) async fn next_result<T>(query: &mut LiveQuery<T, QueryError>) -> Result<T, QueryError>
where
    T: Clone + PartialEq + Send + 'static,
{
    tokio::time::timeout(HANG_GUARD, query.next_inline())
        .await
        .expect("the live query answers in time")
        .expect("the live query is open")
}

/// Run `query` again, which a commit marked to run again, and return how
/// many times it has run.
pub(crate) fn rerun<T>(query: &mut LiveQuery<T, QueryError>) -> u64
where
    T: Clone + PartialEq + Send + 'static,
{
    assert!(query.is_marked_for_rerun(), "a commit marked the query to run again");
    if let Some(result) = query.run_changed() {
        result.expect("the live query reruns successfully");
    }
    query.runs().runs()
}

/// A live query's next value, failing a test it doesn't answer or answers
/// with an error.
pub(crate) async fn next<T>(query: &mut LiveQuery<T, QueryError>) -> T
where
    T: Clone + PartialEq + Send + 'static,
{
    next_result(query).await.unwrap()
}

impl TestDatabase {
    /// Count the work of each of the database's connections into `counter`
    /// from now on.
    pub(crate) fn track_work(&self, counter: &crate::ConnectionWorkCounter) {
        self.with_database(|database| {
            database.each_connection(|connection| connection.test_track_work(counter.clone()))
        });
    }
}
