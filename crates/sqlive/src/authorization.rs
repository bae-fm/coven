//! The authorizer: the rules the engine enforces on every statement, then
//! the policy its host supplies.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, OnceLock};

use panic_as_error::locks::lock_unpoisoned;
use panic_as_error::Bug;

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

use crate::{ReadCapture, ReadFrame, ReadSet, Scopes};

/// Whose statement SQLite is preparing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    /// The app's statement, or an object of the app's it runs.
    App,
    /// The host's own statement, and the host's own objects it runs.
    Host,
    /// A trigger or view of the app's that a host statement runs.
    AppTriggerOfHost,
}

/// The scopes the statement is prepared in that the policy asks about.
#[derive(Clone, Copy, Debug)]
pub struct StatementScope {
    /// Whether it is prepared in a bulk write.
    pub bulk: bool,
    /// Whether it is prepared in the host's local scope (`HostSql::local_scope`).
    pub local: bool,
}

/// One action SQLite reports, as the authorizer asks the policy about it.
pub struct PolicyAction<'a> {
    /// What the statement does, as SQLite reports it.
    pub action: AuthAction<'a>,
    /// The schema the action touches, `main`, `temp` or an attached one.
    pub database: Option<&'a str>,
    /// The trigger or view whose code the action runs in, if any.
    pub accessor: Option<&'a str>,
    /// Whose statement it is: the host's own or the app's.
    pub owner: Owner,
    /// The scope the statement runs in.
    pub scope: StatementScope,
}

/// A table of the main schema that SQLite reports a statement reads or
/// writes, as it prepares the statement (`HostSql::accesses`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Access {
    /// The table, lowercase.
    pub table: String,
    /// Whether the statement may write it: else it reads it.
    pub write: bool,
    /// The trigger or view whose code does it, the innermost one, if any. A
    /// foreign key's action has no name.
    pub accessor: Option<String>,
}

/// What the engine's error asks of the host's failure and refusal types:
/// errors that cross threads, which the engine finds again inside SQLite's.
pub trait HostError: std::error::Error + Send + Sync + 'static {}

impl<T: std::error::Error + Send + Sync + 'static> HostError for T {}

/// What the host adds to the authorizer's rules.
pub trait Policy: Sized + Send + Sync + 'static {
    /// What the policy refuses a statement with.
    type Refusal: HostError;
    /// What the host's handle fails with: the host's own failures, and
    /// sqlive's, which the host converts into this type through `From`.
    type Failure: HostError + Clone + From<crate::EngineFailure<Self::Failure, Self::Refusal>>;
    /// Judge an action the authorizer's rules allowed; `Err` refuses the
    /// statement with it. A host statement's actions come here too, so the
    /// policy sees every action allowed.
    fn judge(&self, action: &PolicyAction<'_>) -> Result<(), Self::Refusal>;
    /// Judge an app statement's text before it is prepared.
    fn check_sql(&self, tokens: &[crate::sql::Token]) -> Result<(), Self::Refusal>;
    /// A new app call begins: forget what the last statement left.
    fn begin_app_call(&self);
    /// One of the host's calls, or one statement of the host's batch,
    /// begins: forget what the statements before it read.
    fn begin_host_statement(&self);
    /// Whether `name`, an object of the main schema or a SQL function, is the
    /// host's own: the authorizer judges a trigger or view of the host's as
    /// the host's statement, and the open's check of the schema leaves out
    /// each of the host's that the app's build didn't list
    /// (`HostSql::check_compiled_schema`).
    fn host_object(&self, name: &str) -> bool;
    /// What the policy adds to the app statement cache's key.
    fn statement_key(&self) -> u64;
    /// A part of the host's work the policy judges differently, which the
    /// host runs through `HostSql::within`.
    type Scope;
    /// Work in `scope` begins.
    fn enter(&self, scope: &Self::Scope);
    /// Work in `scope` ended, on any path out of it, a panic's included.
    fn leave(&self, scope: &Self::Scope);
    /// Read again what the policy keeps of the connection's schema: all of
    /// it, or what changed since it last read. The connection calls it with
    /// `Refresh::Opening` as it opens and with `Refresh::Changed` before each
    /// app statement, and the host through `refresh_policy`.
    fn refresh(
        &self,
        sql: &crate::connection::HostSql<Self>,
        extent: Refresh<'_>,
    ) -> rusqlite::Result<()>;
}

/// The error a connection judged by `P` returns.
pub type PolicyError<P> = crate::Error<<P as Policy>::Failure, <P as Policy>::Refusal>;

/// How much of the schema the policy reads again, and who has its tables.
#[derive(Clone, Copy, Debug)]
pub enum Refresh<'a> {
    /// All of it, as the connection opens.
    Opening,
    /// All of it, with the main schema's tables as the host listed them.
    Listed(&'a crate::MainTables),
    /// What the statements since it last read changed.
    Changed,
}

/// The state a kept app statement is judged in: the same SQL can be allowed
/// in one and refused in another.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AppContext {
    writing: bool,
    reading: bool,
    /// Whether the statement runs in the host's local scope, where the policy
    /// judges it by rules of its own.
    pub(crate) local: bool,
    /// The policy's part of the cache key, so statements the policy judges
    /// differently get judgments of their own.
    pub(crate) policy: u64,
}

/// Whether sqlive keeps an app statement prepared.
pub(crate) enum AppKeeping {
    /// Kept, judged in this context.
    Kept(AppContext),
    /// Prepared afresh for each run, in the places `app_keeping` names.
    Fresh,
}

/// What the authorizer learned of a statement as SQLite prepared it, which
/// holds for each later run of it.
#[derive(Clone, Default)]
pub(crate) struct Judgment {
    /// What the statement reads.
    pub(crate) reads: ReadFrame,
    /// Whether a read refuses it ([`read_refusal`]).
    refused_in_read: bool,
    /// Whether a write refuses it ([`write_refusal`]).
    refused_in_write: bool,
    /// The tables of `main` it may write, triggers and foreign-key actions
    /// included, lowercase.
    pub(crate) writes: BTreeSet<String>,
}

impl Judgment {
    /// Whether the authorizer's own rules allow the statement in `context`,
    /// as they would if SQLite prepared it there.
    pub(crate) fn allows(&self, context: AppContext) -> bool {
        !(context.reading && self.refused_in_read || context.writing && self.refused_in_write)
    }

    /// Add `action`, which SQLite reports as it prepares the statement,
    /// through the view or CTE `accessor` when it names one.
    fn add(&mut self, action: AuthAction<'_>, accessor: Option<&str>, database: Option<&str>) {
        if let Some(table) = written_table(action, database) {
            self.writes.insert(table);
        }
        if let AuthAction::Read { table_name, column_name } = action {
            self.reads.read(table_name, column_name, accessor);
        }
        self.refused_in_read |= read_refusal(action).is_some();
        self.refused_in_write |= write_refusal(action).is_some();
    }
}

/// The table of `main` that `action` may write, lowercase.
fn written_table(action: AuthAction<'_>, database: Option<&str>) -> Option<String> {
    match action {
        AuthAction::Insert { table_name }
        | AuthAction::Update { table_name, .. }
        | AuthAction::Delete { table_name }
            if database == Some("main") =>
        {
            Some(table_name.to_ascii_lowercase())
        }
        _ => None,
    }
}

/// FTS5 reads the database's data version as it prepares a statement over its
/// table, in a read or in a write that changes its index, as a local trigger
/// keeping a search index does. Reading it changes nothing; app SQL can't
/// name it, since a PRAGMA statement and the pragma_ table functions stay
/// refused.
fn reads_data_version(action: AuthAction<'_>) -> bool {
    matches!(action, AuthAction::Pragma { pragma_name: "data_version", pragma_value: None })
}

/// What the authorizer's rules refuse `action` as in a read, which may only
/// read.
fn read_refusal(action: AuthAction<'_>) -> Option<&'static str> {
    use AuthAction::*;
    let reads = matches!(action, Read { .. } | Select | Function { .. } | Recursive);
    (!reads && !reads_data_version(action)).then_some("writing through a read context")
}

/// What the authorizer's rules refuse `action` as in a write.
fn write_refusal(action: AuthAction<'_>) -> Option<&'static str> {
    use AuthAction::*;
    match action {
        CreateTable { .. }
        | CreateTempTable { .. }
        | DropTable { .. }
        | DropTempTable { .. }
        | CreateVtable { .. }
        | DropVtable { .. }
        | AlterTable { .. }
        | CreateIndex { .. }
        | CreateTempIndex { .. }
        | DropIndex { .. }
        | DropTempIndex { .. }
        | CreateTrigger { .. }
        | CreateTempTrigger { .. }
        | DropTrigger { .. }
        | DropTempTrigger { .. }
        | CreateView { .. }
        | CreateTempView { .. }
        | DropView { .. }
        | DropTempView { .. } => Some("schema changes in a write"),
        // Statistics aren't data: the host gathers them itself.
        Analyze { .. } => Some("ANALYZE in a write"),
        _ => None,
    }
}

/// Whether `action` creates, drops or alters an object of the main schema
/// other than SQLite's own `sqlite_` objects, as the `sqlite_stat1` table a
/// statistics run makes, and the table the run creates and drops in one
/// transaction.
fn changes_main_schema(action: AuthAction<'_>, database: Option<&str>) -> bool {
    use AuthAction::*;
    let (object, database) = match action {
        AlterTable { database_name, table_name } => (table_name, Some(database_name)),
        CreateTable { table_name }
        | DropTable { table_name }
        | CreateVtable { table_name, .. }
        | DropVtable { table_name, .. } => (table_name, database),
        CreateIndex { index_name, .. } | DropIndex { index_name, .. } => (index_name, database),
        CreateTrigger { trigger_name, .. } | DropTrigger { trigger_name, .. } => {
            (trigger_name, database)
        }
        CreateView { view_name } | DropView { view_name } => (view_name, database),
        _ => return false,
    };
    let object = object.to_ascii_lowercase();
    let statistics =
        object.starts_with("sqlite_") || object == crate::sqlite_settings::STATISTICS_GATHERED;
    database == Some("main") && !statistics
}

/// One call of a SQL function registered through a connection's setup.
pub struct FunctionCall<'a, P: Policy> {
    context: &'a rusqlite::functions::Context<'a>,
    owner: Owner,
    state: &'a Mutex<AuthorizationState<P>>,
}

impl<'a, P: Policy> FunctionCall<'a, P> {
    /// The function's arguments.
    pub fn context(&self) -> &'a rusqlite::functions::Context<'a> {
        self.context
    }

    /// Whose statement runs the function: the host's own, or the app's.
    pub fn owner(&self) -> Owner {
        self.owner
    }

    /// Refuse the statement running the function with `refusal`, in place
    /// of the message the function's own failure carries.
    pub fn deny(&self, refusal: P::Refusal) {
        lock_unpoisoned(self.state).denied = Some(crate::Error::Refused(refusal));
    }
}

/// Every change to the state but the authorizer's own is whole before it
/// can panic, and the authorizer catches its own panic (`callback`), so the
/// lock is taken as it is.
pub(crate) struct SqlAuthorization<P: Policy> {
    state: Arc<Mutex<AuthorizationState<P>>>,
    /// The handle the connection serves, once it serves one, which a panic
    /// in the authorizer fails.
    handle: Arc<OnceLock<crate::Handle<P::Failure>>>,
    /// What the host adds to the rules. The authorizer asks it after its own
    /// rules allow an action.
    policy: Arc<P>,
}

struct AuthorizationState<P: Policy> {
    /// Whether the database's open found its schema to be the one the app's
    /// build compiled against, which every connection of the database shares:
    /// from then on the authorizer refuses a change to the main schema.
    schema_checked: crate::connection::SchemaChecked,
    /// Whether the statement drops or makes an index or a trigger that a
    /// write fills without (`fill_then_index.rs`), which `schema_checked`
    /// doesn't refuse.
    remaking: bool,
    /// What the statements prepared read and write, while
    /// [`SqlAuthorization::observe_accesses`] records it.
    accesses: Option<Vec<Access>>,
    internal: bool,
    writing: bool,
    stepping: bool,
    observed: Option<StatementReads>,
    /// The tables of `main` a bulk write's statements, and the triggers and
    /// foreign-key actions SQLite compiles into them, may change, lowercase;
    /// `None` outside a bulk write.
    bulk: Option<BTreeSet<String>>,
    /// The tables of `main` the statements of the write transaction in
    /// progress may write, from its beginning: each statement SQLite
    /// prepared in it, and each kept one it ran again, with the triggers
    /// and foreign-key actions compiled into them. Lowercase.
    written: BTreeSet<String>,
    /// Whether app SQL runs in the host's local scope, which the policy
    /// judges as it chooses.
    local: bool,
    /// Whether app SQL runs in a read, which may only read.
    reading: bool,
    /// What a live query's statements read, while one of its runs reads.
    reads: Option<ReadCapture>,
    /// While [`SqlAuthorization::judging`] runs: what the actions SQLite
    /// reported make of the statement, `None` before the first one.
    judgment: Option<Option<Judgment>>,
    altering: bool,
    denied: Option<PolicyError<P>>,
    /// The authorizer panicked with this: the state may be half-changed, so
    /// it refuses every later statement with it (E15).
    broken: Option<Bug>,
    /// Panic in the next judgment, as a bug in the authorizer would.
    #[cfg(any(test, feature = "test-utils"))]
    panic_next: bool,
    /// Panic in the next call of one of the host's SQL functions, as a bug in
    /// it would.
    #[cfg(any(test, feature = "test-utils"))]
    panic_next_function: bool,
}

impl<P: Policy> SqlAuthorization<P> {
    /// An authorizer that asks `policy` about each action its own rules
    /// allow, and refuses a change to the main schema once `schema_checked`
    /// holds.
    pub(crate) fn new(policy: Arc<P>, schema_checked: crate::connection::SchemaChecked) -> Self {
        Self {
            state: Arc::new(Mutex::new(AuthorizationState {
                schema_checked,
                remaking: false,
                accesses: None,
                internal: false,
                writing: false,
                stepping: false,
                observed: None,
                bulk: None,
                written: BTreeSet::new(),
                local: false,
                reading: false,
                reads: None,
                judgment: None,
                altering: false,
                denied: None,
                broken: None,
                #[cfg(any(test, feature = "test-utils"))]
                panic_next: false,
                #[cfg(any(test, feature = "test-utils"))]
                panic_next_function: false,
            })),
            handle: Arc::new(OnceLock::new()),
            policy,
        }
    }

    /// Panic in the next judgment, as a bug in the authorizer would.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn panic_next(&self) {
        lock_unpoisoned(&self.state).panic_next = true;
    }

    /// Panic in the next call of one of the host's SQL functions.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn panic_next_function(&self) {
        lock_unpoisoned(&self.state).panic_next_function = true;
    }

    /// What wraps the host's SQL functions as the connection registers them.
    pub(crate) fn functions(&self) -> HostFunctions<P> {
        HostFunctions { state: Arc::clone(&self.state) }
    }

    /// The connection now serves `handle`, which a panic in its authorizer
    /// fails.
    pub(crate) fn serve(&self, handle: crate::Handle<P::Failure>) {
        if self.handle.set(handle).is_err() {
            unreachable!("a connection serves one handle");
        }
    }

    pub(crate) fn callback(&self) -> impl FnMut(AuthContext<'_>) -> Authorization + Send + 'static {
        let state = Arc::clone(&self.state);
        let handle = Arc::clone(&self.handle);
        let policy = Arc::clone(&self.policy);
        move |context| {
            let mut state = lock_unpoisoned(&state);
            if let Some(bug) = &state.broken {
                state.denied = Some(crate::Error::HandleFailed(bug.clone()));
                return Authorization::Deny;
            }
            // SQLite's authorizer can't fail, and rusqlite turns its panic
            // into an error that names no bug, so the authorizer keeps it:
            // what it was changing may be half-changed, so the handle fails
            // and this connection refuses every later statement, repeating
            // the bug its first refusal returned (E15).
            match panic_as_error::caught_sync("authorize a statement", || {
                state.judge(context, &*policy)
            }) {
                Ok(authorization) => authorization,
                Err(bug) => {
                    if let Some(handle) = handle.get() {
                        handle.fail_with_bug(bug.clone());
                    }
                    state.denied = Some(crate::Error::Bug(bug.clone()));
                    state.broken = Some(bug);
                    Authorization::Deny
                }
            }
        }
    }

    pub(crate) fn internal(&self) -> InternalSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        let previous = state.internal;
        state.internal = true;
        drop(state);
        self.policy.begin_host_statement();
        InternalSql { state: &self.state, previous }
    }

    /// The host drops or makes an index or a trigger that a write fills
    /// without, until the returned scope drops.
    pub(crate) fn remaking(&self) -> Remaking<'_, P> {
        lock_unpoisoned(&self.state).remaking = true;
        Remaking(&self.state)
    }

    /// Record what the statements prepared read and write, until the returned
    /// scope drops.
    pub(crate) fn observe_accesses(&self) -> ObservedAccesses<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(state.accesses.is_none(), "access observation cannot nest");
        state.accesses = Some(Vec::new());
        ObservedAccesses(&self.state)
    }

    pub(crate) fn observe_reads(&self) -> ObservedReads<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(state.observed.is_none(), "read observation cannot nest");
        state.observed = Some(StatementReads::default());
        ObservedReads(&self.state)
    }

    pub(crate) fn write(&self) -> WriteSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(!state.writing, "write SQL scope cannot nest");
        state.writing = true;
        WriteSql(&self.state)
    }

    /// A bulk write's SQL: a write's, judged by the policy in the bulk scope,
    /// recording instead each table of `main` its statements change.
    pub(crate) fn bulk(&self) -> BulkSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(!state.writing, "write SQL scope cannot nest");
        state.writing = true;
        state.bulk = Some(BTreeSet::new());
        BulkSql(&self.state)
    }

    /// App SQL the host runs in a scope of its own, inside a transaction
    /// it holds: a write's, judged by the policy in the local scope. In a
    /// bulk write, the tables it changes count among the bulk write's.
    pub(crate) fn local(&self) -> LocalSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(!state.local, "local SQL scope cannot nest");
        state.local = true;
        let writing = std::mem::replace(&mut state.writing, true);
        LocalSql { state: &self.state, writing }
    }

    pub(crate) fn step(&self) -> StepSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(!state.stepping, "SQL step scope cannot nest");
        state.stepping = true;
        StepSql(&self.state)
    }

    pub(crate) fn begin_app_call(&self) {
        let mut state = lock_unpoisoned(&self.state);
        state.denied = None;
        state.altering = false;
        drop(state);
        self.policy.begin_app_call();
    }

    /// A one-shot read's SQL: it may only read, and records nothing of
    /// what it reads, since nothing runs it again.
    pub(crate) fn reading(&self) -> ReadingSql<'_, P> {
        let mut state = lock_unpoisoned(&self.state);
        assert!(!state.reading, "read scopes cannot nest");
        state.reading = true;
        ReadingSql(&self.state)
    }

    /// A live query's run's SQL: it may only read, and records what it reads,
    /// so a commit that changes it runs the query again (SPEC.md section 3).
    pub(crate) fn live_reading(&self) -> ReadingSql<'_, P> {
        let reading = self.reading();
        lock_unpoisoned(&self.state).reads = Some(ReadCapture::new());
        reading
    }

    pub(crate) fn reads(&self) -> ReadSet {
        let mut state = lock_unpoisoned(&self.state);
        state.reads.as_mut().expect("active read scope").reads()
    }

    /// Whether sqlive keeps the app statement it prepares next, and what
    /// decides how the authorizer judges it. It prepares one afresh for each
    /// run only where preparing has effects beyond judging: inside the host's
    /// own SQL, as the host observes the reads of a statement it prepares,
    /// in a bulk write, and as an ALTER TABLE statement changes the schema. A
    /// bulk write's statement is also compiled for a connection with no pre-update hook, so SQLite may
    /// empty a table in one step there; kept, it would empty one so under a
    /// write's hook too, unseen. Its preparing also records the tables it
    /// changes, as does the local scope's inside a bulk write. The policy
    /// judges a statement of the local scope by rules of its own, so the
    /// local scope's kept statements are its own: a statement a write kept is
    /// prepared, and judged, again as the local scope first runs it.
    pub(crate) fn app_keeping(&self) -> AppKeeping {
        let state = lock_unpoisoned(&self.state);
        if state.internal || state.observed.is_some() || state.bulk.is_some() || state.altering {
            return AppKeeping::Fresh;
        }
        AppKeeping::Kept(AppContext {
            writing: state.writing,
            reading: state.reading,
            local: state.local,
            policy: self.policy.statement_key(),
        })
    }

    /// Run `prepare` and give what the authorizer learned of the statement
    /// SQLite prepared in it, or `None` when SQLite reported no action, as
    /// when the statement came from the cache.
    pub(crate) fn judging<T>(&self, prepare: impl FnOnce() -> T) -> (T, Option<Judgment>) {
        lock_unpoisoned(&self.state).judgment = Some(None);
        let prepared = prepare();
        let judgment = lock_unpoisoned(&self.state).judgment.take();
        (prepared, judgment.expect("preparing a statement judges no other"))
    }

    /// Start counting the tables the statements of a write transaction may
    /// write.
    pub(crate) fn begin_writes(&self) {
        lock_unpoisoned(&self.state).written.clear();
    }

    /// The tables of `main` the statements of the write transaction in
    /// progress may write so far, lowercase.
    pub(crate) fn written(&self) -> BTreeSet<String> {
        lock_unpoisoned(&self.state).written.clone()
    }

    /// Take the tables written so far, leaving none.
    pub(crate) fn take_written(&self) -> BTreeSet<String> {
        std::mem::take(&mut lock_unpoisoned(&self.state).written)
    }

    /// Record the tables an already prepared statement may write, as
    /// preparing it recorded them.
    pub(crate) fn replay_writes(&self, tables: &BTreeSet<String>) {
        lock_unpoisoned(&self.state).written.extend(tables.iter().cloned());
    }

    /// Record the reads an already prepared statement made when it was
    /// prepared.
    pub(crate) fn replay_reads(&self, recorded: &ReadFrame) {
        if let Some(reads) = &mut lock_unpoisoned(&self.state).reads {
            reads.replay(recorded);
        }
    }

    pub(crate) fn begin_read_statement(&self) {
        if let Some(reads) = &mut lock_unpoisoned(&self.state).reads {
            reads.begin();
        }
    }

    /// Whether the statements prepared now record what they read for a
    /// live query.
    pub(crate) fn capturing_reads(&self) -> bool {
        lock_unpoisoned(&self.state).reads.is_some()
    }

    /// Run the host's own SQL for the statement being read, as its metadata,
    /// without recording its reads for the statement.
    pub(crate) fn unrecorded<T>(&self, run: impl FnOnce() -> T) -> T {
        let reads = lock_unpoisoned(&self.state).reads.take();
        let result = {
            let _internal = self.internal();
            run()
        };
        lock_unpoisoned(&self.state).reads = reads;
        result
    }

    /// End the statement begun last: each table it read in the scope
    /// `scopes` gives it, or whole when `scopes` gives none.
    pub(crate) fn record_statement(&self, scopes: &Scopes) {
        let mut state = lock_unpoisoned(&self.state);
        let Some(reads) = &mut state.reads else {
            return;
        };
        reads.end(scopes);
    }

    /// The text SQLite reads of the app's `sql`, once its tokens pass the
    /// rules and the policy.
    pub(crate) fn check_sql<'s>(&self, sql: &'s str) -> rusqlite::Result<&'s str> {
        let sql = crate::sql::up_to_nul(sql);
        // FTS prepares PRAGMA data_version itself. Permit that internal read,
        // while keeping direct app PRAGMAs outside the SQL capability.
        let tokens = crate::sql::tokens(sql)?;
        if tokens.first().is_some_and(|token| token.word("pragma")) {
            let error: PolicyError<P> = crate::Error::StatementForbidden { operation: "PRAGMA" };
            return Err(rusqlite::Error::UserFunctionError(Box::new(error)));
        }
        self.policy.check_sql(&tokens).map_err(|refusal| {
            rusqlite::Error::UserFunctionError(Box::new(
                crate::Error::<P::Failure, P::Refusal>::Refused(refusal),
            ))
        })?;
        Ok(sql)
    }

    pub(crate) fn app_result<T>(&self, result: rusqlite::Result<T>) -> rusqlite::Result<T> {
        let denied = lock_unpoisoned(&self.state).denied.take();
        match denied {
            Some(error) => Err(rusqlite::Error::UserFunctionError(Box::new(error))),
            None => result,
        }
    }
}

/// Wraps the host's SQL functions, sharing the authorizer's state: the
/// function learns whose statement runs it, and its refusal or panic fails
/// that statement.
pub(crate) struct HostFunctions<P: Policy> {
    state: Arc<Mutex<AuthorizationState<P>>>,
}

impl<P: Policy> HostFunctions<P> {
    /// `function`, one of the host's SQL functions named `name`, as the
    /// connection registers it. rusqlite turns a function's panic into an
    /// error that names no bug, so the function keeps it: the statement
    /// fails with the bug's text, and the app's call with `crate::Error::Bug`
    /// (E15). A function changes nothing, so the connection goes on.
    pub(crate) fn function<T: rusqlite::types::ToSql>(
        &self,
        name: &'static str,
        function: impl Fn(&FunctionCall<'_, P>) -> rusqlite::Result<T> + Send + 'static,
    ) -> impl Fn(&mut rusqlite::functions::Context<'_>) -> rusqlite::Result<T> + Send + 'static
    {
        let state = Arc::clone(&self.state);
        move |context| {
            let called = panic_as_error::caught_sync(name, || {
                #[cfg(any(test, feature = "test-utils"))]
                assert!(
                    !std::mem::take(&mut lock_unpoisoned(&state).panic_next_function),
                    "{name} lost its argument"
                );
                let owner = if lock_unpoisoned(&state).internal { Owner::Host } else { Owner::App };
                function(&FunctionCall { context: &*context, owner, state: &state })
            });
            called.unwrap_or_else(|bug| {
                lock_unpoisoned(&state).denied = Some(crate::Error::Bug(bug.clone()));
                let error: PolicyError<P> = crate::Error::Bug(bug);
                Err(rusqlite::Error::UserFunctionError(Box::new(error)))
            })
        }
    }
}

pub(crate) struct InternalSql<'a, P: Policy> {
    state: &'a Mutex<AuthorizationState<P>>,
    previous: bool,
}

/// What the statements prepared while observing read: each column, in the
/// order first read, and each function they call, ASCII lowercase.
#[derive(Clone, Default)]
pub struct StatementReads {
    /// Each column read, by its name alone, in the order first read.
    pub columns: Vec<String>,
    /// Each function called, ASCII lowercase.
    pub functions: BTreeSet<String>,
}

pub(crate) struct ObservedReads<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> ObservedReads<'_, P> {
    pub(crate) fn reads(&self) -> StatementReads {
        lock_unpoisoned(self.0).observed.as_ref().expect("observing reads").clone()
    }
}

impl<P: Policy> Drop for ObservedReads<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.0).observed = None;
    }
}

/// The scope the app's write SQL runs in, from its making until it drops.
pub struct WriteSql<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> Drop for WriteSql<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.0).writing = false;
    }
}

/// The scope in which a fill drops or makes one index or trigger; it ends as
/// it drops.
pub(crate) struct Remaking<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> Drop for Remaking<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.0).remaking = false;
    }
}

/// The scope that records what statements read and write; it ends as it drops.
pub(crate) struct ObservedAccesses<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> ObservedAccesses<'_, P> {
    pub(crate) fn accesses(&self) -> Vec<Access> {
        lock_unpoisoned(self.0).accesses.clone().expect("observing accesses")
    }
}

impl<P: Policy> Drop for ObservedAccesses<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.0).accesses = None;
    }
}

/// A bulk write's SQL scope; it ends with the write's SQL.
pub(crate) struct BulkSql<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> BulkSql<'_, P> {
    /// The tables of `main` the write's statements changed so far, as live
    /// queries name them.
    pub(crate) fn changed(&self) -> BTreeSet<String> {
        lock_unpoisoned(self.0).bulk.clone().expect("a bulk write records the tables it changes")
    }
}

impl<P: Policy> Drop for BulkSql<'_, P> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(self.0);
        state.writing = false;
        state.bulk = None;
    }
}

/// The host's local SQL scope; it ends as it drops.
pub struct LocalSql<'a, P: Policy> {
    state: &'a Mutex<AuthorizationState<P>>,
    /// Whether app SQL was writing as the scope began.
    writing: bool,
}

impl<P: Policy> Drop for LocalSql<'_, P> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(self.state);
        state.local = false;
        state.writing = self.writing;
    }
}

pub(crate) struct StepSql<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> Drop for StepSql<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.0).stepping = false;
    }
}

pub(crate) struct ReadingSql<'a, P: Policy>(&'a Mutex<AuthorizationState<P>>);

impl<P: Policy> Drop for ReadingSql<'_, P> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(self.0);
        state.reading = false;
        state.reads = None;
    }
}

impl<P: Policy> Drop for InternalSql<'_, P> {
    fn drop(&mut self) {
        lock_unpoisoned(self.state).internal = self.previous;
    }
}

impl<P: Policy> AuthorizationState<P> {
    /// Whose statement `accessor`, the innermost trigger or view being
    /// prepared, if any, belongs to.
    fn owner(&self, accessor: Option<&str>, policy: &P) -> Owner {
        match accessor {
            _ if !self.internal => Owner::App,
            Some(name) if !policy.host_object(name) => Owner::AppTriggerOfHost,
            _ => Owner::Host,
        }
    }

    /// Judge the statement being prepared, `context`, recording what it
    /// reads and changes.
    fn judge(&mut self, context: AuthContext<'_>, policy: &P) -> Authorization {
        #[cfg(any(test, feature = "test-utils"))]
        assert!(!std::mem::take(&mut self.panic_next), "the authorizer's state is past repair");
        if let Some(judgment) = &mut self.judgment {
            judgment.get_or_insert_default().add(
                context.action,
                context.accessor,
                context.database_name,
            );
        }
        if let Some(accesses) = &mut self.accesses {
            let read = match context.action {
                AuthAction::Read { table_name, .. } if context.database_name == Some("main") => {
                    Some(table_name.to_ascii_lowercase())
                }
                _ => None,
            };
            let write = written_table(context.action, context.database_name);
            let found = read
                .map(|table| (table, false))
                .into_iter()
                .chain(write.map(|table| (table, true)));
            accesses.extend(found.map(|(table, write)| Access {
                table,
                write,
                accessor: context.accessor.map(str::to_owned),
            }));
        }
        if let Some(table) = written_table(context.action, context.database_name) {
            if let Some(tables) = &mut self.bulk {
                tables.insert(table.clone());
            }
            self.written.insert(table);
        }
        if let AuthAction::Read { table_name, column_name } = context.action {
            if let Some(reads) = &mut self.reads {
                reads.read(table_name, column_name, context.accessor);
            }
            if let Some(observed) = &mut self.observed {
                if !column_name.is_empty() && !observed.columns.iter().any(|c| c == column_name) {
                    observed.columns.push(column_name.into());
                }
            }
        }
        if let AuthAction::Function { function_name } = context.action {
            if let Some(observed) = &mut self.observed {
                observed.functions.insert(function_name.to_ascii_lowercase());
            }
        }
        let owner = self.owner(context.accessor, policy);
        // The schema a check passed on stays while the database is open, so
        // each compiled footprint holds; the host's own statements are refused
        // too, but for the indexes and triggers that a fill drops and makes
        // again (SPEC.md section 1).
        let fills = self.remaking
            && matches!(
                context.action,
                AuthAction::CreateIndex { .. }
                    | AuthAction::DropIndex { .. }
                    | AuthAction::CreateTrigger { .. }
                    | AuthAction::DropTrigger { .. }
            );
        let fixed = self.schema_checked.passed()
            && !fills
            && changes_main_schema(context.action, context.database_name);
        let judged = match owner {
            _ if fixed => Err(crate::Error::StatementForbidden {
                operation: "changing the main schema once the open checked it",
            }),
            Owner::Host => Ok(()),
            Owner::App | Owner::AppTriggerOfHost => self.refusal(context),
        }
        .and_then(|()| {
            policy
                .judge(&PolicyAction {
                    action: context.action,
                    database: context.database_name,
                    accessor: context.accessor,
                    owner,
                    scope: StatementScope { bulk: self.bulk.is_some(), local: self.local },
                })
                .map_err(crate::Error::Refused)
        });
        match judged {
            Ok(()) => Authorization::Allow,
            Err(error) => {
                self.denied = Some(error);
                Authorization::Deny
            }
        }
    }

    /// The error that refuses `context` by the authorizer's own rules, if
    /// any.
    fn refusal(&mut self, context: AuthContext<'_>) -> Result<(), PolicyError<P>> {
        use AuthAction::*;
        if reads_data_version(context.action) {
            return Ok(());
        }
        let in_read = read_refusal(context.action).filter(|_| self.reading);
        let in_write = write_refusal(context.action).filter(|_| self.writing);
        if let Some(operation) = in_read.or(in_write) {
            return Err(crate::Error::StatementForbidden { operation });
        }
        if matches!(context.action, AlterTable { .. }) {
            self.altering = true;
        }
        // SQLite compiles this read-only check as part of ALTER ADD COLUMN.
        // The permission lasts for this statement, never the following one.
        let internal_check = self.altering;
        let forbidden = match context.action {
            // The session extension initializes its table metadata lazily from
            // its pre-update hook. App SQL was already authorized at prepare;
            // no app row-mapping callback runs with this permission enabled.
            Pragma { pragma_name: "table_xinfo", pragma_value: Some(_) }
                if self.stepping && context.database_name == Some("main") =>
            {
                None
            }
            Pragma { pragma_name: "quick_check", .. } if internal_check => None,
            Read { table_name: "pragma_quick_check", .. } if internal_check => None,
            Transaction { .. } | Savepoint { .. } => Some("transaction control"),
            Attach { .. } | Detach { .. } => Some("attaching or detaching databases"),
            Pragma { .. } => Some("PRAGMA"),
            Function { function_name } if function_name.eq_ignore_ascii_case("load_extension") => {
                Some("loading an extension")
            }
            Read { table_name, .. } if table_name.to_ascii_lowercase().starts_with("pragma_") => {
                Some("PRAGMA")
            }
            _ => None,
        };
        match forbidden {
            Some(operation) => Err(crate::Error::StatementForbidden { operation }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "authorization_tests.rs"]
pub(crate) mod tests;
