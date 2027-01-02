//! What app SQL may not do to coven's own tables, triggers and functions,
//! judged after the authorizer's own rules allow it.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use coven_foundation::locks::lock_unpoisoned;

use sqlive::rusqlite::hooks::AuthAction;

use crate::sqlite::{Guarding, SharedTables, StoreSql};
use crate::store_failure::StoreFailure;
use crate::{DbError, SyncedTable};
use sqlive::rusqlite::functions::FunctionFlags;
use sqlive::{Owner, Policy, PolicyAction, Refresh, Setup};

/// Coven's rules for the statements a connection prepares. A judgment
/// changes several fields of the state together, so `judge` holds the
/// state's lock for the whole judgment.
#[derive(Clone)]
pub struct CovenPolicy {
    state: Arc<Mutex<PolicyState>>,
    /// The listing of the main schema's tables that a policy made by
    /// `sharing` shares with its database's other connections.
    listed: Arc<SharedTables>,
}

/// What the policy tracks across the statements a connection prepares.
pub struct PolicyState {
    applying: bool,
    mutations: Option<BTreeSet<String>>,
    synced: BTreeSet<String>,
    shared: BTreeSet<String>,
    hidden_rowids: BTreeSet<(String, String)>,
    changed_tables: ChangedTables,
    /// Coven's tables that the statement being prepared, the app's or
    /// coven's own, reads through one of coven's views. Coven's own statement
    /// compiles the app's triggers it fires, and its list of the schema's
    /// tables compiles each of the app's views, all in that one statement.
    through_views: BTreeSet<String>,
    /// The tables, lowercase, the app statement being prepared drops: their
    /// rowid guards go with them (`rowid_policy.rs`).
    dropping: BTreeSet<String>,
    /// The app's host tables, lowercase, whose names no table or view of
    /// app SQL may take: SQLite would read that object in the host table's
    /// place.
    host_tables: BTreeSet<String>,
}

/// The tables whose hidden rowids may have changed since coven last read
/// them: the ones statements created or dropped, by schema and name in
/// lowercase, or every table after one that altered a table, since a
/// renamed table's new name never reaches the authorizer.
#[derive(Debug)]
pub enum ChangedTables {
    /// No table.
    None,
    /// These tables, by schema and name in lowercase.
    Named(BTreeSet<(String, String)>),
    /// Every table.
    All,
}

impl ChangedTables {
    /// Add the tables `change` names to these.
    pub fn include(&mut self, change: Option<TableChange>) {
        match change {
            None => {}
            Some(TableChange::All) => *self = Self::All,
            Some(TableChange::Named(table)) => match self {
                Self::None => *self = Self::Named(BTreeSet::from([table])),
                Self::Named(tables) => {
                    tables.insert(table);
                }
                Self::All => {}
            },
        }
    }
}

/// The app tables a statement creates or drops.
pub enum TableChange {
    /// This table, by schema and name in lowercase.
    Named((String, String)),
    /// Every table, after a statement that alters one.
    All,
}

/// How a statement being prepared changes which app tables exist. App SQL
/// cannot name coven's internal staging tables, and SQLite's own tables,
/// such as the statistics ANALYZE makes, hold no app rows: creating them
/// changes no app rowid that needs protection.
pub fn changed_table(action: &PolicyAction<'_>) -> Option<TableChange> {
    let named = |schema: &str, table: &str| {
        TableChange::Named((schema.to_ascii_lowercase(), table.to_ascii_lowercase()))
    };
    let (table_name, change) = match action.action {
        AuthAction::CreateTable { table_name } | AuthAction::DropTable { table_name } => {
            (table_name, named(action.database.unwrap_or("main"), table_name))
        }
        AuthAction::CreateTempTable { table_name } | AuthAction::DropTempTable { table_name } => {
            (table_name, named("temp", table_name))
        }
        // A renamed table's new name never reaches the authorizer.
        AuthAction::AlterTable { table_name, .. } => (table_name, TableChange::All),
        // A virtual table has no rowid of its own, and its module creates
        // and drops its shadow tables with statements of their own, which
        // the authorizer reports as it does any other table's.
        _ => return None,
    };
    (!crate::internal_schema::reserved_name(table_name) && !table_name.starts_with("sqlite_"))
        .then_some(change)
}

impl CovenPolicy {
    /// The policy of a lone connection: it shares its listing of the tables
    /// with no other connection.
    pub fn new(tables: &[SyncedTable]) -> Self {
        Self::sharing(tables, &Arc::new(SharedTables::new()))
    }

    /// The policy of one connection of a store's handle, the writer's or a
    /// read-only one, whose database's other connections made their
    /// policies from `listed`.
    pub fn sharing(tables: &[SyncedTable], listed: &Arc<SharedTables>) -> Self {
        Self {
            listed: Arc::clone(listed),
            state: Arc::new(Mutex::new(PolicyState {
                applying: false,
                mutations: None,
                synced: tables.iter().map(|t| t.name.to_ascii_lowercase()).collect(),
                shared: tables
                    .iter()
                    .flat_map(|t| t.shared_triggers.iter().map(|s| s.to_ascii_lowercase()))
                    .collect(),
                hidden_rowids: BTreeSet::new(),
                changed_tables: ChangedTables::None,
                through_views: BTreeSet::new(),
                dropping: BTreeSet::new(),
                host_tables: BTreeSet::new(),
            })),
        }
    }

    /// The policy of a connection that reads the app's `host_tables`: app
    /// SQL that makes a table or view of one's name, or renames a table to
    /// it, fails with `StatementForbidden`.
    pub fn reading_host_tables(self, host_tables: &crate::app_host_tables::AppHostTables) -> Self {
        lock_unpoisoned(&self.state).host_tables =
            host_tables.names().map(str::to_ascii_lowercase).collect();
        self
    }

    /// Register the functions this policy's judging calls on the connection
    /// `setup` sets up: `coven_applying()`, which says whether materialized
    /// SQL is running, and `_coven_rowid_changed()`, which the hidden rowid
    /// guards call (`rowid_policy.rs`).
    pub fn register_functions(&self, setup: &Setup<'_, Self>) -> sqlive::rusqlite::Result<()> {
        let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS;
        let state = Arc::clone(&self.state);
        setup.scalar_function("coven_applying", 0, flags, move |_| {
            Ok(lock_unpoisoned(&state).applying)
        })?;
        // The function returns true in coven's own statements and refuses the
        // call in the app's.
        setup.scalar_function("_coven_rowid_changed", 0, flags, |call| {
            if call.owner() == Owner::Host {
                return Ok(true);
            }
            call.deny(DbError::StatementForbidden { operation: "changing a hidden rowid" });
            Err(sqlive::rusqlite::Error::UserFunctionError("changing a hidden rowid".into()))
        })
    }

    /// The tables whose hidden rowids may have changed since a caller last
    /// called `take_changed_tables`. The caller reads them again.
    pub fn take_changed_tables(&self) -> ChangedTables {
        std::mem::replace(&mut lock_unpoisoned(&self.state).changed_tables, ChangedTables::None)
    }

    /// Of the tables `read`, or every table when `None`, those whose hidden
    /// rowid is `unambiguous`: app SQL can't change it.
    pub fn set_hidden_rowids(
        &self,
        read: Option<&BTreeSet<(String, String)>>,
        unambiguous: BTreeSet<(String, String)>,
    ) {
        let mut state = lock_unpoisoned(&self.state);
        match read {
            Some(read) => {
                state.hidden_rowids.retain(|table| !read.contains(table));
                state.hidden_rowids.extend(unambiguous);
            }
            None => {
                state.hidden_rowids = unambiguous;
                state.changed_tables = ChangedTables::None;
            }
        }
    }
}

/// Guard the hidden rowids of the tables `guarding` names, and keep in
/// `policy` which of them are unambiguous.
fn guard(
    policy: &CovenPolicy,
    sql: &StoreSql,
    guarding: Guarding<'_>,
) -> Result<(), sqlive::Error<StoreFailure, DbError>> {
    let unambiguous = crate::sqlite::guard_rowids(sql, guarding)?;
    let read = match guarding {
        Guarding::Named(tables) => Some(tables),
        Guarding::All(_) => None,
    };
    policy.set_hidden_rowids(read, unambiguous);
    Ok(())
}

/// The parts of coven's own work its policy judges differently.
pub enum CovenScope {
    /// Materialized SQL runs: `coven_applying()` returns true, so the shared
    /// triggers skip their work, and the policy lets coven write its files
    /// table.
    Applying,
    /// The statements prepared record each table of `main` they change, as
    /// live queries name it; leaving the scope puts the tables here.
    Mutations(Arc<Mutex<BTreeSet<String>>>),
}

/// The refusal of a table or view that would take an app's host table's
/// name.
pub const HOST_TABLE_NAME: DbError =
    DbError::StatementForbidden { operation: "naming a table or view after a host table" };

impl Policy for CovenPolicy {
    type Refusal = DbError;
    type Failure = crate::store_failure::StoreFailure;

    fn judge(&self, action: &PolicyAction<'_>) -> Result<(), DbError> {
        lock_unpoisoned(&self.state).judge(action)
    }

    fn check_sql(&self, tokens: &[sqlive::sql::Token]) -> Result<(), DbError> {
        // SQLITE_ALTER_TABLE reports the old name, not the rename destination.
        // Check the destination token too; comments and string contents are not SQL.
        for part in tokens.windows(3) {
            if part[0].word("rename") && part[1].word("to") {
                let name = match &part[2] {
                    sqlive::sql::Token::Word(name)
                    | sqlive::sql::Token::Quoted(name)
                    | sqlive::sql::Token::String(name) => name,
                    _ => continue,
                };
                if crate::internal_schema::reserved_name(name) {
                    return Err(DbError::InternalTable { table: name.clone() });
                }
                if lock_unpoisoned(&self.state).host_tables.contains(&name.to_ascii_lowercase()) {
                    return Err(HOST_TABLE_NAME);
                }
            }
        }
        Ok(())
    }

    fn begin_app_call(&self) {
        let mut state = lock_unpoisoned(&self.state);
        state.through_views.clear();
        state.dropping.clear();
    }

    fn begin_host_statement(&self) {
        lock_unpoisoned(&self.state).through_views.clear();
    }

    fn host_object(&self, name: &str) -> bool {
        crate::internal_schema::reserved_name(name)
    }

    fn statement_key(&self) -> u64 {
        u64::from(lock_unpoisoned(&self.state).applying)
    }

    type Scope = CovenScope;

    fn enter(&self, scope: &CovenScope) {
        let mut state = lock_unpoisoned(&self.state);
        match scope {
            CovenScope::Applying => {
                assert!(!state.applying, "applying SQL scope cannot nest");
                state.applying = true;
            }
            CovenScope::Mutations(_) => {
                assert!(state.mutations.is_none(), "mutation capture cannot nest");
                state.mutations = Some(BTreeSet::new());
            }
        }
    }

    fn leave(&self, scope: &CovenScope) {
        let mut state = lock_unpoisoned(&self.state);
        match scope {
            CovenScope::Applying => state.applying = false,
            CovenScope::Mutations(into) => {
                *lock_unpoisoned(into) =
                    state.mutations.take().expect("enter starts the capture that leave ends");
            }
        }
    }

    /// Guard the hidden rowids of every table, or of the tables app SQL
    /// created or dropped since the policy last read them, or of every table
    /// after app SQL altered one. The policy reads each table once, when it
    /// appears, not again after every later statement, which in a schema of
    /// hundreds of tables would read every table after each statement.
    ///
    /// A connection opens outside a transaction, where the database's shared
    /// listing serves it. After a statement altered a table the policy lists
    /// the tables itself and keeps nothing, since the transaction around that
    /// statement may roll back.
    fn refresh(&self, sql: &StoreSql, extent: Refresh<'_>) -> sqlive::rusqlite::Result<()> {
        let guarded = match extent {
            Refresh::Opening => crate::sqlite::shared_main_tables(&self.listed, sql)
                .and_then(|listed| guard(self, sql, Guarding::All(&listed))),
            Refresh::Listed(listed) => guard(self, sql, Guarding::All(listed)),
            Refresh::Changed => match self.take_changed_tables() {
                ChangedTables::None => return Ok(()),
                ChangedTables::Named(tables) => guard(self, sql, Guarding::Named(&tables)),
                ChangedTables::All => {
                    sql.main_tables().and_then(|listed| guard(self, sql, Guarding::All(&listed)))
                }
            },
        };
        // A failure is SQLite's error, as the policy's refresh reports it.
        guarded.map_err(|error| match error {
            sqlive::Error::Sqlite(error) => error,
            other => sqlive::rusqlite::Error::UserFunctionError(Box::new(other)),
        })
    }
}

impl PolicyState {
    /// Judge an action the authorizer's own rules allowed, recording the
    /// tables it changes.
    pub fn judge(&mut self, action: &PolicyAction<'_>) -> Result<(), DbError> {
        self.record_mutation(action);
        // A read under one of coven's views is coven's own, even when the
        // view runs in the app's view: SQLite then names the app's view for
        // the count-only read of the same table, which `refusal` judges.
        if let AuthAction::Read { table_name, .. } = action.action {
            if action.accessor.is_some_and(crate::internal_schema::app_readable) {
                self.through_views.insert(table_name.to_ascii_lowercase());
            }
        }
        // The policy skips coven's own statements but judges the app's
        // triggers and views that they run, as it does in an app statement
        // (§9.4).
        if action.owner != Owner::Host {
            if let Some(error) = self.refusal(action) {
                return Err(error);
            }
        }
        self.changed_tables.include(changed_table(action));
        Ok(())
    }

    /// Note the table of `main` that `action` changes, while a capture runs.
    pub fn record_mutation(&mut self, action: &PolicyAction<'_>) {
        if action.database != Some("main") {
            return;
        }
        let changed = match action.action {
            AuthAction::Insert { table_name }
            | AuthAction::Update { table_name, .. }
            | AuthAction::Delete { table_name }
            | AuthAction::CreateIndex { table_name, .. }
            | AuthAction::DropIndex { table_name, .. } => Some(table_name),
            // The app's trigger on a table it may follow is its own
            // local object: making or dropping one changes no row of
            // coven's table and nothing that syncs, so a migration
            // doing it captures no synced state (§18.1).
            AuthAction::CreateTrigger { table_name, .. }
            | AuthAction::DropTrigger { table_name, .. } => {
                (!crate::internal_schema::followed(table_name)).then_some(table_name)
            }
            _ => None,
        };
        if let (Some(table_name), Some(tables)) = (changed, &mut self.mutations) {
            tables.insert(table_name.to_ascii_lowercase());
        }
    }

    /// Why coven refuses `action` from the app, if it does.
    pub fn refusal(&mut self, action: &PolicyAction<'_>) -> Option<DbError> {
        use AuthAction::*;
        let reserved = |name: &str| {
            crate::internal_schema::reserved_name(name)
                .then(|| DbError::InternalTable { table: name.into() })
        };
        if let DropTable { table_name } | DropTempTable { table_name } = action.action {
            self.dropping.insert(table_name.to_ascii_lowercase());
        }
        if let CreateTable { table_name: name }
        | CreateTempTable { table_name: name }
        | CreateView { view_name: name }
        | CreateTempView { view_name: name } = action.action
        {
            if self.host_tables.contains(&name.to_ascii_lowercase()) {
                return Some(HOST_TABLE_NAME);
            }
        }
        // Materializing merged rows writes coven's files table as it writes
        // every synced table; nothing else written there comes from app SQL.
        if self.applying
            && action.accessor.is_none()
            && matches!(
                action.action,
                Insert { table_name } | Update { table_name, .. } | Delete { table_name }
                    if crate::file_table::is_files(table_name)
            )
        {
            return None;
        }
        let object = match action.action {
            // App SQL may read coven's views and its pins table, but not
            // change them. It may read their own columns, each column the
            // views' joins read, and a table the statement reached through a
            // view when it reads no column of that table.
            // SQLite names no coven view for that last read: it names the
            // app's view or trigger the coven view runs in, or none at the
            // top. So a statement, or an app view, that names such a table
            // beside the coven view could count its rows.
            Read { table_name, .. } if crate::internal_schema::app_readable(table_name) => None,
            Read { .. } if action.accessor.is_some_and(crate::internal_schema::app_readable) => {
                None
            }
            Read { table_name, column_name: "" }
                if !action.accessor.is_some_and(crate::internal_schema::reserved_name)
                    && self.through_views.contains(&table_name.to_ascii_lowercase()) =>
            {
                None
            }
            Read { table_name, .. }
            | Insert { table_name }
            | Update { table_name, .. }
            | Delete { table_name }
            | CreateTable { table_name }
            | CreateTempTable { table_name }
            | DropTable { table_name }
            | DropTempTable { table_name }
            | CreateVtable { table_name, .. }
            | DropVtable { table_name, .. }
            | AlterTable { table_name, .. }
            | Analyze { table_name } => Some(table_name),
            CreateIndex { index_name, table_name }
            | CreateTempIndex { index_name, table_name }
            | DropIndex { index_name, table_name }
            | DropTempIndex { index_name, table_name } => {
                if let Some(error) = reserved(index_name) {
                    return Some(error);
                }
                Some(table_name)
            }
            // The app's triggers may follow coven_files, coven_pins, coven_pin_requests,
            // coven_moves, coven_upload_queue, coven_downloads and coven_pending, the
            // tables coven changes row by row (§9.4).
            CreateTrigger { trigger_name, table_name }
            | DropTrigger { trigger_name, table_name }
                if crate::internal_schema::followed(table_name) =>
            {
                return reserved(trigger_name);
            }
            // SQLite drops a table's triggers with it, coven's rowid guard
            // among them; the app can't drop a guard alone.
            DropTempTrigger { trigger_name, table_name }
                if crate::sqlite::rowid_guard(trigger_name)
                    && self.dropping.contains(&table_name.to_ascii_lowercase()) =>
            {
                Some(table_name)
            }
            CreateTrigger { trigger_name, table_name }
            | CreateTempTrigger { trigger_name, table_name }
            | DropTrigger { trigger_name, table_name }
            | DropTempTrigger { trigger_name, table_name } => {
                if let Some(error) = reserved(trigger_name) {
                    return Some(error);
                }
                Some(table_name)
            }
            Reindex { index_name } => {
                // SQLite names constraint indexes sqlite_autoindex_<table>_<n>.
                // Check the table without its ordinal: app tables named coven
                // or _coven do not have a reserved prefix.
                if index_name
                    .to_ascii_lowercase()
                    .strip_prefix("sqlite_autoindex_")
                    .and_then(|name| name.rsplit_once('_'))
                    .is_some_and(|(table, _)| crate::internal_schema::reserved_name(table))
                {
                    return Some(DbError::InternalTable { table: index_name.into() });
                }
                Some(index_name)
            }
            CreateView { view_name }
            | CreateTempView { view_name }
            | DropView { view_name }
            | DropTempView { view_name } => Some(view_name),
            _ => None,
        };
        if let Some(error) = object.and_then(reserved) {
            return Some(error);
        }
        let forbidden = match action.action {
            Update { table_name, column_name }
                if column_name.eq_ignore_ascii_case("rowid")
                    && action.database.is_some_and(|schema| {
                        self.hidden_rowids.contains(&(
                            schema.to_ascii_lowercase(),
                            table_name.to_ascii_lowercase(),
                        ))
                    }) =>
            {
                Some("changing a hidden rowid")
            }
            CreateTempTrigger { trigger_name, .. }
                if self.shared.contains(&trigger_name.to_ascii_lowercase()) =>
            {
                Some("shadowing a shared trigger")
            }
            _ => None,
        };
        if let Some(operation) = forbidden {
            return Some(DbError::StatementForbidden { operation });
        }
        if let (
            Some(trigger),
            Insert { table_name } | Update { table_name, .. } | Delete { table_name },
        ) = (action.accessor, action.action)
        {
            let shared = self.shared.contains(&trigger.to_ascii_lowercase());
            let synced = action.database == Some("main")
                && self.synced.contains(&table_name.to_ascii_lowercase());
            if shared != synced {
                return Some(DbError::TriggerTarget {
                    trigger: trigger.into(),
                    table: table_name.into(),
                });
            }
        }
        // A bulk write records no row change, and the app's before-commit
        // function runs after the write's record is made, or in a
        // transaction that makes none, so nothing either does can reach a
        // write record: the app's own statement, a trigger it fires, or a
        // foreign-key action.
        if let Insert { table_name } | Update { table_name, .. } | Delete { table_name } =
            action.action
        {
            if action.database == Some("main")
                && self.synced.contains(&table_name.to_ascii_lowercase())
            {
                let table = table_name.into();
                if action.scope.local {
                    return Some(DbError::SyncedTableBeforeCommit { table });
                }
                if action.scope.bulk {
                    return Some(DbError::SyncedTableInBulkWrite { table });
                }
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "app_policy_tests.rs"]
mod tests;
