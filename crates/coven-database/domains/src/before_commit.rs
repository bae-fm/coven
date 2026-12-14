//! The app's before-commit functions (§9.4): app Rust that coven runs last
//! in each transaction whose statements may write the tables the function
//! follows, whether this device wrote them, applied another device's or
//! loaded a snapshot, so the app can store what its own rules compute from
//! them in the same transaction. Like a local trigger, a function writes
//! device-local tables only.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use sqlive::rusqlite::{Params, Row};
use std::cell::Cell;
use std::collections::BTreeSet;

/// App SQL inside the app's before-commit function: it reads any table app
/// SQL reads, the transaction's changes included, and writes device-local
/// tables only. A statement that would write a synced table, itself or
/// through a trigger or foreign-key action, fails with
/// `SyncedTableBeforeCommit`. Returning an error rolls back the transaction
/// the function runs in.
pub struct CommitSql<'a> {
    database: &'a StoreSql,
    /// Whether one of the function's statements failed, which fails the
    /// transaction even if the function goes on (§4).
    failed: Cell<bool>,
}

impl CommitSql<'_> {
    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> sqlive::rusqlite::Result<usize> {
        self.statement(|| self.database.app_execute(sql, params))
    }

    /// Execute app statements within the transaction.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.statement(|| self.database.app_batch(sql))
    }

    /// Map one app row, including the transaction's changes.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.statement(|| self.database.app_query_row(sqlive::Recorded::No, sql, params, map))
    }

    /// Map all app rows a query produces, including the transaction's
    /// changes.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.statement(|| self.database.app_query(sqlive::Recorded::No, sql, params, map))
    }

    /// Map all rows of a compiled read, including the transaction's
    /// changes (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.statement(|| {
            self.database.app_query_compiled(sqlive::Recorded::No, statement, params, map)
        })
    }

    /// Run one statement. One SQLite fails may have kept part of its change,
    /// so it fails the transaction even if the function goes on. An answer
    /// with no row, or the function's own mapping of a row, is no failure of
    /// the statement.
    fn statement<T>(
        &self,
        run: impl FnOnce() -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<T> {
        let result = run();
        if matches!(result, Err(sqlive::rusqlite::Error::SqliteFailure(..))) {
            self.failed.set(true);
        }
        result
    }
}

impl crate::SqlRead for CommitSql<'_> {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        CommitSql::query_row(self, sql, params, map)
    }

    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        CommitSql::query(self, sql, params, map)
    }

    fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        CommitSql::query_compiled(self, statement, params, map)
    }
}

/// One of the app's before-commit functions, as the database keeps it.
pub(crate) type BeforeCommit = dyn Fn(&CommitSql<'_>) -> Result<(), DbError> + Send + Sync;

/// The app's before-commit functions, each with the tables it follows, in
/// the order the app registered them.
#[derive(Default)]
pub struct BeforeCommits(Vec<Registered>);

/// The app's before-commit function, as registered.
pub struct Registered {
    /// The tables the function follows, lowercase.
    pub tables: BTreeSet<String>,
    /// The function.
    pub function: Box<BeforeCommit>,
}

impl BeforeCommits {
    /// Register `function`, which runs in a transaction whose statements may
    /// write one of `tables`, after the functions registered before it.
    pub fn register(&mut self, tables: &[&str], function: Box<BeforeCommit>) {
        let tables = tables.iter().map(|table| table.to_ascii_lowercase()).collect();
        self.0.push(Registered { tables, function });
    }
}

/// Check `registrations` against the main schema the connection opens.
pub fn validate(database: &StoreSql, registrations: &BeforeCommits) -> Result<(), DbError> {
    if registrations.0.is_empty() {
        return Ok(());
    }
    let tables: BTreeSet<_> = database
        .query("SELECT name FROM main.sqlite_schema WHERE type='table' AND name<>''", [], |row| {
            Ok(row.get::<_, String>(0)?.to_ascii_lowercase())
        })?
        .into_iter()
        .collect();
    for registered in &registrations.0 {
        if registered.tables.is_empty() {
            return Err(coven_database_base::SchemaError::BeforeCommitNoTables.into());
        }
        if let Some(table) = registered.tables.difference(&tables).next() {
            return Err(coven_database_base::SchemaError::BeforeCommitTable {
                table: table.clone(),
            }
            .into());
        }
    }
    Ok(())
}

/// Run each of the app's before-commit functions whose tables a statement of
/// the transaction `database` holds may write, in registration order, as the
/// last step of the transaction. A function runs after the writes of the
/// functions before it, which count as the transaction's. The error of one,
/// or a statement of it that failed, fails the transaction, and so does a
/// function that may write a table a function before it follows: that one
/// has run or been skipped already, so its own table would fall behind.
pub fn run(database: &StoreSql, functions: &BeforeCommits) -> Result<(), DbError> {
    for (position, registered) in functions.0.iter().enumerate() {
        if registered.tables.is_disjoint(&database.tables_written()) {
            continue;
        }
        let before = database.take_tables_written();
        let outcome = run_one(database, registered);
        let during = database.tables_written();
        database.restore_tables_written(&before);
        outcome?;
        let earlier = functions.0[..position].iter();
        if let Some(table) =
            earlier.flat_map(|earlier| &earlier.tables).find(|t| during.contains(*t))
        {
            return Err(DbError::BeforeCommitOrder { table: table.clone() });
        }
    }
    Ok(())
}

/// Run the registered function in the transaction under way.
pub fn run_one(database: &StoreSql, registered: &Registered) -> Result<(), DbError> {
    let _scope = database.local_scope();
    let sql = CommitSql { database, failed: Cell::new(false) };
    (registered.function)(&sql)?;
    // SQLite ending the transaction says more than the statement that
    // ended it.
    database.require_transaction().map_err(DbError::from)?;
    if sql.failed.get() {
        return Err(DbError::StatementFailed);
    }
    Ok(())
}

#[cfg(test)]
#[path = "before_commit_tests.rs"]
mod tests;
