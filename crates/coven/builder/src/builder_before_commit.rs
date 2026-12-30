//! What the builder takes of the app for a transaction that changes the rows
//! its local tables follow: its before-commit functions and its fills (E1).

use super::*;

/// One of the app's before-commit functions, as the builder keeps it.
pub(super) type BeforeCommit = dyn Fn(&CommitSql<'_>) -> Result<(), DbError> + Send + Sync;

impl CovenBuilder {
    /// Register one of the app's before-commit functions (§9.4), with the
    /// tables it follows: coven runs it last in each transaction whose
    /// statements may write one of them, so the app stores what its own
    /// rules compute from those tables in the same transaction. A local
    /// write, a bulk write, an applied slot, a snapshot load and a migration
    /// as the store opens each run each such function once, in the order the
    /// app registered them, after every other change of the transaction and
    /// the writes of the functions before it; coven's own transactions, such
    /// as one that pins a file, run none. A function reads any table
    /// app SQL reads and writes device-local tables only: a statement that
    /// would write a synced table fails with `SyncedTableBeforeCommit`, and
    /// one that may write a table an earlier function follows fails the
    /// transaction with `BeforeCommitOrder`. An
    /// error, or a statement of it that failed, fails the transaction: a
    /// write returns the error, an applied slot or a load doesn't commit,
    /// the pass reports the error and the next pass tries again, and a
    /// migration fails the open. Opening requires at least one unqualified
    /// name of a main-schema table per function.
    pub fn before_commit<F>(mut self, tables: &[&str], function: F) -> Self
    where
        F: Fn(&CommitSql<'_>) -> Result<(), DbError> + Send + Sync + 'static,
    {
        let tables = tables.iter().map(|table| (*table).to_owned()).collect();
        self.before_commit.push((tables, Arc::new(function)));
        self
    }

    /// Give SQL that fills the local tables which some of the app's triggers
    /// keep (§9.4). A load that brings most of the rows those triggers follow
    /// drops them, and runs the SQL once, in the transaction that loads.
    /// Fills run in the order given, so a later one can read an earlier one's
    /// tables. An open that writes refuses one that couldn't stand in for its
    /// triggers, with `SchemaError::Fill`.
    pub fn fill(mut self, fill: coven_database::Fill) -> Self {
        self.fills.push(fill);
        self
    }
}
