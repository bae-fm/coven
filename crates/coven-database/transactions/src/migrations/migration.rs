//! Numbered app migrations and their transaction-scoped SQL access.

use coven_database_base::migration_names::MigrationNames;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::SyncedTable;
use coven_database_base::{DbError, MigrationError};
use coven_database_base::{MigrationChange, OldWrites};
use sqlive::rusqlite::{Params, Row};
use std::cell::RefCell;
use std::sync::Arc;

/// The classification of a migration committed by this open.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationOutcome {
    /// Its position in the app's migration sequence.
    pub version: u32,
    /// The app's name for this migration.
    pub name: &'static str,
    /// Its schema comparison and row changes, before subsequent migrations.
    pub change: MigrationChange,
}

/// What makes the operation that a raise to a version journals.
pub type MigrationOperation =
    dyn Fn(u32) -> Result<coven_database_domains::NewOperation, DbError> + Send + Sync;

type MigrationBody = dyn Fn(&MigrationContext<'_>) -> Result<(), DbError> + Send + Sync;

/// A migration's declared kind.
#[derive(Clone)]
pub enum MigrationKind {
    /// It only adds synced tables or columns.
    Addition,
    /// It breaks them, and does this with old writes.
    Breaking(OldWrites),
}

/// One numbered change to the app's database, with its declared kind.
/// Clones retain the same callbacks across bootstrap and database opening.
#[derive(Clone)]
pub struct Migration {
    /// Its number in the app's sequence.
    pub version: u32,
    /// The app's name for the migration.
    pub name: &'static str,
    /// What the migration runs.
    pub body: Arc<MigrationBody>,
    /// Its declared kind.
    pub kind: MigrationKind,
    /// The synced tables the schema before a breaking migration declares
    /// (§18.3); empty for an addition.
    pub starts_from: Vec<SyncedTable>,
}

impl Migration {
    /// SQL that adds tables or columns, or changes only local objects.
    /// A runtime breaking classification refuses the whole migration batch.
    pub fn addition(version: u32, name: &'static str, sql: &'static str) -> Self {
        Self::addition_with(version, name, move |context| {
            context.execute_batch(sql)?;
            Ok(())
        })
    }

    /// Code that adds tables or columns, or changes only local objects.
    pub fn addition_with<F>(version: u32, name: &'static str, f: F) -> Self
    where
        F: Fn(&MigrationContext<'_>) -> Result<(), DbError> + Send + Sync + 'static,
    {
        Self {
            version,
            name,
            body: Arc::new(f),
            kind: MigrationKind::Addition,
            starts_from: Vec::new(),
        }
    }

    /// Breaking SQL with an explicit choice for late old-version writes, and the
    /// synced tables the schema before it declares (`starts_from`, §18.3).
    /// An addition or local-only classification refuses the whole batch.
    ///
    /// A breaking migration cannot omit the old-write choice:
    /// ```compile_fail
    /// use coven_database::Migration;
    /// Migration::breaking(2, "rename", "ALTER TABLE notes RENAME COLUMN title TO name", vec![]);
    /// ```
    pub fn breaking(
        version: u32,
        name: &'static str,
        sql: &'static str,
        old_writes: OldWrites,
        starts_from: Vec<SyncedTable>,
    ) -> Self {
        Self::breaking_with(
            version,
            name,
            move |context| {
                context.execute_batch(sql)?;
                Ok(())
            },
            old_writes,
            starts_from,
        )
    }

    /// Breaking code, including backfills and rebuilds, with its old-write choice
    /// and the synced tables the schema before it declares (`starts_from`).
    ///
    /// ```compile_fail
    /// use coven_database::Migration;
    /// Migration::breaking_with(2, "backfill", |context| {
    ///     context.execute_batch("UPDATE notes SET title=upper(title)")?;
    ///     Ok(())
    /// });
    /// ```
    pub fn breaking_with<F>(
        version: u32,
        name: &'static str,
        f: F,
        old_writes: OldWrites,
        starts_from: Vec<SyncedTable>,
    ) -> Self
    where
        F: Fn(&MigrationContext<'_>) -> Result<(), DbError> + Send + Sync + 'static,
    {
        Self {
            version,
            name,
            body: Arc::new(f),
            kind: MigrationKind::Breaking(old_writes),
            starts_from,
        }
    }

    /// Check that the migration's kind agrees with whether it was breaking.
    pub fn check_kind(&self, breaking: bool) -> Result<(), DbError> {
        if matches!(self.kind, MigrationKind::Breaking(_)) != breaking {
            return Err(DbError::MigrationKindMismatch { version: self.version });
        }
        Ok(())
    }

    /// Run the migration.
    pub fn apply(&self, context: &MigrationContext<'_>) -> Result<(), DbError> {
        (self.body)(context)
    }
}

/// The version of the newest breaking migration in `migrations`, zero if none:
/// the breaking version an installation that runs them all reaches (§16.3).
pub fn newest_breaking_version(migrations: &[Migration]) -> u32 {
    migrations
        .iter()
        .filter(|m| matches!(m.kind, MigrationKind::Breaking(_)))
        .map(|m| m.version)
        .max()
        .unwrap_or(0)
}

/// The newest version of `migrations`, which number from one without gaps.
pub fn validate_versions(migrations: &[Migration]) -> Result<u32, MigrationError> {
    let mut supported = 0u32;
    for (position, migration) in migrations.iter().enumerate() {
        let expected = supported.checked_add(1).expect("migration list fits in u32");
        if migration.version != expected {
            return Err(MigrationError::NotContiguous {
                position,
                found: migration.version,
                expected,
            });
        }
        supported = expected;
    }
    Ok(supported)
}

/// App SQL inside the transaction owned by the migration run.
/// The context borrows its owner and cannot change the transaction or connection.
pub struct MigrationContext<'connection> {
    database: &'connection StoreSql,
    names: RefCell<MigrationNames>,
    /// The schema before this step, which the step hands back when it ends.
    before: coven_database_base::schema::Schema,
    /// The run's capture, which each step takes from the last.
    capture: RefCell<crate::migrations::migration_capture::MigrationCapture<'connection>>,
}

impl<'connection> MigrationContext<'connection> {
    /// The context a migration runs in, over `database`.
    pub fn new(
        database: &'connection StoreSql,
        before: coven_database_base::schema::Schema,
        capture: crate::migrations::migration_capture::MigrationCapture<'connection>,
    ) -> Self {
        Self {
            database,
            names: RefCell::new(MigrationNames::new(&before)),
            before,
            capture: RefCell::new(capture),
        }
    }

    /// The step's effects on the schema, the schema it started from, and the
    /// run's capture for the next step.
    pub fn finish(
        self,
        after: &coven_database_base::schema::Schema,
    ) -> (
        coven_database_base::migration_names::MigrationEffects,
        coven_database_base::schema::Schema,
        crate::migrations::migration_capture::MigrationCapture<'connection>,
    ) {
        (
            self.names.into_inner().finish(&self.before, after),
            self.before,
            self.capture.into_inner(),
        )
    }

    fn statement<T>(
        &self,
        sql: &str,
        run: impl FnOnce() -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<T> {
        let sql = sqlive::sql::up_to_nul(sql);
        // The capture and the names read the statement parsed once.
        let bump = sqlite3_parser::Bump::new();
        let command = coven_database_base::migration_names::parse(&bump, sql)?;
        self.capture.borrow_mut().before(&self.before, sql, &command)?;
        let before = self.database.schema_cookie()?;
        let result = run();
        if self.database.schema_cookie()? != before {
            self.names.borrow_mut().record(sql, &command);
        }
        result
    }

    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> sqlive::rusqlite::Result<usize> {
        self.statement(sql, || self.database.app_execute(sql, params))
    }

    /// Execute app statements without escaping the migration transaction.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.database.app_batch_each(sql, |text, step| self.statement(text, &mut *step))
    }

    /// Map one row from an app query.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.statement(sql, || self.database.app_query_row(sqlive::Recorded::No, sql, params, map))
    }

    /// Map every result of an app query.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.statement(sql, || self.database.app_query(sqlive::Recorded::No, sql, params, map))
    }
}

#[cfg(test)]
#[path = "migration_tests.rs"]
mod tests;
