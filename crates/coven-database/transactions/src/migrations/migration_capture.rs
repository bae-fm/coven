//! What one migration run captures of the synced state before its first
//! breaking statement (§18.1).

use coven_database_base::migration_snapshot::MigrationSnapshot;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::{DbError, SyncedTable};
use sqlite3_parser::ast::{AlterTableBody, Cmd, ColumnConstraint, CreateTableBody, Stmt};
use std::collections::BTreeSet;

/// What one migration run captures of the synced state before its first
/// breaking statement, on the connection the run migrates.
pub struct MigrationCapture<'c> {
    database: &'c StoreSql,
    call: &'c StoreCall<'c>,
    synced: BTreeSet<String>,
    snapshot: Option<MigrationSnapshot<'c>>,
    /// Tables the current step's statements write rows of, as SQLite
    /// authorizes each statement when it is prepared: whether any row
    /// matches never decides a step's class (§18.1).
    targets: BTreeSet<String>,
    /// The tables whose every row the run has kept aside, lowercase.
    kept: BTreeSet<String>,
}

impl<'c> MigrationCapture<'c> {
    /// A capture of the synced state for one migration run.
    pub fn new(
        db: &'c StoreSql,
        call: &'c StoreCall<'c>,
        tables: &[SyncedTable],
    ) -> Result<Self, DbError> {
        // Column identities survive an empty table, and identify its old synced name
        // even when the app declares only the renamed, final schema.
        let mut synced: BTreeSet<String> = db
            .query(
                "SELECT DISTINCT lower(table_name) FROM _coven_columns WHERE synced=1",
                [],
                |r| r.get(0),
            )?
            .into_iter()
            .collect();
        synced.extend(tables.iter().map(|t| t.name.to_ascii_lowercase()));
        Ok(Self {
            database: db,
            call,
            synced,
            snapshot: None,
            targets: BTreeSet::new(),
            kept: BTreeSet::new(),
        })
    }

    /// The synced tables, by their names before the run, lowercase.
    pub fn synced(&self) -> &BTreeSet<String> {
        &self.synced
    }

    /// The tables whose every row the run has kept aside before changing
    /// them, by their names then, lowercase.
    pub fn kept(&self) -> &BTreeSet<String> {
        &self.kept
    }

    /// The state captured before the run's first breaking statement, for
    /// the run's last phase.
    pub fn into_snapshot(self) -> Option<MigrationSnapshot<'c>> {
        self.snapshot
    }

    /// The tables the step's statements so far named, starting the next step.
    pub fn take_targets(&mut self) -> BTreeSet<String> {
        std::mem::take(&mut self.targets)
    }

    /// Before the statement `sql`, parsed as `command`, runs: capture the
    /// synced state when the statement breaks, and record the tables it
    /// writes rows of.
    pub(crate) fn before(
        &mut self,
        before: &Schema,
        sql: &str,
        command: &Option<Cmd<'_>>,
    ) -> sqlive::rusqlite::Result<()> {
        let db = self.database;
        let named = named_table(command);
        // The synced tables whose rows this statement may change, lowercase.
        let mut changes = BTreeSet::new();
        let main = |name: &Option<sqlite3_parser::ast::Name<'_>>| {
            name.as_ref().is_none_or(|n| sqlive::sql::name(n.0).eq_ignore_ascii_case("main"))
        };
        let breaking = match command {
            Some(Cmd::Stmt(Stmt::AlterTable(table, AlterTableBody::AddColumn(column)))) => {
                main(&table.db_name)
                    && self.synced.contains(&sqlive::sql::name(table.name.0).to_ascii_lowercase())
                    && column.constraints.iter().any(|c| {
                        c.name.is_some()
                            || !matches!(
                                c.constraint,
                                ColumnConstraint::Default(_)
                                    | ColumnConstraint::NotNull { nullable: true, .. }
                            )
                    })
            }
            Some(Cmd::Stmt(Stmt::AlterTable(table, body))) => {
                main(&table.db_name)
                    && before
                        .tables
                        .contains_key(&sqlive::sql::name(table.name.0).to_ascii_lowercase())
                    && (matches!(body, AlterTableBody::RenameTo(_))
                        || self
                            .synced
                            .contains(&sqlive::sql::name(table.name.0).to_ascii_lowercase()))
            }
            Some(Cmd::Stmt(Stmt::DropTable { tbl_name, .. })) => {
                main(&tbl_name.db_name) && {
                    let dropped = sqlive::sql::name(tbl_name.name.0).to_ascii_lowercase();
                    // SQLite first deletes the table's rows, which runs the ON
                    // DELETE action of each foreign key that names it: those
                    // change other tables' rows, which preparing the drop
                    // names. The dropped table may have this name only since
                    // an earlier statement of the step renamed it.
                    let targets = migration_targets(db, sql)?;
                    let acts = targets.iter().any(|t| *t != dropped && self.synced.contains(t));
                    changes.extend(targets);
                    acts || before.tables.contains_key(&dropped)
                }
            }
            Some(Cmd::Stmt(
                Stmt::CreateTable { body: CreateTableBody::ColumnsAndConstraints { .. }, .. }
                | Stmt::CreateView { .. }
                | Stmt::DropView { .. },
            )) => false,
            Some(Cmd::Stmt(Stmt::CreateIndex { tbl_name, .. })) => {
                before.tables.contains_key(&sqlive::sql::name(tbl_name.0).to_ascii_lowercase())
                    && migration_targets(db, sql)?.iter().any(|t| self.synced.contains(t))
            }
            Some(Cmd::Stmt(Stmt::CreateTrigger { tbl_name, .. })) => {
                before.tables.contains_key(&sqlive::sql::name(tbl_name.name.0).to_ascii_lowercase())
                    && migration_targets(db, sql)?.iter().any(|t| self.synced.contains(t))
            }
            other => {
                let targets = migration_targets(db, sql)?;
                let breaking = targets.iter().any(|t| self.synced.contains(t));
                changes.extend(targets.iter().cloned());
                // A statement that writes rows names its tables, and those
                // its triggers write, whether or not a row matches.
                if matches!(
                    other,
                    Some(Cmd::Stmt(
                        Stmt::Insert { .. }
                            | Stmt::Update { .. }
                            | Stmt::Delete { .. }
                            | Stmt::CreateTable { body: CreateTableBody::AsSelect(_), .. }
                    ))
                ) {
                    self.targets.extend(targets);
                }
                breaking
            }
        };
        if breaking {
            let failed = |e| sqlive::rusqlite::Error::UserFunctionError(Box::new(e));
            changes.extend(named);
            changes.retain(|table| self.synced.contains(table));
            coven_database_domains::history::published::before_migrating(
                db, self.call, before, &changes,
            )
            .map_err(failed)?;
            self.kept.extend(changes);
            if self.snapshot.is_none() {
                self.snapshot =
                    Some(MigrationSnapshot::capture(db, before, &self.synced).map_err(failed)?);
            }
        }
        Ok(())
    }

    /// Capture the synced state now, before any statement of the batch.
    pub fn capture_now(&mut self, before: &Schema) -> Result<(), DbError> {
        if self.snapshot.is_none() {
            self.snapshot = Some(MigrationSnapshot::capture(self.database, before, &self.synced)?);
        }
        Ok(())
    }

    /// Drop the snapshot's temporary tables.
    pub fn discard(&mut self) -> Result<(), DbError> {
        if let Some(snapshot) = self.snapshot.take() {
            snapshot.drop()?;
        }
        Ok(())
    }
}

/// The table a schema statement changes, lowercase: an altered, dropped,
/// indexed or triggered one.
fn named_table(command: &Option<Cmd<'_>>) -> Option<String> {
    let name = match command {
        Some(Cmd::Stmt(Stmt::AlterTable(table, _))) => table.name.0,
        Some(Cmd::Stmt(Stmt::DropTable { tbl_name, .. })) => tbl_name.name.0,
        Some(Cmd::Stmt(Stmt::CreateIndex { tbl_name, .. })) => tbl_name.0,
        Some(Cmd::Stmt(Stmt::CreateTrigger { tbl_name, .. })) => tbl_name.name.0,
        _ => return None,
    };
    Some(sqlive::sql::name(name).to_ascii_lowercase())
}

/// The tables of `main` the migration statement `sql` changes, as live
/// queries name them, from what preparing it shows coven's policy.
fn migration_targets(db: &StoreSql, sql: &str) -> sqlive::rusqlite::Result<BTreeSet<String>> {
    let targets = std::sync::Arc::new(std::sync::Mutex::new(BTreeSet::new()));
    db.within(
        coven_database_base::app_policy::CovenScope::Mutations(std::sync::Arc::clone(&targets)),
        || db.prepare_app(sql),
    )?;
    let targets = std::mem::take(&mut *coven_foundation::locks::lock_unpoisoned(&targets));
    Ok(targets)
}
