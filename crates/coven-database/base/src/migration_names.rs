//! Identity across a migration: explicit renames first, surviving names second.

use crate::schema::Schema;
use coven_merge::{ConstraintColumns, ForeignKey};
use sqlite3_parser::{
    ast::{AlterTableBody, Cmd, Stmt},
    lexer::sql::Parser,
    Bump,
};
use sqlive::rusqlite::fallible_iterator::FallibleIterator;
use sqlive::sql::name;
use std::collections::{BTreeMap, BTreeSet};

/// Where a table or column of the current schema came from.
pub struct Origin {
    table: String,
    columns: BTreeMap<String, String>,
}

/// The names of synced tables and columns, followed through a migration's
/// statements.
pub struct MigrationNames {
    live: BTreeMap<String, Origin>,
    statements: Vec<String>,
    dropped: BTreeSet<String>,
    renamed_tables: BTreeMap<String, String>,
    renamed_columns: BTreeMap<(String, String), String>,
}

/// What a migration's statements did beyond renaming.
pub struct MigrationEffects {
    /// Where each table and column came from.
    pub names: MigrationMatch,
    /// The tables the migration dropped.
    pub dropped: BTreeSet<String>,
    /// The migration's statements.
    pub statements: Vec<String>,
}

/// Old names to their surviving names; absence means the object was dropped.
pub struct MigrationMatch {
    /// Each new table name's old name.
    pub tables: BTreeMap<String, String>,
    /// Each new column's old name, by new table and column.
    pub columns: BTreeMap<(String, String), String>,
}

impl MigrationNames {
    /// The names of `before`, ahead of any statement.
    pub fn new(before: &Schema) -> Self {
        Self {
            statements: Vec::new(),
            dropped: BTreeSet::new(),
            renamed_tables: BTreeMap::new(),
            renamed_columns: BTreeMap::new(),
            live: before
                .tables
                .iter()
                .map(|(name, table)| {
                    (
                        name.clone(),
                        Origin {
                            table: table.name.clone(),
                            columns: table
                                .columns
                                .iter()
                                .map(|c| (c.name.to_ascii_lowercase(), c.name.clone()))
                                .collect(),
                        },
                    )
                })
                .collect(),
        }
    }

    /// Called for an executed statement, never a failed or merely prepared rename.
    /// `command` is `sql` parsed.
    pub fn record(&mut self, sql: &str, command: &Option<Cmd<'_>>) {
        match command {
            Some(Cmd::Stmt(Stmt::AlterTable(table, body))) if main(&table.db_name) => {
                let table = name(table.name.0).to_ascii_lowercase();
                match body {
                    AlterTableBody::RenameTo(to) => {
                        if let Some(origin) = self.live.remove(&table) {
                            let target = name(to.0).to_ascii_lowercase();
                            self.renamed_tables.retain(|_, old| *old != origin.table);
                            self.renamed_tables.insert(target.clone(), origin.table.clone());
                            self.live.insert(target, origin);
                        }
                    }
                    AlterTableBody::RenameColumn { old, new } => {
                        if let Some(origin) = self.live.get_mut(&table) {
                            if let Some(source) =
                                origin.columns.remove(&name(old.0).to_ascii_lowercase())
                            {
                                let target = name(new.0).to_ascii_lowercase();
                                self.renamed_columns
                                    .retain(|(t, _), c| *t != origin.table || *c != source);
                                self.renamed_columns
                                    .insert((origin.table.clone(), target.clone()), source.clone());
                                origin.columns.insert(target, source);
                            }
                        }
                    }
                    AlterTableBody::DropColumn(column) => {
                        if let Some(origin) = self.live.get_mut(&table) {
                            origin.columns.remove(&name(column.0).to_ascii_lowercase());
                        }
                    }
                    _ => {}
                }
            }
            Some(Cmd::Stmt(Stmt::DropTable { tbl_name, .. })) if main(&tbl_name.db_name) => {
                let table = name(tbl_name.name.0).to_ascii_lowercase();
                let original = self.live.remove(&table).map(|o| o.table.to_ascii_lowercase());
                self.dropped.insert(original.unwrap_or(table));
            }
            _ => {}
        }
        self.statements.push(sql.to_owned());
    }

    /// Where each name of `after` came from, following `statements` from
    /// `before`.
    pub fn through<'a>(
        before: &Schema,
        after: &Schema,
        statements: impl Iterator<Item = &'a str>,
    ) -> sqlive::rusqlite::Result<MigrationMatch> {
        let mut names = Self::new(before);
        for statement in statements {
            let bump = Bump::new();
            names.record(statement, &parse(&bump, statement)?);
        }
        Ok(names.finish(before, after).names)
    }

    /// What the followed statements did between `before` and `after`.
    pub fn finish(self, before: &Schema, after: &Schema) -> MigrationEffects {
        let mut tables = BTreeMap::new();
        let mut columns = BTreeMap::new();
        let mut destinations = BTreeSet::new();
        for (target, source) in &self.renamed_tables {
            if let Some(table) = after.tables.get(target) {
                tables.insert(source.clone(), table.name.clone());
                destinations.insert(target.clone());
            }
        }
        for (name, table) in &after.tables {
            if !destinations.contains(name) {
                if let Some(old) = before.tables.get(name) {
                    if !tables.contains_key(&old.name) {
                        tables.insert(old.name.clone(), table.name.clone());
                    }
                }
            }
        }
        for (old_name, new_name) in &tables {
            let old = &before.tables[&old_name.to_ascii_lowercase()];
            let new = &after.tables[&new_name.to_ascii_lowercase()];
            let mut claimed = BTreeSet::new();
            for column in &new.columns {
                if let Some(source) =
                    self.renamed_columns.get(&(old_name.clone(), column.name.to_ascii_lowercase()))
                {
                    columns.insert((old_name.clone(), source.clone()), column.name.clone());
                    claimed.insert(column.name.to_ascii_lowercase());
                }
            }
            for column in &new.columns {
                if !claimed.contains(&column.name.to_ascii_lowercase()) {
                    if let Some(source) =
                        old.columns.iter().find(|c| c.name.eq_ignore_ascii_case(&column.name))
                    {
                        columns
                            .entry((old_name.clone(), source.name.clone()))
                            .or_insert_with(|| column.name.clone());
                    }
                }
            }
        }
        MigrationEffects {
            names: MigrationMatch { tables, columns },
            dropped: self.dropped,
            statements: self.statements,
        }
    }
}

impl MigrationMatch {
    /// The columns of each table whose references the migration changed.
    pub fn reference_columns(
        &self,
        before: &Schema,
        after: &Schema,
    ) -> BTreeMap<String, BTreeSet<String>> {
        let mut changes: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for ((table, column), new_column) in &self.columns {
            let old_table = &before.tables[&table.to_ascii_lowercase()];
            let new_table = &after.tables[&self.tables[table].to_ascii_lowercase()];
            let old: Option<BTreeSet<_>> = old_table
                .foreign_keys_of(column)
                .map(|fk| self.foreign_key(table, &before.foreign_key(old_table, fk), None))
                .collect();
            let new: BTreeSet<_> = new_table
                .foreign_keys_of(new_column)
                .map(|fk| after.foreign_key(new_table, fk))
                .collect();
            if old.as_ref() != Some(&new) {
                changes.entry(new_table.name.clone()).or_default().insert(new_column.clone());
            }
        }
        changes
    }

    /// `key` of `table` under the new names, or `None` once the migration
    /// removed it.
    pub fn foreign_key(
        &self,
        table: &str,
        key: &ForeignKey,
        renames: Option<&BTreeMap<String, String>>,
    ) -> Option<ForeignKey> {
        Some(ForeignKey::new(
            ConstraintColumns(
                key.columns
                    .0
                    .iter()
                    .map(|c| {
                        renames
                            .and_then(|names| names.get(c))
                            .or_else(|| self.columns.get(&(table.to_owned(), c.clone())))
                            .cloned()
                    })
                    .collect::<Option<Vec<_>>>()?,
            ),
            self.tables.get(&key.parent)?.clone(),
            ConstraintColumns(
                key.parent_columns
                    .0
                    .iter()
                    .map(|c| self.columns.get(&(key.parent.clone(), c.clone())).cloned())
                    .collect::<Option<Vec<_>>>()?,
            ),
        ))
    }
}

impl MigrationMatch {
    /// A value's parents in `table` carried through the run: each one whose
    /// foreign key the migrated table still declares in `after`, naming its
    /// parent's new table. A table the run drops carries none.
    pub fn carried_parents(
        &self,
        after: &crate::write_schema::WriteSchema,
        table: &str,
        parents: BTreeMap<ForeignKey, coven_merge::Parent>,
    ) -> BTreeMap<ForeignKey, coven_merge::Parent> {
        let Some(target) = self.tables.get(table) else {
            return BTreeMap::new();
        };
        let target = after.table(target);
        parents
            .into_iter()
            .filter_map(|(key, mut parent)| {
                let key = self.foreign_key(table, &key, None)?;
                if !target.foreign_keys.iter().any(|fk| after.foreign_key(target, fk) == key) {
                    return None;
                }
                parent.row.table = self.tables.get(&parent.row.table)?.clone();
                Some((key, parent))
            })
            .collect()
    }
}

/// Whether `schema` names the main database.
pub fn main(schema: &Option<sqlite3_parser::ast::Name<'_>>) -> bool {
    schema.as_ref().is_none_or(|s| name(s.0).eq_ignore_ascii_case("main"))
}

/// The first statement of `sql`, parsed into `bump`.
pub fn parse<'b>(bump: &'b Bump, sql: &'b str) -> sqlive::rusqlite::Result<Option<Cmd<'b>>> {
    Parser::new(bump, sql.as_bytes())
        .next()
        .map_err(|e| sqlive::rusqlite::Error::UserFunctionError(Box::new(e)))
}
