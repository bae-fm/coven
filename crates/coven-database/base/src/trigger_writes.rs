//! Which rows an UPDATE of the app's makes its triggers write (§8.4).

use crate::schema::Schema;
use crate::schema_sql::stored_statement;
use crate::sqlite::StoreSql;
use crate::DbError;
use sqlite3_parser::ast::{ColumnConstraint, CreateTableBody, Stmt, TableConstraint, TriggerCmd};
use sqlite3_parser::Bump;
use std::collections::{BTreeMap, BTreeSet};

/// Whether an UPDATE of `table` can fire a trigger that leads to a write of a
/// table with a CHECK. Rows change on through triggers, whatever event each
/// follows, and foreign keys. The rows below `table` that follow it by their
/// keys alone don't count.
pub fn triggers_write_checks(db: &StoreSql, schema: &Schema, table: &str) -> Result<bool, DbError> {
    // The tables each table's triggers write, and the tables with a CHECK.
    let mut writes = BTreeMap::<String, BTreeSet<String>>::new();
    let mut checked = BTreeSet::new();
    let objects = db.query(
        "SELECT tbl_name, sql FROM main.sqlite_schema
           WHERE type IN ('table','trigger') AND sql IS NOT NULL AND substr(lower(name),1,7)!='_coven_'
         UNION ALL SELECT tbl_name, sql FROM temp.sqlite_schema
           WHERE type IN ('table','trigger') AND sql IS NOT NULL AND substr(lower(name),1,7)!='_coven_'",
        [],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    for (table, sql) in &objects {
        let table = table.to_ascii_lowercase();
        let bump = Bump::new();
        let statement = stored_statement(&bump, sql);
        match statement {
            Stmt::CreateTrigger { commands, .. } => {
                writes.entry(table).or_default().extend(commands.iter().filter_map(written));
            }
            Stmt::CreateTable {
                body: CreateTableBody::ColumnsAndConstraints { columns, constraints, .. },
                ..
            } => {
                let column = columns
                    .iter()
                    .flat_map(|column| column.constraints)
                    .any(|named| matches!(named.constraint, ColumnConstraint::Check(_)));
                let table_wide = constraints
                    .into_iter()
                    .flatten()
                    .any(|named| matches!(named.constraint, TableConstraint::Check(_, _)));
                if column || table_wide {
                    checked.insert(table);
                }
            }
            _ => {}
        }
    }
    let below = |parent: &str| {
        let names = |table: &&crate::schema::TableSchema| {
            table.foreign_keys.iter().any(|key| key.target.eq_ignore_ascii_case(parent))
        };
        schema.tables.values().filter(names).map(|table| table.name.to_ascii_lowercase()).collect()
    };
    let mut follow: Vec<String> = vec![table.to_ascii_lowercase()];
    let mut followed = BTreeSet::new();
    let mut pending = Vec::new();
    while let Some(table) = follow.pop() {
        if followed.insert(table.clone()) {
            pending.extend(writes.get(&table).into_iter().flatten().cloned());
            follow.extend::<Vec<_>>(below(&table));
        }
    }
    let mut written = BTreeSet::new();
    while let Some(table) = pending.pop() {
        if written.insert(table.clone()) {
            pending.extend(writes.get(&table).into_iter().flatten().cloned());
            pending.extend::<Vec<_>>(below(&table));
        }
    }
    Ok(!written.is_disjoint(&checked))
}

/// The table or view that a trigger's statement writes, in lowercase.
fn written(command: &TriggerCmd<'_>) -> Option<String> {
    match command {
        TriggerCmd::Update { tbl_name, .. }
        | TriggerCmd::Insert { tbl_name, .. }
        | TriggerCmd::Delete { tbl_name, .. } => {
            Some(sqlive::sql::name(tbl_name.name.0).to_ascii_lowercase())
        }
        TriggerCmd::Select(_) => None,
    }
}
