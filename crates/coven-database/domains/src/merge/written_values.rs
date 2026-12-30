//! Written values the app table displays differently. A reference read as
//! NULL after its parent's deletion is not a cell edit: merge state, losses
//! and snapshots keep what the cell's write set (Appendix B.1, §9.1). A
//! generated column has no cell, so it never has a written value.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{sql_value, value};
use coven_database_base::write_rows::AppValues;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_merge::RowState;
use sqlive::rusqlite::params;

pub(crate) fn load(database: &StoreSql, row: i64) -> Result<AppValues, DbError> {
    Ok(database
        .query(
            "SELECT c.column_name,v.value FROM _coven_written_values v
         JOIN _coven_columns c ON c.id=v.column_id WHERE v.row_id=?1",
            [row],
            |r| Ok((r.get(0)?, value(r.get_ref(1)?)?)),
        )?
        .into_iter()
        .collect())
}

/// Store the written values of the generation with id `row`. A `fresh`
/// generation (see [`crate::merge::write_commit::StoredGeneration`]) has none to clear.
pub fn store(
    database: &StoreSql,
    call: &StoreCall<'_>,
    row: i64,
    fresh: bool,
    state: &RowState<Value>,
    displayed: Option<&AppValues>,
) -> Result<(), DbError> {
    // Every column the table displays as written keeps no written value: one
    // statement clears them all, keeping the others, which are stored below.
    let mut kept = Vec::new();
    for (name, cell) in state.cells() {
        let shown = displayed.and_then(|values| values.get(name));
        if shown.is_some_and(|shown| *shown != cell.value.value) {
            let column = coven_database_base::transaction_constants::column_id(
                database,
                call,
                &state.row().table,
                name,
            )?;
            database.execute(
                "INSERT INTO _coven_written_values(column_id,row_id,value) VALUES(?1,?2,?3)
                 ON CONFLICT(column_id,row_id) DO UPDATE SET value=excluded.value
                 WHERE value IS NOT excluded.value OR typeof(value)<>typeof(excluded.value)",
                params![column, row, sql_value(&cell.value.value)],
            )?;
            kept.push(column);
        }
    }
    if fresh {
        return Ok(());
    }
    let others = vec!["?"; kept.len()].join(",");
    database.execute(
        &format!(
            "DELETE FROM _coven_written_values WHERE row_id=? AND column_id NOT IN ({others})"
        ),
        sqlive::rusqlite::params_from_iter(std::iter::once(row).chain(kept)),
    )?;
    Ok(())
}

/// Delete the written values of the stored `rows`.
pub fn forget(
    database: &StoreSql,
    rows: &crate::merge::write_commit::StoredRows<'_>,
) -> Result<(), DbError> {
    use crate::merge::write_commit::StoredRows;
    match rows {
        StoredRows::InAudience(audience) => database.execute(
            "DELETE FROM _coven_written_values WHERE row_id IN (SELECT id FROM _coven_rows WHERE audience=?1)",
            [audience],
        ),
        StoredRows::Row(row) => database.execute(
            "DELETE FROM _coven_written_values WHERE row_id IN (SELECT id FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3)",
            params![row.table, row.key, &row.audience],
        ),
        StoredRows::InTable(name) => database.execute(
            "DELETE FROM _coven_written_values WHERE row_id IN (SELECT id FROM _coven_rows WHERE table_name=?1)",
            [name],
        ),
        StoredRows::Generation(id) => {
            database.execute("DELETE FROM _coven_written_values WHERE row_id=?1", [id])
        }
    }?;
    Ok(())
}

/// Delete the written values of column `id`, which a migration dropped.
pub fn forget_column(database: &StoreSql, id: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_written_values WHERE column_id=?1", [id])?;
    Ok(())
}

/// The written values of column `old` move to column `new`.
pub fn move_column(database: &StoreSql, old: i64, new: i64) -> Result<(), DbError> {
    database.execute(
        "UPDATE _coven_written_values SET column_id=?2 WHERE column_id=?1",
        params![old, new],
    )?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_written_values
           SELECT column_id,row_id,'written value' FROM _coven_cells WHERE column_id<=1024;",
    )
    .unwrap();
}

/// The start of the statement that clears a row's written values, as a
/// profile of the statements a write ran shows it.
#[cfg(any(test, feature = "test-utils"))]
pub const CLEARED: &str = "DELETE FROM _coven_written_values";

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "written_values.rs",
            "DELETE FROM _coven_written_values WHERE column_id=?1"
            | "UPDATE _coven_written_values SET column_id=?2 WHERE column_id=?1",
            "_coven_written_values",
        ) => Some("once per migration: move/drop a column's written values"),
        _ => None,
    }
}
