//! A write's merge records in statements across its rows: the generations,
//! cells and references `persist` stores, each a multi-row statement for a
//! chunk.
use crate::merge::write_commit::StoredGeneration;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_merge::{Cell, Parent, RowId, RowState, WriteId};
use sqlive::rusqlite::params;
use std::collections::BTreeMap;

/// A generation of a row to store.
pub struct Generation<'a> {
    /// The row.
    pub row: &'a RowId,
    /// The generation's number.
    pub generation: u64,
    /// The ordinal of the write that started it.
    pub writer: i64,
    /// The set of the columns that this write set, for the row's current
    /// generation when it is present ([`column_set`]).
    pub columns: Option<i64>,
}

/// Store the generations `stores` names, in one statement for each chunk.
/// Returns each one's [`StoredGeneration`]: fresh when inserted, and
/// otherwise found stored and given the new writer.
pub fn store_generations<'a>(
    database: &StoreSql,
    stores: &[Generation<'a>],
) -> Result<BTreeMap<(&'a RowId, u64), StoredGeneration>, DbError> {
    let mut stored = BTreeMap::new();
    for chunk in stores.chunks(GENERATION_CHUNK) {
        let values = vec!["(?,?,?,?,?,?)"; chunk.len()].join(",");
        let parameters = chunk.iter().flat_map(|store| {
            [
                sqlive::rusqlite::types::Value::Text(store.row.table.clone()),
                sqlive::rusqlite::types::Value::Blob(store.row.key.clone()),
                sqlive::rusqlite::types::Value::from(&store.row.audience),
                sqlive::rusqlite::types::Value::Blob(store.generation.to_be_bytes().to_vec()),
                sqlive::rusqlite::types::Value::Integer(store.writer),
                sqlive::rusqlite::types::Value::from(store.columns),
            ]
        });
        let inserted: Vec<(RowId, Vec<u8>, i64)> = database.query(
            &format!("INSERT INTO _coven_rows(table_name,key,audience,generation,write_id,columns_id) VALUES{values} ON CONFLICT(table_name,key,audience,generation) DO NOTHING RETURNING table_name,key,audience,generation,id"),
            sqlive::rusqlite::params_from_iter(parameters),
            |r| Ok((coven_database_base::row_queries::read_identity(r)?, r.get(3)?, r.get(4)?)),
        )?;
        let inserted: BTreeMap<(RowId, Vec<u8>), i64> =
            inserted.into_iter().map(|(row, generation, id)| ((row, generation), id)).collect();
        for Generation { row, generation, writer, columns } in chunk {
            let id = match inserted.get(&((*row).clone(), generation.to_be_bytes().to_vec())) {
                Some(id) => StoredGeneration { ordinal: *id, fresh: true },
                None => StoredGeneration {
                    ordinal: database.query_row("UPDATE _coven_rows SET write_id=?5,columns_id=?6 WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4 RETURNING id",params![row.table,row.key,&row.audience,generation.to_be_bytes().as_slice(),writer,columns],|r| r.get(0))?,
                    fresh: false,
                },
            };
            stored.insert((*row, *generation), id);
        }
    }
    Ok(stored)
}

/// The references the rows' cells now hold, each a row id, a column id, a
/// foreign key id and the parent generation named, as one upsert statement for
/// each chunk. Each statement is the one-row upsert for every row of its
/// chunk, in the order the rows were visited.
pub fn store_references(
    database: &StoreSql,
    references: &[(i64, i64, i64, &Parent)],
) -> Result<(), DbError> {
    for chunk in references.chunks(REFERENCE_CHUNK) {
        let values = vec!["(?,?,?,?,?,?,?)"; chunk.len()].join(",");
        let parameters = chunk.iter().flat_map(|(row, column, key, parent)| {
            [
                sqlive::rusqlite::types::Value::Integer(*row),
                sqlive::rusqlite::types::Value::Integer(*column),
                sqlive::rusqlite::types::Value::Integer(*key),
                sqlive::rusqlite::types::Value::Text(parent.row.table.clone()),
                sqlive::rusqlite::types::Value::Blob(parent.row.key.clone()),
                sqlive::rusqlite::types::Value::from(&parent.row.audience),
                sqlive::rusqlite::types::Value::Blob(parent.generation.to_be_bytes().to_vec()),
            ]
        });
        database.execute(
            &format!("INSERT INTO _coven_references(row_id,column_id,foreign_key_id,parent_table,parent_key,parent_audience,parent_generation) VALUES{values} ON CONFLICT(row_id,column_id,foreign_key_id) DO UPDATE SET parent_table=excluded.parent_table,parent_key=excluded.parent_key,parent_audience=excluded.parent_audience,parent_generation=excluded.parent_generation"),
            sqlive::rusqlite::params_from_iter(parameters),
        )?;
    }
    Ok(())
}

/// How many references one `store_references` statement upserts.
pub const REFERENCE_CHUNK: usize = 1000;

/// How many generations one `store_generations` statement inserts.
pub const GENERATION_CHUNK: usize = 500;

/// The cells a write stores beside its rows' generations: each cell that
/// another write than its generation's set.
#[derive(Default)]
pub struct StoredCells {
    /// The id of each set of columns looked up so far, by its columns in order.
    sets: BTreeMap<Vec<i64>, i64>,
    /// The rows whose cells are all stored again.
    replaced: Vec<i64>,
    /// Each cell to store: a column id, a row id and the write's ordinal.
    others: Vec<(i64, i64, i64)>,
}

/// The set of the columns that the write of `state`'s current generation
/// set, or none when it set none.
pub fn set_of(
    cells: &mut StoredCells,
    database: &StoreSql,
    call: &StoreCall<'_>,
    state: &RowState<Value>,
) -> Result<Option<i64>, DbError> {
    let writer = state.generations()[&state.generation()];
    let mut columns = Vec::new();
    for (name, _) in state.cells().iter().filter(|(_, cell)| cell.write == writer) {
        columns.push(coven_database_base::transaction_constants::column_id(
            database,
            call,
            &state.row().table,
            name,
        )?);
    }
    if columns.is_empty() {
        return Ok(None);
    }
    columns.sort_unstable();
    if let Some(id) = cells.sets.get(&columns) {
        return Ok(Some(*id));
    }
    let id = column_set(database, &columns)?;
    cells.sets.insert(columns, id);
    Ok(Some(id))
}

/// Take the cells of `new`, the present row stored as `stored`, over those
/// of `old`. `set_stored` says whether this write stored the generation,
/// and with it the set.
pub fn take_row(
    cells: &mut StoredCells,
    database: &StoreSql,
    call: &StoreCall<'_>,
    stored: StoredGeneration,
    set_stored: bool,
    old: &RowState<Value>,
    new: &RowState<Value>,
    ordinal: &impl Fn(WriteId) -> Result<i64, DbError>,
) -> Result<(), DbError> {
    let writer = new.generations()[&new.generation()];
    let changed = |name: &String, cell: &Cell<Value>| {
        old.cells().get(name).map(|cell| cell.write) != Some(cell.write)
    };
    if set_stored && !stored.fresh {
        cells.replaced.push(stored.ordinal);
    }
    for (name, cell) in new.cells() {
        // An entry goes before the set, so the set stays while another
        // write sets a cell.
        if !set_stored && !changed(name, cell) {
            continue;
        }
        if cell.write == writer {
            if set_stored {
                continue;
            }
            return Err(DbError::Invariant {
                what: "a write sets its cells of a row in the update that starts the generation",
            });
        }
        let column = coven_database_base::transaction_constants::column_id(
            database,
            call,
            &new.row().table,
            name,
        )?;
        cells.others.push((column, stored.ordinal, ordinal(cell.write)?));
    }
    Ok(())
}

/// Store `cells`, in one statement for each chunk. SQLite takes up to 32,766
/// parameters a statement.
pub fn store_cells(database: &StoreSql, cells: StoredCells) -> Result<(), DbError> {
    for row in cells.replaced {
        database.execute("DELETE FROM _coven_cells WHERE row_id=?1", [row])?;
    }
    for chunk in cells.others.chunks(10_000) {
        let values = vec!["(?,?,?)"; chunk.len()].join(",");
        database.execute(
            &format!("INSERT INTO _coven_cells(column_id,row_id,write_id) VALUES{values} ON CONFLICT(column_id,row_id) DO UPDATE SET write_id=excluded.write_id"),
            sqlive::rusqlite::params_from_iter(chunk.iter().flat_map(|(column, row, write)| [*column, *row, *write])),
        )?;
    }
    Ok(())
}

/// Column `id`, which a migration dropped, leaves each set. A generation whose
/// set has no other column names none, so that a later set can take the id.
pub fn forget_set_column(database: &StoreSql, id: i64) -> Result<(), DbError> {
    let emptied: Vec<i64> = database.query(
        "SELECT s.id FROM _coven_column_sets AS s WHERE s.column_id=?1
         AND NOT EXISTS(SELECT 1 FROM _coven_column_sets AS o WHERE o.id=s.id AND o.column_id<>?1)",
        [id],
        |r| r.get(0),
    )?;
    for set in emptied {
        database.execute("UPDATE _coven_rows SET columns_id=NULL WHERE columns_id=?1", [set])?;
    }
    database.execute("DELETE FROM _coven_column_sets WHERE column_id=?1", [id])?;
    Ok(())
}

/// The id of the set of `columns`, which are in order: the stored set with
/// these columns, or a new one.
pub fn column_set(database: &StoreSql, columns: &[i64]) -> Result<i64, DbError> {
    let listed = columns.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
    let stored = database
        .query(
            "SELECT s.id FROM _coven_column_sets AS s WHERE s.column_id=?1
             AND (SELECT group_concat(m.column_id,',' ORDER BY m.column_id) FROM _coven_column_sets AS m WHERE m.id=s.id)=?2 LIMIT 1",
            params![columns[0], listed],
            |r| r.get(0),
        )?
        .pop();
    if let Some(id) = stored {
        return Ok(id);
    }
    let id: i64 =
        database
            .query_row("SELECT coalesce(max(id),0)+1 FROM _coven_column_sets", [], |r| r.get(0))?;
    for column in columns {
        database.execute(
            "INSERT INTO _coven_column_sets(id,column_id) VALUES(?1,?2)",
            params![id, column],
        )?;
    }
    Ok(id)
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("write_commit_store.rs", "INSERT INTO _coven_rows(table_name,key,audience,generation,write_id,columns_id) VALUES{values} ON CONFLICT(table_name,key,audience,generation) DO NOTHING RETURNING table_name,key,audience,generation,id", "2-ROW") => Some("a write's rows are the statement's own values"),
("write_commit_store.rs", "INSERT INTO _coven_cells(column_id,row_id,write_id) VALUES{values} ON CONFLICT(column_id,row_id) DO UPDATE SET write_id=excluded.write_id", "2-ROW") =>
    Some("a row's cells are the statement's own values"),
("write_commit_store.rs", "INSERT INTO _coven_references(row_id,column_id,foreign_key_id,parent_table,parent_key,parent_audience,parent_generation) VALUES{values} ON CONFLICT(row_id,column_id,foreign_key_id) DO UPDATE SET parent_table=excluded.parent_table,parent_key=excluded.parent_key,parent_audience=excluded.parent_audience,parent_generation=excluded.parent_generation", "2-ROW") =>
    Some("a write's references are the statement's own values"),
        ("write_commit_store.rs", "UPDATE _coven_rows SET columns_id=NULL WHERE columns_id=?1", "_coven_rows") =>
            Some("once per migration: a set loses its last column"),
        _ => None,
    }
}

/// The start of the statement that stores merge cells, as a profile shows it.
#[cfg(any(test, feature = "test-utils"))]
pub const STORES_CELLS: &str = "INSERT INTO _coven_cells";

/// The start of the statement that stores merge rows.
#[cfg(any(test, feature = "test-utils"))]
pub const STORES_ROWS: &str = "INSERT INTO _coven_rows";

/// The start of the statement that stores merge references.
#[cfg(any(test, feature = "test-utils"))]
pub const STORES_REFERENCES: &str = "INSERT INTO _coven_references";

#[cfg(test)]
#[path = "write_commit_store_tests.rs"]
mod tests;
