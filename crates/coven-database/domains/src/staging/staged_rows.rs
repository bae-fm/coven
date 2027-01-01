//! The temporary tables where a transaction's incoming rows and whole records
//! wait before they show: a slot's merged values and received records, and
//! the rows of a snapshot being installed.

use crate::staging::snapshot_layout::TableLayout;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{encoded, sql_value, value};
use coven_database_base::write_rows::{AppKey, AppValues};
use coven_database_base::DbError;
use coven_format::{
    merge_fields,
    write::{PartRecord, WriteDisposition, WriteHeader},
};
use coven_merge::{Audience, RowId};
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;

/// The staging of one transaction's merged values: the rows its writes
/// staged one at a time, and the audiences a reload replaces whole, whose
/// other rows are in the snapshot's install tables; and the keys whose
/// lost values it changed ([`note_lost`]). The tables stay on
/// the writer's connection, empty between transactions: creating or dropping
/// a temporary table expires every statement prepared on the connection, so
/// SQLite would parse and plan each again in every slot. A transaction that
/// rolls back takes its staged rows with it, and the tables too if it made
/// them.
pub fn begin(database: &StoreSql) -> Result<(), DbError> {
    database.batch("CREATE TEMP TABLE IF NOT EXISTS _coven_download_rows(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,columns BLOB,PRIMARY KEY(table_name,key,audience)) WITHOUT ROWID;
        CREATE TEMP TABLE IF NOT EXISTS _coven_download_dismissals(id INTEGER PRIMARY KEY,record BLOB NOT NULL);
        CREATE TEMP TABLE IF NOT EXISTS _coven_download_lost(table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(table_name,key)) WITHOUT ROWID;
        CREATE TEMP TABLE IF NOT EXISTS _coven_download_replaced(audience TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
        CREATE TEMP TABLE IF NOT EXISTS _coven_received_records(write_id BLOB NOT NULL,audience TEXT NOT NULL,table_name TEXT NOT NULL,key BLOB NOT NULL,record BLOB NOT NULL,PRIMARY KEY(write_id,audience,table_name,key)) WITHOUT ROWID;")?;
    let staged: bool = database.query_row(
        "SELECT EXISTS(SELECT 1 FROM temp._coven_download_rows)
             OR EXISTS(SELECT 1 FROM temp._coven_download_dismissals)
             OR EXISTS(SELECT 1 FROM temp._coven_download_lost)
             OR EXISTS(SELECT 1 FROM temp._coven_download_replaced)
             OR EXISTS(SELECT 1 FROM temp._coven_received_records)",
        [],
        |r| r.get(0),
    )?;
    if staged {
        return Err(DbError::Invariant {
            what: "a transaction's staging begins with no rows another left",
        });
    }
    Ok(())
}

/// The transaction took a lost value of the row `key` away, so what the row
/// protects (§17.10) is brought up to date once the transaction's rows show:
/// until then the app's table can lack a row that the merge records have.
pub fn note_lost(database: &StoreSql, key: &AppKey) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO temp._coven_download_lost(table_name,key) VALUES(?1,?2) ON CONFLICT DO NOTHING",
        params![key.0, key.1],
    )?;
    Ok(())
}

/// The keys whose lost values the transaction took away.
pub fn lost_keys(database: &StoreSql) -> Result<Vec<AppKey>, DbError> {
    Ok(database.query("SELECT table_name,key FROM temp._coven_download_lost", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?)
}

/// The reload replaces `audience` with the snapshot it installed: the rows
/// no write stages are read from the install tables until it commits.
pub fn replace(database: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO temp._coven_download_replaced(audience) VALUES(?1) ON CONFLICT DO NOTHING",
        [audience],
    )?;
    Ok(())
}

/// Whether a reload replaces `audience` with the snapshot it installed.
pub fn replaced(database: &StoreSql, audience: &Audience) -> Result<bool, DbError> {
    Ok(database.query_row(
        "SELECT EXISTS(SELECT 1 FROM temp._coven_download_replaced WHERE audience=?1)",
        [audience],
        |r| r.get(0),
    )?)
}

/// A present row's staged values: those a write staged for it, else those
/// of the snapshot that replaces its audience, else none staged.
pub(crate) fn values(
    database: &StoreSql,
    schema: &coven_database_base::schema::Schema,
    row: &RowId,
) -> Result<Option<coven_database_base::write_rows::AppValues>, DbError> {
    let audience = &row.audience;
    let (bytes, replaced): (Option<Vec<u8>>, bool) = database.query_row(
        "SELECT (SELECT columns FROM temp._coven_download_rows WHERE table_name=?1 AND key=?2 AND audience=?3),
                EXISTS(SELECT 1 FROM temp._coven_download_replaced WHERE audience=?3)",
        params![row.table, row.key, audience],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    match bytes {
        Some(bytes) => Ok(Some(
            merge_fields::decode_columns(&bytes)?
                .into_iter()
                .map(|(name, value)| (name, value.value))
                .collect(),
        )),
        None if replaced => installed_values(database, schema, row).map(Some),
        None => Ok(None),
    }
}

/// Stage one received record until its write is judged and applied. No copy of
/// it stays after.
pub fn stage_record(
    database: &StoreSql,
    header: &WriteHeader,
    record: PartRecord<'_>,
) -> Result<(), DbError> {
    let row = record.row();
    database.execute(
        "INSERT INTO temp._coven_received_records(write_id,audience,table_name,key,record) VALUES(?1,?2,?3,?4,?5)",
        params![
            merge_fields::encode_write_id(&header.position)?,
            &row.audience,
            row.table,
            row.key,
            record.encode()?
        ],
    )?;
    Ok(())
}

/// Release a received write's staged records once it is applied or consumed.
pub fn release(database: &StoreSql, header: &WriteHeader) -> Result<(), DbError> {
    database.execute(
        "DELETE FROM temp._coven_received_records WHERE write_id=?1",
        [merge_fields::encode_write_id(&header.position)?],
    )?;
    Ok(())
}

/// Where a write's whole records are while it is judged and applied: a
/// received write's in this slot's staging, and this device's migration
/// write's in its own table, since its marker carries none (§18.4).
pub fn records_table(header: &WriteHeader) -> &'static str {
    match header.disposition {
        WriteDisposition::Apply => "temp._coven_received_records",
        WriteDisposition::Migration => "_coven_migration_records",
    }
}

/// Stage the values `state` gives the row `row`.
pub fn put_values(
    database: &StoreSql,
    row: &RowId,
    state: &coven_merge::RowState<coven_format::value::Value>,
) -> Result<(), DbError> {
    database.execute(
        "DELETE FROM temp._coven_download_rows WHERE table_name=?1 AND key=?2 AND audience=?3",
        params![row.table, row.key, &row.audience],
    )?;
    retain_values(database, row, state)
}

/// Keep raw values before app materialization can replace or cascade them.
/// Already staged rows retain the result produced by their merge frame.
pub fn retain_values(
    database: &StoreSql,
    row: &RowId,
    state: &coven_merge::RowState<coven_format::value::Value>,
) -> Result<(), DbError> {
    let columns = if state.present() {
        Some(encoded(merge_fields::encode_columns(
            &state.cells().iter().map(|(name, cell)| (name.clone(), cell.value.clone())).collect(),
        ))?)
    } else {
        None
    };
    database.execute("INSERT INTO temp._coven_download_rows(table_name,key,audience,columns) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",params![row.table,row.key,&row.audience,columns])?;
    Ok(())
}

/// The rows staged so far in this transaction.
pub fn staged_rows(database: &StoreSql) -> Result<Vec<RowId>, DbError> {
    Ok(database.query(
        "SELECT table_name,key,audience FROM temp._coven_download_rows",
        [],
        coven_database_base::row_queries::read_identity,
    )?)
}

/// The merged values of an installed row: each value its cells give.
pub fn installed_values(
    db: &StoreSql,
    schema: &coven_database_base::schema::Schema,
    row: &RowId,
) -> Result<AppValues, DbError> {
    let table = &schema.tables[&row.table.to_ascii_lowercase()];
    let layout = TableLayout::new(schema, table);
    let of_row = format!("{}=?1 AND {}=?2", layout.column("key"), layout.column("audience"));
    merged_values(db, &layout, &layout.installed(), &of_row, params![row.key, &row.audience])
}

/// The merged values of the row of `rows` that `of_row` and its `parameters`
/// name: each value its cells give. `rows` has the columns of `layout`.
pub fn merged_values(
    db: &StoreSql,
    layout: &TableLayout,
    rows: &str,
    of_row: &str,
    parameters: impl sqlive::rusqlite::Params,
) -> Result<AppValues, DbError> {
    let mut select = Vec::new();
    for j in 0..layout.columns.len() {
        select.push(layout.value(j));
        select.push(layout.setter_device(j));
    }
    Ok(db.query_row(
        &format!("SELECT {} FROM {rows} WHERE {of_row}", select.join(",")),
        parameters,
        |r| {
            let mut values = AppValues::new();
            for (j, name) in layout.columns.iter().enumerate() {
                if r.get_ref(1 + 2 * j)? != sqlive::rusqlite::types::ValueRef::Null {
                    values.insert(name.clone(), value(r.get_ref(2 * j)?)?);
                }
            }
            Ok(values)
        },
    )?)
}

/// The installed rows of `audience` holding `value` for the unique
/// constraint `unique`, as SQLite reads their merged values.
pub fn claim_holders(
    db: &StoreSql,
    schema: &coven_database_base::schema::Schema,
    table: &coven_database_base::schema::TableSchema,
    unique: &coven_database_base::removal_schema::UniqueSql,
    audience: &Audience,
    value: &[coven_format::value::Value],
) -> Result<Vec<RowId>, DbError> {
    let layout = TableLayout::new(schema, table);
    let condition = layout
        .claimed(unique)
        .iter()
        .enumerate()
        .map(|(n, expression)| format!("{expression}=?{}", n + 2))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut parameters = vec![sqlive::rusqlite::types::Value::from(audience)];
    parameters.extend(value.iter().map(sql_value));
    Ok(db.query(
        &format!(
            "SELECT {} FROM {} AS {} WHERE {}=?1 AND {}=1 AND {condition}",
            layout.column("key"),
            layout.installed(),
            identifier(&table.name),
            layout.column("audience"),
            layout.column("present"),
        ),
        params_from_iter(parameters),
        |r| Ok(RowId { table: table.name.clone(), key: r.get(0)?, audience: audience.clone() }),
    )?)
}
