//! The changes a migration ends by dropping a table or a column: each one
//! that is current in no row any more stops with it, in this device's own
//! state (§18.5). One the queue alone kept from being current stops as the
//! write that replaced it lands. A run keeps the counted state of every row of
//! a table before it changes the table (`published::before_migrating`), so
//! that state names them all.
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::counter;
use coven_database_base::write_rows::AppView;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::forget_records;
use coven_database_domains::merge::merge_store::MergeStore;
use coven_format::value::Value;
use coven_merge::{RowId, RowState, WriteId};
use sqlive::rusqlite::params;

/// Begin to list the changes the run may end, by the row each is at under the
/// schema the run started from.
pub fn begin(db: &StoreSql) -> Result<(), DbError> {
    Ok(db.batch(
        "CREATE TEMP TABLE _coven_migration_dropped(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,device BLOB NOT NULL,number BLOB NOT NULL,PRIMARY KEY(table_name,key,audience,device,number)) WITHOUT ROWID",
    )?)
}

/// The run left `after`, or nothing, of a row whose counted state was `before`:
/// list the changes current in it no more.
pub fn kept(
    db: &StoreSql,
    before: &RowState<Value>,
    after: Option<&RowState<Value>>,
) -> Result<(), DbError> {
    let after = after.map(forget_records::current).unwrap_or_default();
    let row = before.row();
    for write in forget_records::current(before).difference(&after) {
        db.execute(
            "INSERT INTO temp._coven_migration_dropped(table_name,key,audience,device,number) VALUES(?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
            params![
                row.table,
                row.key,
                &row.audience,
                write.device,
                write.number.to_be_bytes().as_slice()
            ],
        )?;
    }
    Ok(())
}

/// End each listed change that landed and is current no more in the counted
/// state the run left, whose names are `names` applied to those of version
/// `started`. A change still queued ends, if it does, as it lands.
pub fn finish(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    names: &MigrationMatch,
    started: u32,
) -> Result<(), DbError> {
    db.for_each::<_, DbError>(
        "SELECT table_name,key,audience,device,number FROM temp._coven_migration_dropped",
        [],
        |r| {
            let old = coven_database_base::row_queries::read_identity(r)?;
            let write = WriteId { device: r.get(3)?, number: counter(r.get(4)?)? };
            if !coven_database_base::write_metadata::landed(db, write)? {
                return Ok(());
            }
            if let Some(table) = names.tables.get(&old.table) {
                let row = RowId { table: table.clone(), ..old.clone() };
                let visible = AppView::after(db, schema);
                let store = MergeStore::new(db, call, &visible);
                let state =
                    coven_database_domains::history::published::counted_state(db, &store, &row)?;
                if forget_records::current(&state).contains(&write) {
                    return Ok(());
                }
            }
            forget_records::stop_in_own_state(db, call, write, &old, started)
        },
    )?;
    Ok(db.batch("DROP TABLE temp._coven_migration_dropped")?)
}

/// The full scans these statements' plans may contain, each with its reason,
/// as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(
    file: &str,
    template: &str,
    _sql: &str,
    _relation: &str,
) -> Option<&'static str> {
    (file == "dropped_sources.rs" && template.contains("temp._coven_migration_dropped"))
        .then_some("a breaking migration looks once at every change of a table or column it drops")
}
