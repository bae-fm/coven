//! Replace one audience's records inside the loading transaction.

use coven_database_base::internal_schema::RULES_REMOVED_SQL;
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_merge::{Audience, RowState};
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// Delete the audience's merge records before its snapshot's are written,
/// keeping in `_coven_install_before` which of its rows there were and
/// which the app showed: at an odd generation, with no rules loss; and in
/// `_coven_download_lost` the keys whose lost values it deletes, whose
/// protection the install brings up to date once its rows are in. Whatever
/// state this device had of the audience ends (§18.5).
pub fn begin(database: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    database.execute(
        &format!(
            "INSERT INTO temp._coven_install_before(table_name,key,audience,shown)
             SELECT r.table_name,r.key,r.audience,
               instr('13579BDF',substr(hex(max(r.generation)),16,1))>0 AND NOT {RULES_REMOVED_SQL}
             FROM _coven_rows r WHERE r.audience=?1 GROUP BY r.table_name,r.key,r.audience"
        ),
        [&audience],
    )?;
    database.execute(
        "INSERT INTO temp._coven_download_lost(table_name,key)
         SELECT DISTINCT table_name,key FROM _coven_lost WHERE audience=?1 ON CONFLICT DO NOTHING",
        [&audience],
    )?;
    crate::merge::write_commit::forget(
        database,
        &crate::merge::write_commit::StoredRows::InAudience(audience),
    )?;
    crate::merge::loss_record::forget_audience(database, audience)?;
    crate::history::own_states::end(database, audience)?;
    crate::history::past_changes::forget_audience(database, audience)?;
    crate::history::changed_rows::forget_audience(database, audience)?;
    crate::history::authorship::forget_audience(database, audience)?;
    // What this device's migration writes changed there goes too: the loaded
    // state has those changes, or no history does.
    coven_database_base::migration_records::forget_audience(database, audience)?;
    // The deleted merge rows and lost values no longer name their writes.
    crate::history::forget_entries::look_again_all(database)
}

/// Create the temporary tables a snapshot is read from.
pub fn create_tables(database: &StoreSql) -> Result<(), DbError> {
    database.batch("CREATE TEMP TABLE _coven_snapshot_columns(table_name TEXT NOT NULL,column_name TEXT NOT NULL,PRIMARY KEY(table_name,column_name)) WITHOUT ROWID;")?;
    crate::history::snapshot_metadata::create_table(database)
}

/// Validate a live loss against the merged row, then store the common record.
/// The rows that the removal rules took out for the snapshot's author aren't
/// stored: this device's rules work out which rows go (§16.5).
pub fn loss(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    loss: coven_format::loss::Loss,
    metadata: &crate::history::snapshot_metadata::SnapshotMetadata<'_>,
    cached: &mut Option<RowState<coven_format::value::Value>>,
) -> Result<(), DbError> {
    use coven_format::loss::{LossCause, LossValues};
    if !loss.frozen {
        // Loss records are ordered by row; keep only this row's immutable state.
        if cached.as_ref().is_none_or(|state| state.row() != &loss.row) {
            let audiences = BTreeSet::from([loss.row.audience.clone()]);
            let store = crate::merge::merge_store::MergeStore::from_snapshot(
                database,
                call,
                &schema.schema,
                &audiences,
            );
            *cached = Some(store.row_without_losses(&loss.row)?.state);
        }
        let state = cached.as_ref().expect("loaded the loss's row");
        match (&loss.values, &loss.cause) {
            (LossValues::Cell { column, cell }, LossCause::Write(write)) => {
                schema.row_column(
                    schema.row_table(&loss.row)?,
                    &loss.row.audience,
                    column,
                    &cell.value,
                )?;
                let declared: bool = database.query_row("SELECT EXISTS(SELECT 1 FROM temp._coven_snapshot_columns WHERE table_name=?1 AND column_name=?2)",params![loss.row.table,column],|r| r.get(0))?;
                if !declared {
                    return Err(invalid("lost cell has no column record"));
                }
                state
                    .validate_loss(
                        &coven_merge::LostKey { column: column.clone(), write: cell.write },
                        &coven_merge::LostValue {
                            incarnation: loss.generation,
                            value: cell.value.clone(),
                            replaced_by: *write,
                        },
                        metadata,
                    )
                    .map_err(coven_database_base::write_metadata::MetadataFailure::snapshot)?;
            }
            (LossValues::Row(cells), LossCause::Rules(_))
                if state.present()
                    && state.generation() == loss.generation
                    && state.cells() == cells => {}
            _ => return Err(invalid("active loss disagrees with merge state")),
        }
        if matches!(loss.cause, LossCause::Rules(_)) {
            return Ok(());
        }
    }
    crate::merge::file_protection::keep_loss(database, call, schema, &loss)
}

/// Drop them.
pub fn drop_tables(database: &StoreSql) -> Result<(), DbError> {
    Ok(database
        .batch("DROP TABLE temp._coven_snapshot_writes; DROP TABLE temp._coven_snapshot_columns")?)
}
