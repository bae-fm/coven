//! The loader's checks of one record of a snapshot, and the rows it becomes in
//! its staging's tables (§16.2). They read no database, so several threads run
//! them on the records of one batch.

use super::tables::{Beside, StagedRows, StagedTables};
use coven_database_base::snapshot_error::invalid;
use coven_database_base::write_encoding::{encoded, sql_value};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata;
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_format::{
    merge_fields,
    snapshot::SnapshotRecord,
    snapshot_rows::{MergeRow, PastChange},
    value::Value,
};
use coven_merge::WriteId;
use sqlive::rusqlite::types::{Null, ToSqlOutput};
use sqlive::rusqlite::{params, ToSql};
use std::collections::BTreeSet;

/// What the checks of a staging's records read beside the record.
pub(super) struct RecordChecks<'a> {
    pub(super) schema: &'a WriteSchema,
    pub(super) layout: &'a SnapshotLayout,
    /// The columns the snapshot names, whose records come before its rows.
    pub(super) columns: &'a BTreeSet<(String, String)>,
}

/// A record the loader's checks accept, or the error refusing it.
type Checked = Result<(), DbError>;

impl RecordChecks<'_> {
    fn beside(&self, table: Beside) -> usize {
        StagedTables::beside(self.layout, table)
    }

    /// Add the rows of `record` to `rows`. `frame` is its frame, and `position`
    /// its place in the body, counted from 1. Failing to encode it fails the
    /// batch; a record the loader refuses is the inner error, which refuses the
    /// whole body.
    pub(super) fn record(
        &self,
        record: &SnapshotRecord,
        frame: &[u8],
        position: i64,
        rows: &mut StagedRows,
    ) -> Result<Checked, DbError> {
        match record {
            SnapshotRecord::Write(write) => {
                let values = snapshot_metadata::stored(write)?;
                let values: Vec<&dyn ToSql> = values.iter().map(|value| value as _).collect();
                rows.add(self.beside(Beside::Writes), &values)?;
            }
            SnapshotRecord::Column(column) => {
                rows.add(self.beside(Beside::Columns), params![column.table, column.column])?;
            }
            SnapshotRecord::Listed(row) => {
                rows.add(self.beside(Beside::Listed), params![row.table, row.key])?;
            }
            SnapshotRecord::Merge(row) => return self.merged(row, rows),
            SnapshotRecord::PastChange(past) => self.past_change(past, position, rows)?,
            SnapshotRecord::Creation(creation) => {
                if let Err(refused) = self.schema.row_table(&creation.row) {
                    return Ok(Err(refused));
                }
                rows.add(
                    self.beside(Beside::Creations),
                    params![
                        creation.row.table,
                        creation.row.key,
                        encoded(merge_fields::encode_write_id(&creation.write))?,
                        coven_database_domains::store::ownership::stored_creator(
                            &creation.row,
                            creation.write,
                            &creation.creator,
                        )?
                    ],
                )?;
            }
            SnapshotRecord::Loss(loss) => {
                rows.add(
                    self.beside(Beside::Losses),
                    params![loss.row.table, loss.row.key, position, frame],
                )?;
            }
            SnapshotRecord::Evidence(_)
            | SnapshotRecord::Admin(_)
            | SnapshotRecord::KeyCopy(_)
            | SnapshotRecord::Announcement(_)
            | SnapshotRecord::Claim(_)
            | SnapshotRecord::Migration(_) => {
                rows.add(
                    self.beside(Beside::Records),
                    params![record.section() as i64, position, frame],
                )?;
            }
        }
        Ok(Ok(()))
    }

    /// A merge row's checks, then its generations, cells and parents.
    fn merged(&self, merged: &MergeRow, rows: &mut StagedRows) -> Result<Checked, DbError> {
        if let Err(refused) = self.check_merged(merged) {
            return Ok(Err(refused));
        }
        let state = &merged.state;
        let row = state.row();
        let at = self.layout.position(&row.table);
        let layout = &self.layout.tables[at];
        let generation = state.generation();
        let writer = state.generations()[&generation];
        let bytes = |bytes: &[u8]| ToSqlOutput::Owned(bytes.to_vec().into());
        let mut values = vec![ToSqlOutput::from(Null); layout.width()];
        values[TableLayout::KEY] = row.key.as_slice().into();
        values[TableLayout::PRESENT] = state.present().into();
        values[TableLayout::GENERATION] = bytes(&generation.to_be_bytes());
        values[TableLayout::DEVICE] = bytes(&writer.device.0.to_be_bytes());
        values[TableLayout::NUMBER] = bytes(&writer.number.to_be_bytes());
        for (j, name) in layout.columns.iter().enumerate() {
            if let Some(cell) = state.cells().get(name) {
                values[layout.value_at(j)] = ToSqlOutput::Owned(sql_value(&cell.value.value));
                values[layout.setter_at(j)] = bytes(&cell.write.device.0.to_be_bytes());
                values[layout.setter_at(j) + 1] = bytes(&cell.write.number.to_be_bytes());
            }
        }
        put_parents(layout, &mut values, |j| {
            state.cells().get(&layout.columns[j]).map(|cell| &cell.value)
        });
        values.remove(TableLayout::AUDIENCE);
        let values: Vec<&dyn ToSql> = values.iter().map(|value| value as _).collect();
        rows.add(at, &values)?;
        for (earlier, write) in state.generations() {
            if *earlier == generation {
                continue;
            }
            rows.add(
                self.beside(Beside::Generations),
                params![
                    row.table,
                    row.key,
                    earlier.to_be_bytes().as_slice(),
                    write.device,
                    write.number.to_be_bytes().as_slice()
                ],
            )?;
        }
        Ok(Ok(()))
    }

    /// An entry of a past change, or of one reference of it.
    fn past_change(
        &self,
        past: &PastChange,
        position: i64,
        rows: &mut StagedRows,
    ) -> Result<(), DbError> {
        let WriteId { device, number } = past.change.write;
        let row = &past.change.row;
        let reference = past
            .reference
            .as_ref()
            .map(|lost| {
                Ok::<_, DbError>((
                    encoded(merge_fields::encode_foreign_key(&lost.foreign_key))?,
                    encoded(merge_fields::encode_reference(&lost.written))?,
                ))
            })
            .transpose()?;
        let (foreign_key, written) = reference.unzip();
        rows.add(
            self.beside(Beside::Past),
            params![
                row.table,
                row.key,
                position,
                device,
                number.to_be_bytes().as_slice(),
                past.reference.as_ref().map_or("", |lost| lost.column.as_str()),
                foreign_key.unwrap_or_default(),
                coven_database_domains::history::forget_records::stop_bytes(past.ended),
                past.reference.as_ref().map(|lost| lost.incarnation.to_be_bytes().to_vec()),
                written
            ],
        )
    }

    /// The loader's checks of a merge row on its own.
    fn check_merged(&self, merged: &MergeRow) -> Result<(), DbError> {
        let state = &merged.state;
        let row = state.row();
        let table = self.schema.row_columns(
            row,
            state.present(),
            state.cells().iter().map(|(name, cell)| (name, &cell.value)),
        )?;
        for foreign in &table.foreign_keys {
            let mut setters = foreign.columns.iter().filter_map(|column| {
                state.cells().get(coven_database_base::write_rows::column_name(table, column))
            });
            if let Some(first) = setters.next() {
                if setters.any(|cell| cell.write != first.write) {
                    return Err(invalid("multi-column reference setters disagree"));
                }
            }
        }
        if state.generations().is_empty() {
            return Err(invalid("merge row has no generations"));
        }
        for name in state.cells().keys() {
            if !self.columns.contains(&(row.table.clone(), name.clone())) {
                return Err(invalid("merge cell has no column record"));
            }
        }
        Ok(())
    }
}

/// Stage the parents each column's value carries, by reference pair.
fn put_parents<'a>(
    layout: &TableLayout,
    values: &mut [ToSqlOutput<'a>],
    column: impl Fn(usize) -> Option<&'a coven_merge::ColumnValue<Value>>,
) {
    for (q, (j, key)) in layout.pairs.iter().enumerate() {
        let at = layout.parent_at(q);
        if let Some(parent) = column(*j).and_then(|value| value.parents.get(key)) {
            values[at] = parent.row.key.as_slice().into();
            values[at + 1] = ToSqlOutput::Owned((&parent.row.audience).into());
            values[at + 2] = ToSqlOutput::Owned(parent.generation.to_be_bytes().to_vec().into());
        }
    }
}
