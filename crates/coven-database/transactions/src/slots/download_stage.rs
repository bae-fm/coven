//! Stage a write's merged values in SQLite before changing app-visible rows.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{decoded, encoded};
use coven_database_base::write_rows::AppView;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::past_changes::End;
use coven_database_domains::merge::merge_store::MergeStore;
use coven_database_domains::staging::staged_rows::{put_values, records_table};
use coven_format::{
    dismissal::WriteFrame,
    merge_fields,
    write::{OriginalRow, PartRecord, WriteHeader, WritePart, WriteRecord},
};
use coven_merge::{Audience, RowId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// Whether a boundary ignores the part of `audience` in the write `header`
/// heads, so its changes stay as evidence and are never checked or merged
/// (§18.6).
pub fn ignored(
    database: &StoreSql,
    header: &WriteHeader,
    audience: &Audience,
) -> Result<bool, DbError> {
    Ok(crate::slots::write_boundary::WriteBoundary::ignore(
        &crate::slots::write_boundary::WriteBoundary::judging(database)?,
        header,
        audience,
        coven_database_base::sequence::write_slot(database, header.position)?,
    ))
}

/// Stage one streamed frame: its original record, or a dismissal for after the
/// write's rows. Nothing is checked or merges until the whole write is
/// staged, since a foreign-key action and its causes can be anywhere in it
/// (§9.6), and a check of its sources reads the rows as they are before it.
pub fn frame(
    database: &StoreSql,
    header: &WriteHeader,
    ignored: bool,
    frame: WriteFrame,
) -> Result<(), DbError> {
    let record = match &frame {
        WriteFrame::Change(row) => PartRecord::Change(row),
        WriteFrame::Execution(execution) => PartRecord::Execution(execution),
        WriteFrame::Dismissal(dismissal) => {
            if ignored {
                return Ok(());
            }
            coven_database_domains::apply::dismissal::validate_past(database, header, dismissal)?;
            database.execute(
                "INSERT INTO temp._coven_download_dismissals(record) VALUES(?1)",
                [encoded(dismissal.encode())?],
            )?;
            return Ok(());
        }
    };
    coven_database_domains::staging::staged_rows::stage_record(database, header, record)
}

/// Check what the staged records of `opened` say their write built on, against
/// the rows as they are before it (§9.5). A boundary's ignored part isn't
/// checked (§19.4).
fn validate(
    database: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    opened: &[Audience],
) -> Result<(), DbError> {
    for audience in opened {
        if ignored(database, header, audience)? {
            continue;
        }
        database.for_each::<_, DbError>(
            &format!(
                "SELECT record FROM {records} WHERE write_id=?1 AND audience=?2 ORDER BY table_name,key",
                records = records_table(header)
            ),
            params![merge_fields::encode_write_id(&header.position)?, audience],
            |r| {
                let record = OriginalRow::decode(&r.get::<_, Vec<u8>>(0)?)?;
                coven_database_domains::history::write_sources::validate(
                    database,
                    call,
                    header,
                    record.record(),
                )
            },
        )?;
    }
    Ok(())
}

/// Judge the whole streamed write, then stage each opened part's admitted
/// changes one record at a time, as they were staged. This device's migration
/// write has no parts in its slot: its changes come from its own records, in
/// each audience whose own state they made that `selected` admits, since a
/// reload replays its slots only into the audiences it loads (§18.4).
///
/// `replayed` is how a rebuild reads the write. A migration write's captured
/// lost values are recorded in the audiences that `losses_in` admits.
///
/// Each accepted change that then holds nothing of its row gets an entry
/// (§9.5), ending where a write landing in `slot` ends one, or, for a queued
/// write folded over the landed rows, which has no slot, as the queue's.
pub fn stage(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    opened: &[Audience],
    slot: Option<coven_merge::Slot>,
    replayed: &crate::slots::interpretation::Replayed,
    selected: impl Fn(&Audience) -> Result<bool, DbError>,
    losses_in: impl Fn(&Audience) -> bool,
) -> Result<(), DbError> {
    validate(database, call, header, opened)?;
    if let Some(slot) = slot {
        for audience in opened {
            coven_database_domains::history::changed_rows::landed(
                database, header, audience, slot,
            )?;
        }
    }
    let mut captured = Vec::new();
    for audience in crate::migrations::captured_changes::audiences(database, call, header)? {
        if selected(&audience)? {
            captured.push(audience);
        }
    }
    let audiences: Vec<_> = opened
        .iter()
        .chain(captured.iter())
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let opened = &audiences;
    let interpreter = crate::slots::interpretation::Interpreter::new(
        database, call, schema, header, opened, replayed,
    )?;
    let write = merge_fields::encode_write_id(&header.position)?;
    let own = call.local_device() == Some(header.position.device)
        && header.disposition != coven_format::write::WriteDisposition::Migration;
    for audience in opened {
        let end = match slot {
            Some(slot) => End::Landed(coven_database_domains::history::forget_records::landing(
                database, audience, slot,
            )?),
            None => End::Queued(header.position.number),
        };
        let leaves = slot.is_some()
            && coven_database_domains::history::authorship::keeps_leaves(
                database,
                header.position,
                audience,
            )?;
        // One record at a time, past the last: admitting it updates its row.
        // Before the first, the last is below every record, since no table's
        // name is empty. The row value alone bounds the read, so SQLite seeks
        // past the records already done.
        let mut last = (String::new(), Vec::<u8>::new());
        let next = format!(
            "SELECT table_name,key,record FROM {records} WHERE write_id=?1 AND audience=?2
             AND (table_name,key)>(?3,?4) ORDER BY table_name,key LIMIT 1",
            records = records_table(header)
        );
        while let Some((table, key, bytes)) = database
            .query(&next, params![write, audience, last.0, last.1], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?, r.get::<_, Vec<u8>>(2)?))
            })?
            .pop()
        {
            last = (table, key);
            let mut part = WritePart {
                audience: audience.clone(),
                rows: Vec::new(),
                executions: Vec::new(),
                dismissals: Vec::new(),
            };
            let mut accepted = None;
            match OriginalRow::decode(&bytes)? {
                OriginalRow::Change(row) => {
                    if interpreter.accepts(&row.row)? {
                        accepted = Some(row.clone());
                    }
                    // No verdict is given on a table that a migration
                    // stopped, so what a migration saw of it stands.
                    if own && !interpreter.unjudged(&row.row)? {
                        coven_database_domains::history::own_states::judged(
                            database,
                            header.position.number,
                            &row.row,
                            accepted.is_some(),
                        )?;
                    }
                    part.rows.push(row);
                }
                OriginalRow::Execution(execution) => part.executions.push(execution),
            }
            // The leaves that prove who made a cell or a listed creation stay;
            // the others go (format.md D7.5).
            let settle = |row: &RowId| {
                if !leaves {
                    return Ok(());
                }
                let listed =
                    coven_database_domains::store::ownership::lists(database, call, header, row)?;
                coven_database_domains::history::authorship::settle(
                    database,
                    header.position,
                    row,
                    accepted.is_some(),
                    listed,
                )
            };
            let changed = part.rows.first().map(|change| change.row.clone());
            let Some(part) = interpreter.part(part)? else {
                changed.iter().try_for_each(settle)?;
                continue;
            };
            let record = WriteRecord { header: header.clone(), parts: vec![part] };
            let store = MergeStore::from_staged(database, call, &schema.schema).at(replayed.place);
            let updates = store.apply(&record)?;
            if slot.is_some() {
                for (row, update) in &updates {
                    coven_database_domains::history::forget_entries::changed(
                        database,
                        &store.row(row)?.state,
                        &update.state,
                    )?;
                }
            }
            coven_database_domains::merge::write_commit::commit(
                database, call, schema, &record, &accepted, &store, &updates, end,
            )?;
            changed.iter().try_for_each(settle)?;
            for (row, update) in updates {
                put_values(database, &row, &update.state)?;
            }
        }
    }
    crate::migrations::captured_changes::losses(database, call, schema, header, losses_in)?;
    let dismissals = database.query(
        "SELECT record FROM temp._coven_download_dismissals ORDER BY id",
        [],
        |r| decoded(coven_format::dismissal::Dismissal::decode(&r.get::<_, Vec<u8>>(0)?)),
    )?;
    let mut parts = BTreeMap::<Audience, WritePart>::new();
    for dismissal in dismissals {
        if let Some(slot) = slot {
            coven_database_domains::history::changed_rows::dismissed(
                database,
                &dismissal.row,
                slot,
            )?;
        }
        parts
            .entry(dismissal.row.audience.clone())
            .or_insert_with(|| WritePart {
                audience: dismissal.row.audience.clone(),
                rows: Vec::new(),
                executions: Vec::new(),
                dismissals: Vec::new(),
            })
            .dismissals
            .push(dismissal);
    }
    // Rows whose lost values another device dismissed keep only what still
    // protects their files, once the transaction's rows show; a file left
    // with no reference waits for this device's own write to delete its
    // record (§17.2).
    let removed = coven_database_domains::apply::dismissal::apply(
        database,
        call,
        &WriteRecord { header: header.clone(), parts: parts.into_values().collect() },
    )?;
    for key in removed.rows {
        coven_database_domains::staging::staged_rows::note_lost(database, &key)?;
    }
    database.execute("DELETE FROM temp._coven_download_dismissals", [])?;
    Ok(())
}

/// How the removal rules reach the rows below the ones a transaction changed.
#[derive(Clone, Copy)]
pub enum Judging {
    /// The stored records hold the committed state's removals, as a slot finds
    /// them: a changed row reaches another only through what that row reads of
    /// it (§8.4, proofs/merge.md B9).
    Changed,
    /// A reload replaced stored records, so each changed row is judged with
    /// every row below it.
    All,
}

impl Judging {
    /// `rows`, as the touched and the updated rows `coven_merge::recompute`
    /// takes.
    fn split(self, rows: BTreeSet<RowId>) -> (BTreeSet<RowId>, BTreeSet<RowId>) {
        match self {
            Self::Changed => (BTreeSet::new(), rows),
            Self::All => (rows, BTreeSet::new()),
        }
    }
}

/// Run `read` with the committed state's removal view and app rows, which a
/// transaction's removals are compared against.
fn against_committed<T>(
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    read: impl FnOnce(
        &coven_database_domains::history::removal_view::DatabaseRemovalView<'_>,
        &AppView<'_>,
    ) -> Result<T, DbError>,
) -> Result<T, DbError> {
    let app = AppView::after(before, schema).without_row_cache();
    let store = MergeStore::from_schema(before, before_call, &schema.schema).with_recent_rows();
    let empty = BTreeMap::new();
    let deleted = coven_database_domains::store::store_state_tables::deleted_circles(before)?;
    let view = coven_database_domains::history::removal_view::DatabaseRemovalView::new(
        before,
        before_call,
        &store,
        schema,
        &app,
        &empty,
        &deleted,
        None,
    )?;
    read(&view, &app)
}

/// Install app rows once after the counted and queued folds of a slot have
/// completed.
pub fn materialize(
    database: &StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    deleted: &BTreeMap<coven_foundation::id_source::CircleId, coven_merge::Slot>,
    touched: BTreeSet<RowId>,
    files: &crate::local::file_write::FileWrite<'_>,
) -> Result<(), DbError> {
    let region =
        rules(database, call, before, before_call, schema, deleted, touched, Judging::Changed)?;
    files.retain_rows(
        region
            .into_iter()
            .map(|row| (row.table, row.key))
            .chain(coven_database_domains::staging::staged_rows::lost_keys(database)?)
            .collect(),
        &coven_database_domains::merge::file_protection::Merged::new(),
        BTreeSet::new(),
    )?;
    finish(database)
}

/// Run the removal rules over the rows the `touched` and the staged rows reach,
/// in both the committed state and this transaction's, as `judging` says, and
/// materialize the app rows of that region. Returns the region.
pub fn rules(
    database: &StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    deleted: &BTreeMap<coven_foundation::id_source::CircleId, coven_merge::Slot>,
    mut touched: BTreeSet<RowId>,
    judging: Judging,
) -> Result<BTreeSet<RowId>, DbError> {
    touched.extend(database.query("SELECT table_name,key,audience FROM temp._coven_download_rows ORDER BY table_name,key,audience",[],coven_database_base::row_queries::read_identity)?);
    against_committed(before, before_call, schema, |old, prior| {
        let current = MergeStore::from_staged(database, call, &schema.schema).with_recent_rows();
        let (touched, updated) = judging.split(touched);
        coven_database_domains::apply::write_apply::WriteApply::new(
            database, call, schema, &current, prior, prior, deleted,
        )
        .replace(old, touched, updated)
    })
}

/// Empty the staging once the transaction's rows are materialized.
pub fn finish(database: &StoreSql) -> Result<(), DbError> {
    Ok(database.batch(
        "DELETE FROM temp._coven_download_rows; DELETE FROM temp._coven_download_dismissals; DELETE FROM temp._coven_download_lost; DELETE FROM temp._coven_download_replaced",
    )?)
}

/// The counted projection's losses must be captured before the local overlay.
/// A removal rule can carry the region to a row no write of the slot reached,
/// which still holds the queue's fold, so what this records for it can be
/// neither the counted nor the final outcome. Every row of the region is
/// staged, so materializing works each one out again under the state the
/// queue leaves (§6.2). `rows` reach others as `judging` says, compared
/// against the committed state.
pub fn count(
    database: &StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    rows: BTreeSet<RowId>,
    judging: Judging,
) -> Result<(), DbError> {
    against_committed(before, before_call, schema, |old, _| {
        let app = AppView::after(database, schema).without_row_cache();
        let store = MergeStore::from_staged(database, call, &schema.schema).with_recent_rows();
        let empty = BTreeMap::new();
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(database)?;
        let view = coven_database_domains::history::removal_view::DatabaseRemovalView::new(
            database, call, &store, schema, &app, &empty, &deleted, None,
        )?;
        old.prime(rows.iter().cloned())?;
        view.prime(rows.iter().cloned())?;
        let (touched, updated) = judging.split(rows);
        let result = coven_merge::recompute(old, &view, touched, updated)
            .map_err(|e| e.into_db_error(None))?;
        store.retain_materialization_values(&result.region)?;
        coven_database_domains::apply::removal::record(
            database,
            call,
            &view,
            &result,
            &BTreeMap::new(),
        )
    })
}
