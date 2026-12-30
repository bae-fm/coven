//! Reapply eligible original queue records once over counted state.

use crate::slots::download_stage::Judging;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::write::WriteHeader;
use coven_merge::{Audience, RowId, WriteId};
use std::collections::{BTreeMap, BTreeSet};

/// Which queued writes fold again after a slot (§6.2).
pub enum Refold<'a> {
    /// Every one: the slot changed how every queued write applies, or
    /// replaced the state beneath them all, and every kept row was put back.
    Whole,
    /// Only those that change a row the slot reached.
    Reached(&'a Reach),
}

/// Stage the writes still queued, and the published state they sit on.
pub fn stage(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    refold: Refold<'_>,
) -> Result<(), DbError> {
    coven_database_domains::sending::upload::each_plaintext(db, |header, parts| {
        if let Refold::Reached(reach) = &refold {
            if !reach.reaches(header.header.position) {
                return Ok(());
            }
        }
        if !folded(db, &header.header)? {
            return Ok(());
        }
        let mut opened = Vec::new();
        for (part, mut bytes) in parts {
            if coven_database_base::reload_gate::reloading(db, &part.audience)? {
                continue;
            }
            let audience = part.audience.clone();
            let ignored = crate::slots::download_stage::ignored(db, &header.header, &audience)?;
            coven_format::write_stream::visit_part::<DbError>(
                part,
                |chunk| {
                    let bytes =
                        bytes.next().expect("queued plaintext contains the counted part")?;
                    chunk.copy_from_slice(&bytes);
                    Ok(())
                },
                |frame| crate::slots::download_stage::frame(db, &header.header, ignored, frame),
            )?;
            opened.push(audience);
        }
        let dismissed =
            coven_database_domains::sending::upload::dismissed(db, header.header.position)?;
        let rows = rows(db, call, schema, &header.header, dismissed)?;
        coven_database_domains::history::published::capture_rows(
            db,
            call,
            &coven_database_domains::merge::merge_store::MergeStore::from_staged(
                db,
                call,
                &schema.schema,
            ),
            &rows.present,
        )?;
        coven_database_domains::history::published::capture_dropped(db, &rows.dropped)?;
        crate::slots::download_stage::stage(
            db,
            call,
            schema,
            &header.header,
            &opened,
            None,
            &crate::slots::interpretation::Replayed::default(),
            |audience| Ok(!coven_database_base::reload_gate::reloading(db, audience)?),
        )?;
        coven_database_domains::staging::staged_rows::release(db, &header.header)
    })
}

/// Whether the overlay folds the queued write `header` heads: one that
/// landed is counted already, and a replaced device's never applies (§19.3).
/// A device that its own removal, or its member's, stopped keeps its queued
/// writes, which it never sends, as it keeps every write it commits after
/// (§14.1), so the app's rows still hold each of them (§6.3).
pub fn folded(db: &StoreSql, header: &WriteHeader) -> Result<bool, DbError> {
    if coven_database_base::write_metadata::landed(db, header.position)? {
        return Ok(false);
    }
    let replaced: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_devices WHERE device=?1 AND state='replaced')",
        [header.position.device],
        |r| r.get(0),
    )?;
    Ok(!replaced)
}

/// The rows one write changes, by whether a synced table has their name.
pub struct WriteRows {
    /// Rows of the synced tables.
    pub(crate) present: Vec<RowId>,
    /// Rows under names a migration took from the synced tables, whose losses
    /// the write changes.
    pub(crate) dropped: Vec<RowId>,
}

/// The rows the write `header` changes (Lean `QueueFold.Write.rows`): its
/// staged records' rows, or those of this device's queued write, both under
/// the names it wrote them, where its frozen losses are filed, and under the
/// current schema's names, where it merges; the rows its dismissals name,
/// `dismissed`; and the rows whose losses a captured migration write puts or
/// replaces, those of a row it doesn't change or whose table it dropped among
/// them.
pub fn rows(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    dismissed: Vec<RowId>,
) -> Result<WriteRows, DbError> {
    let current = coven_database_base::transaction_constants::schema_version(db, call)?;
    let mut changed: BTreeSet<RowId> = db
        .query(
            &format!(
                "SELECT table_name,key,audience FROM {records} WHERE write_id=?1",
                records = coven_database_domains::staging::staged_rows::records_table(header)
            ),
            [coven_format::merge_fields::encode_write_id(&header.position)?],
            coven_database_base::row_queries::read_identity,
        )?
        .into_iter()
        .collect();
    // This device's own write can land with a part it can't open any more, of
    // a circle deleted since: the queue folded its rows all the same.
    changed.extend(coven_database_domains::sending::upload::changed(db, header.position)?);
    let mut rows = Vec::new();
    for row in changed {
        if let Some(table) = coven_database_base::source_names::table(
            db,
            header.schema_version,
            &row.table,
            current,
        )? {
            if table != row.table {
                rows.push(RowId { table, ..row.clone() });
            }
        }
        rows.push(row);
    }
    rows.extend(dismissed);
    rows.extend(crate::migrations::captured_changes::loss_rows(db, header)?);
    let (present, dropped) = rows.into_iter().partition(|row| schema.syncs(&row.table));
    Ok(WriteRows { present, dropped })
}

/// The rows a slot of writes reaches beside the queue: those its writes
/// change, closed over the queue, so that a queued write changing one of
/// them adds all of its rows (Lean `QueueFold.Closed`). Each of the slot's
/// writes puts back the kept rows it newly reaches before it merges, and the
/// overlay folds again only the queued writes that reach them
/// (`refold_reached`). A row no write of the slot reaches keeps the queue's
/// fold it holds.
pub struct Reach {
    rows: BTreeSet<RowId>,
    /// The audiences waiting for a reload or a rebuild, whose rows stay as they
    /// are.
    waiting: BTreeSet<Audience>,
    /// The rows put back so far, whose table syncs.
    restored: BTreeSet<RowId>,
    /// The queue, read once a write of the slot changes a row.
    queue: Option<Queue>,
}

/// The queued writes the overlay folds, and the rows each changes.
pub struct Queue {
    /// Each folded queued write and its rows, in queue order.
    writes: Vec<(WriteId, Vec<RowId>)>,
    /// For each row, the indexes of the queued writes changing it.
    changing: BTreeMap<RowId, Vec<usize>>,
    /// The queued writes the slot has reached.
    reached: BTreeSet<WriteId>,
}

impl Queue {
    /// The queued writes, staged.
    pub fn read(
        db: &StoreSql,
        call: &StoreCall<'_>,
        schema: &WriteSchema,
    ) -> Result<Self, DbError> {
        let mut writes: Vec<(WriteId, Vec<RowId>)> = Vec::new();
        coven_database_domains::sending::upload::each_plaintext(db, |header, _| {
            if !folded(db, &header.header)? {
                return Ok(());
            }
            let dismissed =
                coven_database_domains::sending::upload::dismissed(db, header.header.position)?;
            let rows = rows(db, call, schema, &header.header, dismissed)?;
            writes.push((
                header.header.position,
                rows.present.into_iter().chain(rows.dropped).collect(),
            ));
            Ok(())
        })?;
        let mut changing = BTreeMap::<RowId, Vec<usize>>::new();
        for (index, (_, rows)) in writes.iter().enumerate() {
            for row in rows {
                changing.entry(row.clone()).or_default().push(index);
            }
        }
        Ok(Self { writes, changing, reached: BTreeSet::new() })
    }
}

impl Reach {
    /// A slot that has reached no row yet, beside the audiences `waiting` for a
    /// reload or a rebuild.
    pub fn new(waiting: BTreeSet<Audience>) -> Self {
        Self { rows: BTreeSet::new(), waiting, restored: BTreeSet::new(), queue: None }
    }

    /// Whether the slot reached a row the queued write `write` changes.
    pub fn reaches(&self, write: WriteId) -> bool {
        self.queue.as_ref().is_some_and(|queue| queue.reached.contains(&write))
    }

    /// The rows put back, whose table syncs.
    pub fn restored(&self) -> &BTreeSet<RowId> {
        &self.restored
    }
}

/// Before the slot's write `header` merges, `reach` the rows it changes,
/// with `dismissed` those its dismissals name, close them over the
/// queue, and put back the kept rows among those newly reached. A row an
/// earlier write of the slot changed is reached already, so every row
/// put back holds the counted state from before the slot.
pub fn put_back(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    reach: &mut Reach,
    dismissed: Vec<RowId>,
) -> Result<(), DbError> {
    let rows = rows(db, call, schema, header, dismissed)?;
    let mut pending: Vec<RowId> = rows
        .present
        .into_iter()
        .chain(rows.dropped)
        .filter(|row| !reach.waiting.contains(&row.audience) && reach.rows.insert(row.clone()))
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let queue = match &mut reach.queue {
        Some(queue) => queue,
        None => reach.queue.insert(Queue::read(db, call, schema)?),
    };
    let mut reached = pending.clone();
    while let Some(row) = pending.pop() {
        for &index in queue.changing.get(&row).into_iter().flatten() {
            let (write, rows) = &queue.writes[index];
            if queue.reached.insert(*write) {
                for row in rows {
                    if !reach.waiting.contains(&row.audience) && reach.rows.insert(row.clone()) {
                        reached.push(row.clone());
                        pending.push(row.clone());
                    }
                }
            }
        }
    }
    reach.restored.extend(coven_database_domains::history::published::restore_rows(
        db,
        call,
        schema,
        &reached,
        header.position,
    )?);
    Ok(())
}

/// After an applied slot, fold the queued writes `refold` names over the
/// counted state again, keeping aside the counted state of only the rows
/// they write: `stage` keeps each queued write's rows before it changes them
/// (§6.2). The rows its removals reach keep their counted records, since
/// folding the queue changes only their app rows, which materializing
/// derives again from the records whenever a slot reaches them. The counted
/// state is counted first only where the slot and the rows put back reach,
/// `touched`; every other row holds it already. Once the queue is empty,
/// every row still kept is put back into `touched`: no write of the slot
/// reached it, so what it kept is the counted state.
pub fn overlay(
    db: &StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    touched: &mut BTreeSet<RowId>,
    refold: Refold<'_>,
    judging: Judging,
) -> Result<(), DbError> {
    if coven_database_domains::sending::upload::waiting(db)? {
        let mut reached = touched.clone();
        reached.extend(coven_database_domains::staging::staged_rows::staged_rows(db)?);
        crate::slots::download_stage::count(
            db,
            call,
            before,
            before_call,
            schema,
            reached,
            judging,
        )?;
        stage(db, call, schema, refold)
    } else {
        let waiting = coven_database_base::reload_gate::reloading_audiences(db)?;
        touched.extend(coven_database_domains::history::published::restore(
            db, call, schema, &waiting,
        )?);
        Ok(())
    }
}
