//! One batch of a snapshot's body, decoded and checked on several threads and
//! written by the thread that has the staging's connection (§16.2, §21.2).
//!
//! The batch is cut into frames, and the frames into runs. The threads read the
//! records of the runs, the connection's thread reads the metadata of the
//! writes that they name, and the threads check the records against it and
//! turn them into rows. The connection's thread takes the runs in the order of
//! the body, so what it writes and the first fault it finds depend on the
//! body alone.

use super::records::RecordChecks;
use super::tables::{
    judge_filed, write_row, Beside, FiledRows, Inserts, StagedRow, StagedRows, StagedTables,
    TableDigests,
};
use super::{check_header, unlisted, StagingState};
use coven_database_base::snapshot_error::SnapshotError;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::{ReadWrites, SnapshotMetadata};
use coven_database_domains::staging::snapshot_layout::{staged_table_name, SnapshotLayout};
use coven_format::admin::SnapshotFileId;
use coven_format::snapshot::{section, ReadFrame, SnapshotDecoder, SnapshotRun};
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::caught_sync;
use coven_merge::WriteId;
use sqlive::rusqlite::params;
use sqlive::rusqlite::types::ValueRef;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{mpsc, Mutex};

/// The bytes of a run's frames, but for a longer frame, which is a run of its
/// own. A run is the work a thread takes at a time: long enough that taking it
/// costs little beside doing it, and a small part of a batch.
const RUN_BYTES: usize = 32 * 1024;

/// The most threads that decode at a time. Writing a batch's rows takes the one
/// connection longer than four threads take to decode them, so more threads end
/// no batch sooner, and each holds memory and competes for the allocator.
const MOST_THREADS: usize = 4;

/// Which snapshot a batch is of, and where and how it is staged.
pub(super) struct Staging<'a> {
    pub(super) schema: &'a WriteSchema,
    pub(super) expected: &'a SnapshotFileId,
    /// The staging's number.
    pub(super) id: i64,
    /// How many cores the computer has, for the threads that decode and check.
    pub(super) cores: NonZeroUsize,
}

/// Stage the records whose frames `bytes` completes. When this fails, the
/// staging can only be discarded.
pub(super) fn stage(
    db: &StoreSql,
    staging: &Staging<'_>,
    state: &mut StagingState,
    bytes: &[u8],
) -> Result<(), DbError> {
    let mut unchecked = state.decoder.header().is_none();
    let mut cut = state.decoder.cut(bytes).map_err(SnapshotError::Format)?;
    let Some(decoder) = state.decoder.after_header() else {
        return cut.refused.map_or(Ok(()), |refused| Err(SnapshotError::Format(refused).into()));
    };
    let filed_before = state.filed.clone();
    // The checks of the other records read the applied writes and the
    // columns, so those are staged first.
    let first = decoder.left_before(section::LISTED).min(cut.frames.len() as u64);
    let others = cut.frames.split_off(first as usize);
    for frames in [cut.frames, others] {
        let mut columns = Vec::new();
        let mut writing = Writing {
            staging,
            db,
            decoder,
            layout: &state.layout,
            inserts: &state.inserts,
            digests: &mut state.digests,
            filed: &mut state.filed,
            records: &mut state.records,
            refusal: &mut state.refusal,
            unlisted: &mut state.unlisted,
            #[cfg(any(test, feature = "test-utils"))]
            damage_record: &mut state.damage_record,
            unchecked: &mut unchecked,
            columns: &mut columns,
        };
        writing.frames(&state.columns, &frames)?;
        state.columns.extend(columns);
    }
    if let Some(refused) = cut.refused {
        return Err(SnapshotError::Format(refused).into());
    }
    if unchecked {
        check_header(staging.schema, staging.expected, decoder.header())?;
    }
    judge_filed(
        db,
        staging.schema,
        &state.layout,
        staging.id,
        &filed_before,
        &state.filed,
        &mut state.digests,
    )
}

/// Frames that follow each other, which one thread decodes at a time.
struct Run<'f> {
    decoded: SnapshotRun,
    /// How many frames of the same call come before them.
    before: usize,
    frames: &'f [Cow<'f, [u8]>],
}

/// A run whose frames' fields are read.
struct ReadRun<'f> {
    run: Run<'f>,
    /// The frames before the first that can't be read.
    read: Vec<ReadFrame<'f>>,
    fault: Option<DbError>,
    /// The writes whose timestamps and slots the checks read, and those that
    /// they only ask whether they landed.
    timed: BTreeSet<WriteId>,
    landed: BTreeSet<WriteId>,
}

impl<'f> Run<'f> {
    /// Cut `frames` into runs that go on from `decoder`.
    fn cut(decoder: &SnapshotDecoder, frames: &'f [Cow<'f, [u8]>]) -> Vec<Self> {
        let mut runs = Vec::new();
        let (mut before, mut bytes) = (0, 0);
        for (at, frame) in frames.iter().enumerate() {
            if at > before && bytes + frame.len() > RUN_BYTES {
                runs.push((before, at));
                (before, bytes) = (at, 0);
            }
            bytes += frame.len();
        }
        if before < frames.len() {
            runs.push((before, frames.len()));
        }
        runs.into_iter()
            .map(|(before, end)| Self {
                decoded: decoder.run_after(before as u64),
                before,
                frames: &frames[before..end],
            })
            .collect()
    }

    fn read(self) -> ReadRun<'f> {
        let mut run = ReadRun {
            read: Vec::with_capacity(self.frames.len()),
            run: self,
            fault: None,
            timed: BTreeSet::new(),
            landed: BTreeSet::new(),
        };
        for frame in run.run.frames {
            match ReadFrame::new(frame) {
                Ok(frame) => {
                    let (timed, landed) = frame.writes();
                    run.timed.extend(timed);
                    run.landed.extend(landed);
                    run.read.push(frame);
                }
                Err(fault) => {
                    run.fault = Some(SnapshotError::Format(fault).into());
                    break;
                }
            }
        }
        run
    }
}

/// A run whose records are checked, as rows for the staging's tables.
struct CheckedRun {
    decoded: SnapshotRun,
    records: i64,
    /// The rows of its records before the first that the loader refuses.
    rows: StagedRows,
    /// The columns that its records name.
    columns: Vec<(String, String)>,
    /// The first record that the loader refuses, by its section. The ones
    /// after it are still decoded, so a damaged body is refused for that.
    refusal: Option<(usize, DbError)>,
    /// Why the frame after its records can't be decoded or checked, if it has
    /// one.
    fault: Option<DbError>,
}

impl ReadRun<'_> {
    /// Check the records, which come after `staged` others. `checks` are the
    /// loader's, or none once it refused a record.
    fn check(
        self,
        writes: &ReadWrites,
        checks: Option<&RecordChecks<'_>>,
        staged: i64,
    ) -> CheckedRun {
        let Run { decoded, before, frames } = self.run;
        let mut run = CheckedRun {
            decoded,
            records: 0,
            rows: StagedRows::default(),
            columns: Vec::new(),
            refusal: None,
            fault: None,
        };
        for (at, frame) in self.read.into_iter().enumerate() {
            let record = match run.decoded.frame(frame, writes) {
                Ok(Some(record)) => record,
                Ok(None) => continue,
                Err(fault) => {
                    run.fault = Some(MetadataFailure::snapshot(fault));
                    return run;
                }
            };
            run.records += 1;
            let Some(checks) = checks.filter(|_| run.refusal.is_none()) else { continue };
            let position = staged + (before + at) as i64 + 1;
            match checks.record(&record, &frames[at], position, &mut run.rows) {
                Ok(Ok(())) => {}
                Ok(Err(refused)) => run.refusal = Some((record.section(), refused)),
                Err(fault) => {
                    run.fault = Some(fault);
                    return run;
                }
            }
            if let coven_format::snapshot::SnapshotRecord::Column(column) = record {
                run.columns.push((column.table, column.column));
            }
        }
        run.fault = self.fault;
        run
    }
}

/// What the connection's thread changes as it takes runs: the staging's state
/// but for the columns, which the other threads read.
struct Writing<'a> {
    staging: &'a Staging<'a>,
    db: &'a StoreSql,
    decoder: &'a mut SnapshotDecoder,
    layout: &'a SnapshotLayout,
    inserts: &'a Inserts,
    digests: &'a mut TableDigests,
    filed: &'a mut [FiledRows],
    records: &'a mut i64,
    refusal: &'a mut Option<(usize, DbError)>,
    unlisted: &'a mut bool,
    #[cfg(any(test, feature = "test-utils"))]
    damage_record: &'a mut bool,
    /// Whether this batch has the header, and no record after it was taken.
    unchecked: &'a mut bool,
    /// The columns that the frames name.
    columns: &'a mut Vec<(String, String)>,
}

impl Writing<'_> {
    /// Stage the records of `frames`, against the `named` columns.
    fn frames(
        &mut self,
        named: &BTreeSet<(String, String)>,
        frames: &[Cow<'_, [u8]>],
    ) -> Result<(), DbError> {
        let cores = self.staging.cores;
        let mut read = Vec::new();
        let (mut timed, mut landed) = (BTreeSet::new(), BTreeSet::new());
        in_order(cores, Run::cut(self.decoder, frames), Run::read, |mut run| {
            timed.append(&mut run.timed);
            landed.append(&mut run.landed);
            read.push(run);
            Ok(())
        })?;
        let writes =
            SnapshotMetadata::staged(self.db, self.staging.id).read_ahead(timed, landed)?;
        let checks =
            RecordChecks { schema: self.staging.schema, layout: self.layout, columns: named };
        let checks = self.refusal.is_none().then_some(&checks);
        let staged = *self.records;
        in_order(cores, read, |run| run.check(&writes, checks, staged), |run| self.take(run))
    }

    /// Write the rows of the next run, then fail with the first fault of the
    /// body in it, if it has one. So a full disk at a record is reported before
    /// a fault that comes later in the body.
    fn take(&mut self, run: CheckedRun) -> Result<(), DbError> {
        self.decoder.append(run.decoded).map_err(SnapshotError::Format)?;
        if run.records > 0 && std::mem::take(self.unchecked) {
            check_header(self.staging.schema, self.staging.expected, self.decoder.header())?;
        }
        *self.records += run.records;
        // Once a record is refused, the body is.
        if self.refusal.is_none() {
            run.rows.iter().try_for_each(|row| self.write(row))?;
            self.check_listed(&run.rows)?;
            self.columns.extend(run.columns);
            *self.refusal = run.refusal;
        }
        run.fault.map_or(Ok(()), Err)
    }

    fn write(&mut self, row: StagedRow<'_>) -> Result<(), DbError> {
        #[cfg(any(test, feature = "test-utils"))]
        if row.table == StagedTables::beside(self.layout, Beside::Records)
            && std::mem::take(self.damage_record)
        {
            let cut = super::damage::cut_record(row)?;
            return cut.iter().try_for_each(|row| self.write(row));
        }
        write_row(self.db, self.inserts, self.filed, row)?;
        self.digests.add(row);
        Ok(())
    }

    /// Look for rows that the snapshot doesn't list among those that `rows`
    /// are records of (D7.1). A loss of one fails the batch. Finishing the
    /// staging reports any other, after the checks that come before it.
    fn check_listed(&mut self, rows: &StagedRows) -> Result<(), DbError> {
        let named: Vec<_> = rows.iter().filter_map(|row| Named::of(self.layout, row)).collect();
        for records in named.chunk_by(|a, b| a.records == b.records) {
            if self.lists(records)? {
                continue;
            }
            if records[0].records == Records::Losses {
                return Err(unlisted());
            }
            *self.unlisted = true;
        }
        Ok(())
    }

    /// Whether the snapshot lists the row of each of `records`, which are in
    /// the list's order: one walk of the list from the first to the last.
    fn lists(&self, records: &[Named<'_>]) -> Result<bool, DbError> {
        let (Some(first), Some(last)) = (records.first(), records.last()) else {
            return Ok(true);
        };
        let mut records = records.iter().peekable();
        let mut lists = true;
        self.db.for_each(
            &format!(
                "SELECT table_name,key FROM {}
                 WHERE (table_name,key)>=(?1,?2) AND (table_name,key)<=(?3,?4)
                 ORDER BY table_name,key",
                staged_table_name(self.staging.id, "listed")
            ),
            params![first.row.0, first.row.1, last.row.0, last.row.1],
            |row| {
                let listed = (
                    row.get_ref(0)?.as_str().map_err(sqlive::rusqlite::Error::from)?,
                    row.get_ref(1)?.as_blob().map_err(sqlive::rusqlite::Error::from)?,
                );
                while let Some(record) = records.next_if(|record| record.row <= listed) {
                    lists &= record.row == listed;
                }
                Ok::<_, DbError>(())
            },
        )?;
        Ok(lists && records.next().is_none())
    }
}

/// The records that each are of a row the snapshot must list.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Records {
    Rows,
    Losses,
    Past,
    Creations,
}

/// The row that a staged record is of.
struct Named<'a> {
    records: Records,
    /// Its table's name and its key.
    row: (&'a str, &'a [u8]),
}

impl<'a> Named<'a> {
    /// The row of `row`, unless its record needs no listed one, or is a merge
    /// row's earlier generation, whose row is named beside it.
    fn of(layout: &'a SnapshotLayout, row: StagedRow<'a>) -> Option<Self> {
        let mut values = row.values();
        let beside = |table| row.table == StagedTables::beside(layout, table);
        let (records, table) = match layout.tables.get(row.table) {
            Some(table) => (Records::Rows, table.table.as_str()),
            None => {
                let records = if beside(Beside::Losses) {
                    Records::Losses
                } else if beside(Beside::Past) {
                    Records::Past
                } else if beside(Beside::Creations) {
                    Records::Creations
                } else {
                    return None;
                };
                let Some(ValueRef::Text(table)) = values.next() else {
                    unreachable!("a record of a row names its table first")
                };
                (records, std::str::from_utf8(table).expect("a table's name was a string"))
            }
        };
        let Some(ValueRef::Blob(key)) = values.next() else {
            unreachable!("a record of a row has the row's key")
        };
        Some(Self { records, row: (table, key) })
    }
}

/// Do `work` on each of `items` on a thread for each of `cores`, up to
/// [`MOST_THREADS`], and give the results to `take` on this thread, in the order
/// of the items. Every thread ends before this returns. After `take` fails, a
/// thread ends with the item it has.
fn in_order<T: Send, R: Send>(
    cores: NonZeroUsize,
    items: Vec<T>,
    work: impl Fn(T) -> R + Sync,
    mut take: impl FnMut(R) -> Result<(), DbError>,
) -> Result<(), DbError> {
    let threads = cores.get().min(MOST_THREADS).min(items.len());
    if threads < 2 {
        return items.into_iter().try_for_each(|item| take(work(item)));
    }
    let items = Mutex::new(items.into_iter().enumerate());
    std::thread::scope(|scope| {
        let (done, results) = mpsc::channel();
        for _ in 0..threads {
            let (items, work, done) = (&items, &work, done.clone());
            let run = move || loop {
                let next = lock_unpoisoned(items).next();
                let Some((at, item)) = next else { return };
                let result = caught_sync("decode a snapshot's records", || work(item));
                if done.send((at, result)).is_err() {
                    return;
                }
            };
            #[cfg(any(test, feature = "test-utils"))]
            let run = coven_foundation::test_work::bind(run);
            std::thread::Builder::new()
                .name("coven snapshot".into())
                .spawn_scoped(scope, run)
                .map_err(DbError::Thread)?;
        }
        drop(done);
        let mut early = BTreeMap::new();
        let mut next = 0;
        for (at, result) in results {
            early.insert(at, result);
            while let Some(result) = early.remove(&next) {
                take(result?)?;
                next += 1;
            }
        }
        Ok(())
    })
}

#[cfg(test)]
#[path = "snapshot_batch_tests.rs"]
mod tests;
