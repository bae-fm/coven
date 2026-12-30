//! The permission check on each row change of one write (§9.6, D5). Every
//! device runs it, the author on its own write before queueing it.
//!
//! A write's steps never say what produced them. The receiver orders the
//! steps of every part it opened by sequence, and calls a step a foreign-key
//! action exactly when it is the write's schema's action on a child of an
//! earlier step that deleted the child's parent, or replaced its key: the
//! child still references that parent's old key in the authoring view, and
//! the step's operation, columns, values and parents are exactly the action's.
//! The authoring view is rebuilt from the write's own earlier steps and the
//! kept records of the changes that set the cells the steps replaced, never from
//! the receiver's current rows. Every other step is direct, as a statement or
//! a shared trigger is.
//!
//! A device that judges the records of a migration it ran asks for no
//! permission: the app's own code made those changes, over the rows of every
//! member (§9.6, Lean `Policy.ownMigration`). The rest is judged as for any
//! write.
//!
//! A row change passes when the author may change the row of every direct
//! step, every action reaches a direct step on such a row, a row only actions
//! changed has exactly their combined effect as its net change, and a row
//! whose steps cause actions has its net change where its steps end (Lean
//! `Admission.checkSteps`, `applied_root_ends_where_steps_end`). These hold
//! for every row, whoever may change it. A failure names why the author may
//! not change the row itself (its owner, or that its table is limited to
//! admins) when it may not, and an invalid foreign-key effect otherwise
//! (`Admission.guard`).

use crate::judging::judge_view::{Authoring, ChildView};
use coven_database_base::judgement::{Checked, Judgement};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::loss::AuthorizationFailure;
use coven_format::merge_fields;
use coven_format::value::Value;
use coven_format::write::{Half, OriginalRow, PartRecord, Step, WriteHeader, WriteRecord};
use coven_merge::{Audience, Change, ColumnValue, Operation, RowId};
pub use place::Place;
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// One step as the index keeps it: enough to find a parent's last operation
/// and a key update's other half without holding column values.
#[derive(Clone, Debug)]
pub struct Indexed {
    /// The step's sequence number.
    pub sequence: u32,
    /// Whether the step deletes the row.
    pub delete: bool,
    /// Which half of a key update it is.
    pub half: Half,
    /// The row's generation before the step.
    pub generation: u64,
    /// The row's generation after this step.
    pub after: u64,
}

impl Indexed {
    /// What the index keeps of `step`.
    pub fn of(step: &Step) -> Self {
        Self {
            sequence: step.sequence,
            delete: matches!(step.change.operation, Operation::Delete),
            half: step.half,
            generation: step.change.generation,
            after: step.change.after().expect("a decoded step's generation advances"),
        }
    }
}

/// One row's record in the write, as the index keeps it.
#[derive(Debug)]
pub struct IndexedRow {
    /// Its steps, in sequence order.
    pub steps: Vec<Indexed>,
    /// The generation the record leaves the row at: its net change's, or,
    /// for an execution record, the one its steps began at.
    pub ends: u64,
}

/// Every step of the write's opened parts, by row and by sequence.
#[derive(Default)]
pub struct StepIndex {
    /// Each row's steps.
    pub rows: BTreeMap<RowId, IndexedRow>,
    /// Rows the write changed beyond what their steps did.
    pub unstepped: BTreeSet<RowId>,
    sequences: BTreeMap<u32, Vec<RowId>>,
    /// The first delete of each table's rows: no reference into a table can
    /// act before it.
    deletes: BTreeMap<String, u32>,
}

impl StepIndex {
    /// Every step of the write's parts.
    pub fn of(originals: &Originals<'_>) -> Result<Self, DbError> {
        let mut index = Self::default();
        originals.visit(|record| {
            let row = record.row().clone();
            if place::unstepped(&record) {
                index.unstepped.insert(row.clone());
            }
            let steps: Vec<_> = record.execution().steps.iter().map(Indexed::of).collect();
            let ends = match &record {
                OriginalRow::Change(change) => {
                    change.change.after().expect("a decoded change's generation advances")
                }
                OriginalRow::Execution(execution) => {
                    let first = execution.execution.steps.first();
                    first.expect("an execution record has a step").change.generation
                }
            };
            for step in &steps {
                index.sequences.entry(step.sequence).or_default().push(row.clone());
                if step.delete {
                    let first = index.deletes.entry(row.table.clone()).or_insert(step.sequence);
                    *first = (*first).min(step.sequence);
                }
            }
            index.rows.insert(row, IndexedRow { steps, ends });
            Ok(())
        })?;
        Ok(index)
    }

    /// Whether any row of `table` was deleted before `sequence`.
    pub fn deleted_before(&self, table: &str, sequence: u32) -> bool {
        self.deletes
            .iter()
            .any(|(name, first)| name.eq_ignore_ascii_case(table) && *first < sequence)
    }

    /// The row's steps before `sequence`, the nearest first.
    pub fn before<'a>(
        &'a self,
        row: &RowId,
        sequence: u32,
    ) -> impl Iterator<Item = &'a Indexed> + 'a {
        self.rows
            .get(row)
            .into_iter()
            .flat_map(|indexed| indexed.steps.iter().rev())
            .filter(move |step| step.sequence < sequence)
    }

    /// The new key's half of the primary-key update whose old half is
    /// `old` at `sequence`: the other row of the same table at that position.
    pub fn new_half(&self, old: &RowId, sequence: u32) -> Option<(&RowId, &Indexed)> {
        self.sequences.get(&sequence)?.iter().find_map(|row| {
            if row == old || row.table != old.table {
                return None;
            }
            let step = self.rows[row].steps.iter().find(|s| s.sequence == sequence)?;
            (!step.delete).then_some((row, step))
        })
    }
}

/// Facts a record contributes beyond its steps.
pub struct Shape {
    steps: Vec<u32>,
    /// A copy, or a change coven made without SQL: a direct target.
    normalized: bool,
    /// Every step is an action and their combined effect is the net change,
    /// or the row has no net change.
    exact: bool,
    /// The steps end where the net change does (Lean `Capture`).
    consistent: bool,
    /// A delete's old values are the cells it replaced.
    began: bool,
}

/// Where a write's original records are read from.
pub enum Originals<'a> {
    /// The write's whole records staged for its receipt, every record of the
    /// parts this device opened: a received write, streamed, is never held
    /// whole in memory.
    /// The steps of a write staged on this connection.
    /// A write staged on this connection.
    Staged {
        /// The connection it is staged on.
        database: &'a StoreSql,
        /// Its header.
        header: &'a WriteHeader,
        /// The audiences whose own state here the write's changes made, as this
        /// device's migration (`own_states::captured`).
        migrated: &'a BTreeSet<Audience>,
    },
    /// The author's own write, held whole as it is queued, its records
    /// retained from it a moment before.
    Held(&'a WriteRecord),
}

impl Originals<'_> {
    /// The write's header.
    pub fn header(&self) -> &WriteHeader {
        match self {
            Self::Staged { header, .. } => header,
            Self::Held(record) => &record.header,
        }
    }

    /// Whether this device takes the write's changes in `audience` from the
    /// records of its own migration.
    fn migrated(&self, audience: &Audience) -> bool {
        match self {
            Self::Staged { migrated, .. } => migrated.contains(audience),
            Self::Held(_) => false,
        }
    }

    /// Visit each original record, in any order.
    pub fn visit(
        &self,
        mut visit: impl FnMut(OriginalRow) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        match self {
            Self::Staged { database, header, .. } => visit_write(database, header, visit),
            Self::Held(record) => {
                for record in record.parts.iter().flat_map(|part| part.records()) {
                    visit(match record {
                        PartRecord::Change(change) => OriginalRow::Change(change.clone()),
                        PartRecord::Execution(execution) => {
                            OriginalRow::Execution(execution.clone())
                        }
                    })?;
                }
                Ok(())
            }
        }
    }
}

/// Judge every row change of the write's parts this device holds.
pub fn judge(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    originals: Originals<'_>,
) -> Result<Judgement, DbError> {
    let header = originals.header();
    let authoring = Authoring::new(db, call, schema, header.schema_version)?;
    let index = StepIndex::of(&originals)?;
    let mut actions = BTreeMap::new();
    let mut shapes = BTreeMap::new();
    originals.visit(|record| {
        let row = record.row().clone();
        let execution = record.execution();
        let mut view = ChildView::new(&authoring, &row, &record, header);
        // A delete's old values are the cells it replaced (D5).
        let began = match &record {
            OriginalRow::Change(change) if change.change.operation == Operation::Delete => {
                view.began_with(&change.old)?
            }
            _ => true,
        };
        let mut derived = 0;
        for step in &execution.steps {
            if let Some(cause) = view.action(&index, step)? {
                actions.insert((row.clone(), step.sequence), cause);
                derived += 1;
            }
            view.apply(step);
        }
        let all = !execution.steps.is_empty() && derived == execution.steps.len();
        // The row change names its parents as the whole write leaves them,
        // which its actions' steps need not (Lean `Place.net_sound`).
        let exact = match &record {
            OriginalRow::Change(change) if all => match combined(&execution.steps) {
                Some(effect) => view.net(&index, effect)?.is_some_and(|net| net == change.change),
                None => false,
            },
            _ => true,
        };
        let normalized = match &record {
            OriginalRow::Change(change) => execution.steps.is_empty() || change.creator.is_some(),
            OriginalRow::Execution(_) => false,
        };
        shapes.insert(
            row,
            Shape {
                steps: execution.steps.iter().map(|s| s.sequence).collect(),
                normalized,
                exact,
                consistent: consistent(&record),
                began,
            },
        );
        Ok(())
    })?;
    // Each action's chain of causes, root first.
    let chain = |row: &RowId, sequence: u32| {
        let mut chain = Vec::new();
        let mut at = actions[&(row.clone(), sequence)].clone();
        loop {
            chain.push(at.clone());
            match actions.get(&at) {
                Some(parent) => at = parent.clone(),
                None => break,
            }
        }
        chain.reverse();
        chain
    };
    let causes: BTreeSet<RowId> = actions
        .keys()
        .flat_map(|(row, sequence)| chain(row, *sequence))
        .map(|(row, _)| row)
        .collect();
    let mut permissions = crate::store::permission::Permissions::new(
        db,
        call,
        schema,
        header.position.device,
        header.schema_version,
    )?;
    let mut denial = |row: &RowId| match originals.migrated(&row.audience) {
        true => Ok(None),
        false => permissions.denial(row),
    };
    let mut rows = BTreeMap::new();
    for (row, shape) in &shapes {
        let derived: Vec<u32> = shape
            .steps
            .iter()
            .copied()
            .filter(|sequence| actions.contains_key(&(row.clone(), *sequence)))
            .collect();
        let direct = shape.normalized || derived.len() < shape.steps.len();
        let denied = denial(row)?;
        let refuse = || match denied {
            Some(denial) => denial.failure(),
            None => AuthorizationFailure::InvalidForeignKeyEffect,
        };
        let mut check = Ok(());
        // A direct target needs the author's own permission (`statement_allowed`).
        if direct && denied.is_some() {
            check = Err(refuse());
        }
        // An action's steps justify effects on other rows only when the row's
        // net change is where they end.
        if check.is_ok() && causes.contains(row) && !shape.consistent {
            check = Err(refuse());
        }
        let mut chains = Vec::new();
        for sequence in derived {
            let chain = chain(row, sequence);
            // Every action reaches an authorized direct root (`derived_roots_authorized`).
            if check.is_ok() && denial(&chain[0].0)?.is_some() {
                check = Err(refuse());
            }
            chains.push((sequence, chain));
        }
        // Actions alone must combine to exactly the net change (`derived_exact`),
        // and a delete they make shows the values its setters wrote, not
        // values its author chose (Lean `originalCell`).
        if check.is_ok() && !direct && (!shape.exact || !shape.began) {
            check = Err(refuse());
        }
        rows.insert(row.clone(), Checked { check, actions: chains, derived: !direct });
    }
    Ok(Judgement { rows })
}

/// Replay one step's operation over a row's `cells`: an insert replaces
/// them, an update sets its columns, a delete clears them. Returns whether
/// the row is present after a step that begins or ends an incarnation, and
/// `None` for an update.
pub fn replay<V: Clone>(
    cells: &mut BTreeMap<String, ColumnValue<V>>,
    operation: &Operation<V>,
) -> Option<bool> {
    match operation {
        Operation::Insert(columns) => {
            *cells = columns.clone();
            Some(true)
        }
        Operation::Update(columns) => {
            cells.extend(columns.clone());
            None
        }
        Operation::Delete => {
            cells.clear();
            Some(false)
        }
    }
}

/// Whether a row's steps end where its net change does: the same starting
/// generation, the same presence at the end, and every net column's value as
/// the steps last set it. A row inserted and deleted again has no net change.
pub fn consistent(record: &OriginalRow) -> bool {
    let steps = &record.execution().steps;
    let Some(first) = steps.first() else {
        return true;
    };
    let initially = !matches!(first.change.operation, Operation::Insert(_));
    let mut present = initially;
    let mut set = BTreeMap::new();
    for step in steps {
        if let Some(now) = replay(&mut set, &step.change.operation) {
            present = now;
        }
    }
    let OriginalRow::Change(change) = record else {
        return initially == present;
    };
    if change.creator.is_some() {
        return true;
    }
    if change.change.generation != first.change.generation {
        return false;
    }
    match (&change.change.operation, initially, present) {
        (Operation::Delete, true, false) => true,
        (Operation::Insert(columns), false, true) | (Operation::Update(columns), true, true) => {
            columns
                .iter()
                .all(|(name, cell)| set.get(name).is_some_and(|last| last.value == cell.value))
        }
        _ => false,
    }
}

/// Visit the write's staged original records, part by part in row order.
pub fn visit_write(
    db: &StoreSql,
    header: &WriteHeader,
    mut visit: impl FnMut(OriginalRow) -> Result<(), DbError>,
) -> Result<(), DbError> {
    db.for_each(
        &format!(
            "SELECT record FROM {records} WHERE write_id=?1 ORDER BY audience,table_name,key",
            records = crate::staging::staged_rows::records_table(header)
        ),
        params![merge_fields::encode_write_id(&header.position)?],
        |r| visit(OriginalRow::decode(&r.get::<_, Vec<u8>>(0)?)?),
    )
}

/// The combined effect of successive actions on one row (Lean
/// `combineEffects`): later columns replace earlier ones, a delete replaces
/// everything, and actions on different incarnations never combine.
pub fn combined(steps: &[Step]) -> Option<Change<Value>> {
    let mut steps = steps.iter();
    let mut effect = steps.next()?.change.clone();
    for step in steps {
        if step.change.generation != effect.generation {
            return None;
        }
        effect.operation = match (effect.operation, &step.change.operation) {
            (Operation::Delete, _) | (_, Operation::Delete) => Operation::Delete,
            (Operation::Update(mut columns), Operation::Update(next)) => {
                columns.extend(next.clone());
                Operation::Update(columns)
            }
            _ => return None,
        };
    }
    Some(effect)
}

/// The admission stored for one original row change, if judged.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn stored(
    db: &StoreSql,
    header: &WriteHeader,
    row: &RowId,
) -> Result<coven_format::snapshot_rows::ChangeVerdict, DbError> {
    let admission: Option<Vec<u8>> = db
        .query(
            "SELECT admission FROM _coven_authored_admissions WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4",
            params![
                merge_fields::encode_write_id(&header.position)?,
                &row.audience,
                row.table,
                row.key
            ],
            |r| r.get(0),
        )?
        .pop();
    match admission {
        None => Ok(coven_format::snapshot_rows::ChangeVerdict::Unjudged),
        Some(bytes) => {
            merge_fields::decode_change_verdict(&bytes).map_err(|_| DbError::DamagedDatabase)
        }
    }
}

#[path = "judge_place.rs"]
pub mod place;
