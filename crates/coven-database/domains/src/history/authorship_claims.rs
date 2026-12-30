//! One thing that a snapshot says a write did to an owned row, and what
//! proves it: a leaf that the write signed, or the change that the app's
//! converters make it from (§9.6, §16.1, D7.5).

use coven_database_base::received_migration;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::authorship::{CellKind, KeptLeaf, Leaf, Multiproof};
use coven_format::write::{PartRecord, RowChange, WritePart};
use coven_format::write_sources::ChangeId;
use coven_merge::{Audience, Change, ColumnValue, Operation, RowId, WriteId};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// One thing a snapshot says a write did to an owned row.
#[derive(Clone, Debug)]
pub(crate) struct Claim {
    pub(crate) row: RowId,
    pub(crate) made: Made,
}

#[derive(Clone, Debug)]
pub(crate) enum Made {
    /// The row's selected creation, with the creation it copies.
    Creation(Option<ChangeId>),
    /// A present cell's value.
    Cell { column: String, value: ColumnValue<coven_format::value::Value>, incarnation: u64 },
}

impl Claim {
    pub(crate) fn creation(row: RowId, write: WriteId, creator: &ChangeId) -> Self {
        let copied = (creator.write != write).then(|| creator.clone());
        Self { row, made: Made::Creation(copied) }
    }

    /// The claim as the leaf a raise's signer attests it with.
    pub(crate) fn leaf(&self) -> Leaf {
        match &self.made {
            Made::Creation(creator) => {
                Leaf::Creation { row: self.row.clone(), generation: 0, creator: creator.clone() }
            }
            Made::Cell { column, value, incarnation } => Leaf::Cell {
                row: self.row.clone(),
                generation: *incarnation,
                kind: CellKind::Update,
                column: column.clone(),
                value: value.clone(),
            },
        }
    }
}

/// The claims to prove of one write, by row key.
#[derive(Default)]
pub(crate) struct Claims(pub(crate) BTreeMap<Vec<u8>, Vec<Claim>>);

impl Claims {
    pub(crate) fn add(&mut self, claim: Claim) {
        self.0.entry(claim.row.key.clone()).or_default().push(claim);
    }

    pub(crate) fn of_row(&self, key: &[u8]) -> &[Claim] {
        self.0.get(key).map_or(&[], Vec::as_slice)
    }
}

/// The leaves opened of one write's part, by their positions in its tree.
#[derive(Default)]
pub(crate) struct Openings {
    /// How many leaves the part has.
    pub(crate) total: u64,
    pub(crate) leaves: BTreeMap<u64, Leaf>,
    /// The positions of each row key's creation and cell leaves.
    pub(crate) values: BTreeMap<Vec<u8>, BTreeSet<u64>>,
}

impl Openings {
    pub(crate) fn add(&mut self, at: u64, leaf: Leaf) {
        if matches!(leaf, Leaf::Creation { .. } | Leaf::Cell { .. }) {
            self.values.entry(leaf.row().key.clone()).or_default().insert(at);
        }
        self.leaves.insert(at, leaf);
    }

    pub(crate) fn add_proof(&mut self, proof: &Multiproof, leaves: Vec<Leaf>) {
        self.total = proof.leaves;
        for ((at, _), leaf) in proof.revealed.iter().zip(leaves) {
            self.add(*at, leaf);
        }
    }

    /// The changes to rows of key `key` whose creation and cell leaves are all
    /// open: each a run of one row's value leaves at one generation, with the
    /// leaf on each side of it open too, so that no leaf of the change is
    /// hidden.
    pub(crate) fn whole_changes(&self, key: &[u8]) -> Vec<(u64, u64)> {
        let change = |at: u64| match &self.leaves[&at] {
            Leaf::Creation { row, generation, .. } => (row.clone(), *generation),
            Leaf::Cell { row, generation, .. } => (row.clone(), *generation),
            other => (other.row().clone(), u64::MAX),
        };
        let mut runs = Vec::<(u64, u64)>::new();
        for &at in self.values.get(key).into_iter().flatten() {
            match runs.last_mut() {
                Some((start, end)) if *end + 1 == at && change(*start) == change(at) => *end = at,
                _ => runs.push((at, at)),
            }
        }
        runs.retain(|&(start, end)| {
            (start == 0 || self.leaves.contains_key(&(start - 1)))
                && (end + 1 == self.total || self.leaves.contains_key(&(end + 1)))
        });
        runs
    }
}

/// The schema versions a late write at `version` converts to on its way to
/// `current`: each breaking migration after it, up to the first that drops
/// old writes.
fn conversions(schema: &WriteSchema, version: u32, current: u32) -> Vec<u32> {
    if version >= current {
        return Vec::new();
    }
    schema
        .conversions
        .range((Bound::Excluded(version), Bound::Included(current)))
        .map(|(step, _)| *step)
        .take_while(|step| received_migration::available(&schema.conversions, version, *step))
        .collect()
}

/// The creation and cell leaves that the change whose leaves are `leaves`,
/// written at schema `from`, has once converted to `to`, as a receiver
/// converts a late write (§18.6).
fn converted(
    schema: &WriteSchema,
    from: u32,
    to: u32,
    audience: &Audience,
    leaves: impl Iterator<Item = Leaf>,
) -> Result<Vec<Leaf>, DbError> {
    let mut identity = None;
    let mut columns = BTreeMap::new();
    let (mut insert, mut creator) = (false, None);
    for leaf in leaves {
        match leaf {
            Leaf::Creation { row, generation, creator: copied } => {
                identity = Some((row, generation));
                (insert, creator) = (true, copied);
            }
            Leaf::Cell { row, generation, kind, column, value } => {
                identity = Some((row, generation));
                insert |= kind == CellKind::Insert;
                columns.insert(column, value);
            }
            _ => {}
        }
    }
    let Some((row, generation)) = identity else {
        return Ok(Vec::new());
    };
    let operation = if insert { Operation::Insert(columns) } else { Operation::Update(columns) };
    let change = RowChange {
        row,
        change: Change { generation, operation },
        old: BTreeMap::new(),
        sources: Default::default(),
        creator,
        execution: Default::default(),
    };
    let mut part = WritePart {
        audience: audience.clone(),
        rows: vec![change],
        executions: Vec::new(),
        dismissals: Vec::new(),
    };
    received_migration::convert(&schema.conversions, from, to, &mut part)?;
    Ok(part
        .rows
        .iter()
        .flat_map(|row| coven_format::authorship::record_leaves(PartRecord::Change(row)))
        .collect())
}

/// How one write's part is checked: under its own schema version, towards the
/// database's.
pub(crate) struct Signed<'a> {
    pub(crate) schema: &'a WriteSchema,
    pub(crate) audience: &'a Audience,
    pub(crate) version: u32,
    pub(crate) current: u32,
}

/// The positions of the opened leaves that prove `claim`: the leaf that names
/// its value, or else a whole change that the app's converters make it from,
/// up to any breaking step they reach. Which raise judged the write, and so
/// where its receivers stopped, is not recorded with the claim.
pub(crate) fn support(
    db: &StoreSql,
    signed: &Signed<'_>,
    opened: &Openings,
    claim: &Claim,
) -> Result<Option<Vec<u64>>, DbError> {
    let &Signed { schema, audience, version, current } = signed;
    for &at in opened.values.get(&claim.row.key).into_iter().flatten() {
        if proves(db, &schema.schema, version, current, &opened.leaves[&at], claim)? {
            return Ok(Some(vec![at]));
        }
    }
    let targets = conversions(schema, version, current);
    if targets.is_empty() {
        return Ok(None);
    }
    // A converter's failure counts only when nothing else proves the claim:
    // no device need have run the failing step on this change, and another
    // table's row of the same key is another change.
    let mut failed = None;
    for (start, end) in opened.whole_changes(&claim.row.key) {
        for &to in &targets {
            let change = (start..=end).map(|at| opened.leaves[&at].clone());
            let leaves = match converted(schema, version, to, audience, change) {
                Ok(leaves) => leaves,
                // Each later step runs this one too.
                Err(error) => {
                    failed.get_or_insert(error);
                    break;
                }
            };
            for leaf in leaves {
                if proves(db, &schema.schema, to, current, &leaf, claim)? {
                    let around = start.saturating_sub(1)..=end + 1;
                    return Ok(Some(around.filter(|at| opened.leaves.contains_key(at)).collect()));
                }
            }
        }
    }
    failed.map_or(Ok(None), Err)
}

/// A claim this device cannot prove from what it keeps: a snapshot with it
/// would load nowhere, so none is written.
pub(crate) fn unproven(write: WriteId, row: &RowId) -> DbError {
    tracing::error!(?write, ?row, "a claim of an owned row has no retained leaf that proves it");
    DbError::Invariant { what: "a snapshot proves each claim of its owned rows" }
}

/// Whether a leaf names this row, read through the write's schema version.
fn same_row(
    db: &StoreSql,
    version: u32,
    current: u32,
    leaf: &RowId,
    row: &RowId,
) -> Result<bool, DbError> {
    Ok(leaf.key == row.key
        && leaf.audience == row.audience
        && coven_database_base::source_names::table(db, version, &leaf.table, current)?.as_deref()
            == Some(row.table.as_str()))
}

/// Whether a leaf proves a claim. The leaves name rows and columns as they
/// were written, before any later rename.
pub(crate) fn proves(
    db: &StoreSql,
    schema: &Schema,
    version: u32,
    current: u32,
    leaf: &Leaf,
    claim: &Claim,
) -> Result<bool, DbError> {
    match (leaf, &claim.made) {
        (Leaf::Creation { row, generation: 0, creator }, Made::Creation(claimed)) => {
            Ok(creator == claimed && same_row(db, version, current, row, &claim.row)?)
        }
        (
            Leaf::Cell { row, generation, kind, column, value },
            Made::Cell { column: name, value: claimed, incarnation },
        ) => {
            let set = match kind {
                CellKind::Insert => generation + 1,
                CellKind::Update => *generation,
            };
            if *incarnation != set || !same_row(db, version, current, row, &claim.row)? {
                return Ok(false);
            }
            let renamed = coven_database_base::source_names::value(
                db,
                schema,
                version,
                current,
                &row.table,
                &claim.row.table,
                column.clone(),
                value.clone(),
            )?;
            Ok(renamed.is_some_and(|(column, value)| column == *name && value == *claimed))
        }
        _ => Ok(false),
    }
}

/// The opening of one kept leaf of `row`, if it proves a claim. A cell's value
/// is the claimed one.
pub(crate) fn opening(
    db: &StoreSql,
    signed: &Signed<'_>,
    row: &RowId,
    leaf: &KeptLeaf,
    claims: &Claims,
) -> Result<Option<Leaf>, DbError> {
    let &Signed { schema, version, current, .. } = signed;
    for claim in claims.of_row(&row.key) {
        let candidate = match &claim.made {
            Made::Creation(_) => leaf.open(row, None),
            Made::Cell { value, .. } => leaf.open(row, Some(value)),
        };
        if let Some(candidate) = candidate {
            if proves(db, &schema.schema, version, current, &candidate, claim)? {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}
