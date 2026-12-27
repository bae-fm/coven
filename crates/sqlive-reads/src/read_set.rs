//! What a live query's run read, and whether a commit's row changes could
//! change what it returned.

use crate::row_scope::{RowImage, RowScope};
use crate::scope_lookup::{Judging, Lookups, NoAnswer, Passes};
use crate::scope_window::RowWindow;
use crate::sql_value::SqlValue;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Past this many row changes to one table, a write records only that the
/// table changed, not each row, so its memory stays bounded; every live
/// query that reads the table then runs again.
pub const ROWS_PER_TABLE: usize = 10_000;

/// The table and column names a run read, as pairs.
pub type ColumnSet = BTreeSet<(String, String)>;
/// The tables a run read, with the rows and columns of each.
pub type ReadSet = Vec<TableRead>;

/// What a run read from one table.
#[derive(Clone)]
pub struct TableRead {
    /// The table's name.
    pub table: String,
    /// The columns the run read.
    pub columns: BTreeSet<String>,
    /// The rows whose changes matter.
    pub scope: RowScope,
    /// A subquery's LIMIT further narrows changes to this table.
    pub(crate) window: Option<Arc<RowWindow>>,
    /// Only inserted rows affect this read, not updates or deletions.
    pub inserted_only: bool,
}

/// One change a commit made to a table's column or row.
#[derive(Clone)]
pub struct RowChange {
    /// The table's name.
    pub table: String,
    /// The changed column, or empty for a change to a whole row.
    pub column: String,
    /// The row before and after, `None` on the side where it isn't there;
    /// `None` altogether for a change no row names, as a virtual table's or
    /// one only the update hook observed, which every scope covers.
    pub rows: Option<(Option<RowImage>, Option<RowImage>)>,
}

impl TableRead {
    /// A read that tests its row scope and has no subquery LIMIT window.
    pub fn new(
        table: String,
        columns: BTreeSet<String>,
        scope: RowScope,
        inserted_only: bool,
    ) -> Self {
        Self { table, columns, scope, window: None, inserted_only }
    }

    /// Add the columns whose values the scope and LIMIT window test.
    pub fn tested_columns(&self, columns: &mut BTreeSet<String>) {
        self.scope.columns(columns);
        if let Some(window) = &self.window {
            columns.extend(window.columns().cloned());
        }
    }

    /// Whether `change` could change what this read returned, asking `passes`
    /// each question about its rows.
    fn affected(&self, change: &RowChange, passes: &mut Passes<'_>) -> rusqlite::Result<bool> {
        if self.table != change.table
            || !(change.column.is_empty() || self.columns.contains(&change.column))
            || (self.inserted_only && !inserted(change))
        {
            return Ok(false);
        }
        let Some((old, new)) = &change.rows else {
            return Ok(true);
        };
        for row in [old, new].into_iter().flatten() {
            if self.scope.matches(row, passes)? {
                match &self.window {
                    None => return Ok(true),
                    Some(window) if window.matches(row, passes)? => return Ok(true),
                    Some(_) => {}
                }
            }
        }
        Ok(false)
    }
}

/// An insertion: a whole-row change with no row before it.
fn inserted(change: &RowChange) -> bool {
    change.column.is_empty() && change.rows.as_ref().is_some_and(|(old, _)| old.is_none())
}

/// Whether `changes` could change what `reads` returned. Past
/// `ROWS_PER_TABLE` row changes to one table, a join's values in that table
/// count as matched without a lookup, as a table changed whole would, so a
/// write's lookups stay bounded. A question that runs past `LOOKUP_STEPS`
/// and stops counts the row as passing it, and so does the same question of
/// each row judged after that one, so it stops once for these `reads`. A row
/// that another condition rules out still changes nothing (SPEC.md
/// section 7).
pub fn affected(
    reads: &ReadSet,
    changes: &[RowChange],
    answers: &mut Answers,
    lookups: &mut Lookups<'_>,
) -> rusqlite::Result<bool> {
    affected_by(reads, changes, &past_row_limit(changes), answers, lookups)
}

/// The tables `changes` changes more than `ROWS_PER_TABLE` rows of.
pub fn past_row_limit(changes: &[RowChange]) -> HashSet<&str> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for change in changes.iter().filter(|change| change.rows.is_some()) {
        *counts.entry(&change.table).or_default() += 1;
    }
    counts
        .into_iter()
        .filter(|(_, count)| *count > ROWS_PER_TABLE)
        .map(|(table, _)| table)
        .collect()
}

/// Whether some of `changes`, of a write that changes more than
/// `ROWS_PER_TABLE` rows of each table `crowded` names, could change what
/// `reads` returned, as `affected` judges them.
pub fn affected_by<'a>(
    reads: &ReadSet,
    changes: impl IntoIterator<Item = &'a RowChange>,
    crowded: &HashSet<&str>,
    answers: &mut Answers,
    lookups: &mut Lookups<'_>,
) -> rusqlite::Result<bool> {
    let mut stopped = HashSet::new();
    for change in changes {
        let bounded = crowded.contains(change.table.as_str());
        for read in reads {
            let found = if bounded {
                read.affected(change, &mut |_| Ok(true))?
            } else {
                read.affected(change, &mut |judging| {
                    answers.passes(judging, &mut stopped, lookups)
                })?
            };
            if found {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// A question about changed rows, whatever values it asks of: a join's
/// lookup, by its address, or a condition, by its SQL.
#[derive(PartialEq, Eq, Hash)]
enum Question {
    Partner(usize),
    Row(String),
}

/// The answers to the lookups `affected` has run, keyed by question and
/// values. Rows that share a value, and a row's old and new images that agree
/// on the columns a condition names, share one run of the lookup.
#[derive(Default)]
pub struct Answers(HashMap<(Question, Vec<ValueKey<'static>>), bool>);

impl Answers {
    /// Whether the row `judging` asks of passes: by the answer an earlier row
    /// got, or else by `lookups`. One of the questions `stopped` holds passes
    /// without a run, and one that stops now joins them.
    fn passes(
        &mut self,
        judging: Judging<'_>,
        stopped: &mut HashSet<Question>,
        lookups: &mut Lookups<'_>,
    ) -> rusqlite::Result<bool> {
        let (question, values) = match judging {
            Judging::Partner(lookup, value) | Judging::First(lookup, value) => (
                Question::Partner(std::ptr::from_ref(lookup) as usize),
                std::slice::from_ref(value),
            ),
            Judging::Row(sql, parameters) => (Question::Row(sql.to_owned()), parameters),
        };
        let key = (question, values.iter().map(|value| ValueKey::of(value).owned()).collect());
        if let Some(found) = self.0.get(&key) {
            return Ok(*found);
        }
        if stopped.contains(&key.0) {
            return Ok(true);
        }
        match lookups(judging) {
            Ok(found) => {
                self.0.insert(key, found);
                Ok(found)
            }
            Err(NoAnswer::Stopped) => {
                stopped.insert(key.0);
                Ok(true)
            }
            Err(NoAnswer::Failed(error)) => Err(error),
        }
    }
}

/// A value by its type and bytes, as a hash key: two values are the same
/// value exactly when their keys are equal. An integer and a real that
/// compare equal are different values, which a query can tell apart.
#[derive(Hash, PartialEq, Eq)]
pub enum ValueKey<'a> {
    /// NULL.
    Null,
    /// An integer.
    Integer(i64),
    /// A real, by the bits of its value.
    Real(u64),
    /// Text, by its bytes.
    Text(Cow<'a, [u8]>),
    /// A blob, by its bytes.
    Blob(Cow<'a, [u8]>),
}

impl<'a> ValueKey<'a> {
    /// The key of `value`, which borrows its bytes.
    pub fn of(value: &'a SqlValue) -> Self {
        match value {
            SqlValue::Null => Self::Null,
            SqlValue::Integer(value) => Self::Integer(*value),
            SqlValue::Real(value) => Self::Real(value.to_bits()),
            SqlValue::Text(value) => Self::Text(Cow::Borrowed(value)),
            SqlValue::Blob(value) => Self::Blob(Cow::Borrowed(value)),
        }
    }

    /// The key with bytes of its own, to keep.
    pub fn owned(self) -> ValueKey<'static> {
        match self {
            Self::Null => ValueKey::Null,
            Self::Integer(value) => ValueKey::Integer(value),
            Self::Real(bits) => ValueKey::Real(bits),
            Self::Text(bytes) => ValueKey::Text(Cow::Owned(bytes.into_owned())),
            Self::Blob(bytes) => ValueKey::Blob(Cow::Owned(bytes.into_owned())),
        }
    }

    /// Whether `left` and `right` are the same value.
    pub fn same(left: &SqlValue, right: &SqlValue) -> bool {
        ValueKey::of(left) == ValueKey::of(right)
    }
}
