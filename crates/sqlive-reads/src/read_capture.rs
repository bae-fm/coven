//! What the statements a live query runs read, as the authorizer reports it
//! while each is prepared, and the scope each table was read in
//! (SPEC.md section 4).

use std::collections::{BTreeMap, BTreeSet};

use crate::read_set::{ColumnSet, ReadSet, TableRead};
use crate::row_scope::{Reference, RowScope, Scopes};
use crate::unreported_columns::UnreportedColumns;

/// What a read context's statements read. Each statement running has its own
/// frame, innermost last, so a statement a row mapper starts records its own
/// reads and leaves the statement around it with its own. The first frame
/// holds reads made outside any statement.
pub struct ReadCapture {
    frames: Vec<ReadFrame>,
    completed: ReadSet,
}

/// What one statement read, as SQLite reported it while preparing it.
#[derive(Clone, Default)]
pub struct ReadFrame {
    columns: ColumnSet,
    /// Tables some of whose columns it read through no view or CTE.
    direct: BTreeSet<String>,
    /// Tables some of whose columns it read through a view or a CTE, and
    /// the names, lowercase, of the innermost each read was through.
    indirect: BTreeMap<String, BTreeSet<String>>,
}

impl ReadFrame {
    /// Whether each read of `table` through a view or CTE was through one of
    /// `inlined`.
    fn read_inside(&self, table: &str, inlined: &BTreeSet<String>) -> bool {
        self.indirect.get(table).is_none_or(|views| views.is_subset(inlined))
    }

    /// The statement read `column` of `table`, through the view or CTE
    /// `accessor` when it names one.
    pub fn read(&mut self, table: &str, column: &str, accessor: Option<&str>) {
        self.columns.insert((table.to_ascii_lowercase(), column.to_ascii_lowercase()));
        if accessor.is_none() {
            self.direct.insert(table.to_ascii_lowercase());
        }
        if let Some(view) = accessor {
            self.indirect
                .entry(table.to_ascii_lowercase())
                .or_default()
                .insert(view.to_ascii_lowercase());
        }
    }

    fn extend(&mut self, other: &Self) {
        self.columns.extend(other.columns.iter().cloned());
        self.direct.extend(other.direct.iter().cloned());
        for (table, views) in &other.indirect {
            self.indirect.entry(table.clone()).or_default().extend(views.iter().cloned());
        }
    }
}

impl ReadCapture {
    /// A capture with one frame, for reads made outside any statement.
    pub fn new() -> Self {
        Self { frames: vec![ReadFrame::default()], completed: ReadSet::new() }
    }

    /// The statement being prepared read `column` of `table`
    /// ([`ReadFrame::read`]).
    pub fn read(&mut self, table: &str, column: &str, accessor: Option<&str>) {
        let frame = self.frames.last_mut().expect("a read capture keeps its first frame");
        frame.read(table, column, accessor);
    }

    /// The statement being run read what `recorded` holds when it was
    /// prepared.
    pub fn replay(&mut self, recorded: &ReadFrame) {
        self.frames.last_mut().expect("a read capture keeps its first frame").extend(recorded);
    }

    /// A statement begins.
    pub fn begin(&mut self) {
        self.frames.push(ReadFrame::default());
    }

    /// End the statement begun last: each table it read in the scope
    /// `scopes` gives it, or whole.
    pub fn end(&mut self, scopes: &Scopes) {
        assert!(self.frames.len() > 1, "a statement's frame was begun");
        let frame = self.frames.pop().expect("the statement's frame");
        self.finish(frame, scopes);
    }

    /// Everything read so far, each statement still running counted whole.
    pub fn reads(&mut self) -> ReadSet {
        for frame in std::mem::take(&mut self.frames) {
            self.finish(frame, &Scopes::default());
        }
        self.frames.push(ReadFrame::default());
        self.completed.clone()
    }

    /// Record `frame`'s tables but those `scopes` says count for nothing, the
    /// FTS5 shadow tables and the tables only an unread column reads, with a
    /// read for each reference `scopes` gives the table, or one of every row,
    /// with the columns its rows depend on that the authorizer
    /// didn't report (`unreported_columns.rs`): SQLite reports no read at all
    /// of a table that a subquery reads only through a USING join. A table
    /// read through a view or CTE that the
    /// statement didn't read as a source of its own, such as a view read
    /// whole, may give the statement any of its rows, so `finish` records it
    /// as read in every row.
    fn finish(&mut self, frame: ReadFrame, scopes: &Scopes) {
        let mut tables: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let reported = frame.columns.iter().cloned();
        for (table, column) in reported
            .chain(scopes.unreported.columns().iter().cloned())
            .filter(|(table, _)| !scopes.fts5_shadows.contains(table))
            .filter(|(table, _)| {
                !scopes.unread.covers(
                    table,
                    &scopes.tables,
                    frame.direct.contains(table),
                    frame.indirect.get(table),
                    &scopes.inlined,
                )
            })
        {
            tables.entry(table).or_default().insert(column);
        }
        for (table, columns) in tables {
            let read = |columns, scope, window| TableRead {
                table: table.clone(),
                columns,
                scope,
                window,
                inserted_only: false,
            };
            match scopes.tables.get(&table) {
                Some(references) if frame.read_inside(&table, &scopes.inlined) => {
                    let columns = of_references(
                        read_somewhere(&table, columns, scopes),
                        references,
                        &scopes.unreported,
                    );
                    let reads = references.iter().zip(columns);
                    self.completed.extend(reads.map(|(reference, columns)| {
                        read(columns, reference.scope.clone(), reference.window.clone())
                    }));
                }
                _ => self.completed.push(read(columns, RowScope::All, None)),
            }
        }
    }
}

/// The columns among `columns`, those SQLite reports and those it doesn't of
/// `table`, that the statement reads: all but those only what nothing reads
/// names (`unread_columns.rs`), unless its rows depend on them unreported.
fn read_somewhere(table: &str, mut columns: BTreeSet<String>, scopes: &Scopes) -> BTreeSet<String> {
    columns.retain(|column| {
        let found = (table.to_owned(), column.clone());
        !scopes.unread_columns.contains(&found) || scopes.unreported.columns().contains(&found)
    });
    columns
}

/// The columns each of `references`, those to one table, reads among
/// `columns`, those the statement reads of it: its own, and each that none of
/// them reads, which this can't tell apart. Every one of `columns` when the
/// statement's columns are `unknown`.
fn of_references(
    columns: BTreeSet<String>,
    references: &[Reference],
    unreported: &UnreportedColumns,
) -> Vec<BTreeSet<String>> {
    if matches!(unreported, UnreportedColumns::Unknown { .. }) {
        return references.iter().map(|_| columns.clone()).collect();
    }
    let unclaimed: Vec<&String> = columns
        .iter()
        .filter(|column| !references.iter().any(|found| found.columns.contains(*column)))
        .collect();
    references
        .iter()
        .map(|reference| {
            let own = columns.iter().filter(|column| reference.columns.contains(*column));
            own.chain(unclaimed.iter().copied()).cloned().collect()
        })
        .collect()
}
