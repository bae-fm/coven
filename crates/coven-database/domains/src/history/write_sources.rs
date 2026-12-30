//! The sources a write names: the changes that set the generation and the
//! cells it builds on (§9.5). The author records them from its rows, and a
//! receiver checks that each names a change of the same row.

use crate::history::past_changes;
use crate::merge::merge_store::MergeStore;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_metadata::StoredWrite;
use coven_database_base::{source_names, DbError};
use coven_format::{
    value::Value,
    write::{PartRecord, RowChange, WriteHeader},
    write_sources::{CellSource, ChangeId, WriteSources},
};
use coven_merge::{Change, Operation, RowId, WriteId};
use std::collections::{btree_map::Entry, BTreeMap};

/// The error for a record whose `field` is invalid.
pub fn invalid(field: &'static str) -> DbError {
    coven_format::Error::Invalid { field, rule: coven_format::error::Rule::Coverage }.into()
}

/// The author's pre-write generation and cell setters of one row, named as
/// their original changes. Renames resolve their original names through the
/// recorded schema identities.
pub struct PreWrite<'a> {
    db: &'a StoreSql,
    row: RowId,
    state: coven_merge::RowState<Value>,
    version: u32,
}

impl<'a> PreWrite<'a> {
    /// What the store records of `row`'s cells.
    pub fn new(
        db: &'a StoreSql,
        call: &StoreCall<'_>,
        store: &MergeStore<'_>,
        row: RowId,
    ) -> Result<Self, DbError> {
        Self::over(db, call, store.row(&row)?.state)
    }

    /// The pre-write merge state `state`, of its own row.
    pub fn over(
        db: &'a StoreSql,
        call: &StoreCall<'_>,
        state: coven_merge::RowState<Value>,
    ) -> Result<Self, DbError> {
        Ok(Self {
            row: state.row().clone(),
            state,
            version: coven_database_base::transaction_constants::schema_version(db, call)?,
            db,
        })
    }

    /// The change of this row by the write `write`, under the names of the
    /// schema version that the write was made at, and that version.
    fn source(&self, write: WriteId) -> Result<(ChangeId, u32), DbError> {
        let stored = coven_database_base::write_metadata::stored_write(self.db, write)?
            .ok_or(DbError::DamagedDatabase)?;
        let table =
            source_names::table(self.db, self.version, &self.row.table, stored.schema_version)?
                .ok_or(DbError::DamagedDatabase)?;
        Ok((ChangeId { write, row: RowId { table, ..self.row.clone() } }, stored.schema_version))
    }

    /// The change that established `generation`, if one is asked for and it
    /// isn't zero, and the original setter of each of `columns` that was ever
    /// set. The cells of a row often have one setter, which is looked up once.
    pub fn sources<'c>(
        &self,
        generation: Option<u64>,
        columns: impl IntoIterator<Item = &'c String>,
    ) -> Result<WriteSources, DbError> {
        let mut changes = BTreeMap::<WriteId, (ChangeId, u32)>::new();
        let mut change = |write: WriteId| -> Result<(ChangeId, u32), DbError> {
            Ok(match changes.entry(write) {
                Entry::Occupied(known) => known.get().clone(),
                Entry::Vacant(new) => new.insert(self.source(write)?).clone(),
            })
        };
        let generation = match generation {
            None | Some(0) => None,
            Some(generation) => {
                let write =
                    *self.state.generations().get(&generation).ok_or(DbError::DamagedDatabase)?;
                Some(change(write)?.0)
            }
        };
        let mut setters = BTreeMap::new();
        for column in columns {
            let Some(cell) = self.state.cells().get(column) else {
                continue;
            };
            let (change, version) = change(cell.write)?;
            let original = source_names::column(
                self.db,
                self.version,
                &self.row.table,
                column,
                version,
                &change.row.table,
            )?
            .ok_or(DbError::DamagedDatabase)?;
            setters.insert(column.clone(), CellSource { change, column: original });
        }
        Ok(WriteSources { generation, setters })
    }

    /// The columns with recorded evidence.
    pub fn cells(&self) -> impl Iterator<Item = &String> {
        self.state.cells().keys()
    }
}

/// Capture the actual setters in the author's pre-write merge state. A
/// delete carries the cells it replaces as their setters wrote them, never a
/// displayed substitution such as a stale reference's NULL. An insert or update
/// carries no replaced value.
pub fn authored(
    db: &StoreSql,
    call: &StoreCall<'_>,
    store: &MergeStore<'_>,
    row: RowId,
    change: Change<Value>,
) -> Result<RowChange, DbError> {
    authored_over(db, call, store.row(&row)?.state, change)
}

/// [`authored`] over the pre-write merge state `state`, of its own row.
pub fn authored_over(
    db: &StoreSql,
    call: &StoreCall<'_>,
    state: coven_merge::RowState<Value>,
    change: Change<Value>,
) -> Result<RowChange, DbError> {
    let row = state.row().clone();
    let old = match change.operation {
        Operation::Delete => state
            .cells()
            .iter()
            .map(|(column, cell)| (column.clone(), cell.value.value.clone()))
            .collect(),
        Operation::Insert(_) | Operation::Update(_) => BTreeMap::new(),
    };
    let pre = PreWrite::over(db, call, state)?;
    let replaced = pre.cells().filter(|column| match &change.operation {
        Operation::Insert(_) => false,
        Operation::Update(columns) => columns.contains_key(*column),
        Operation::Delete => true,
    });
    Ok(RowChange {
        row,
        sources: pre.sources(Some(change.generation), replaced)?,
        change,
        old,
        creator: None,
        execution: Default::default(),
    })
}

/// The pre-write sources a row's operations used beyond its net change's own
/// sources (§9.5, D5): the generation the first operation started from, and the
/// setter of each pre-write cell an operation replaced before the row's
/// incarnation ended. Cells this write itself set are not sources.
pub fn executed(
    db: &StoreSql,
    call: &StoreCall<'_>,
    store: &MergeStore<'_>,
    row: &RowId,
    steps: Vec<coven_format::write::Step>,
    net: Option<&WriteSources>,
) -> Result<coven_format::write::Execution, DbError> {
    let Some(first) = steps.first() else {
        return Ok(Default::default());
    };
    let pre = PreWrite::new(db, call, store, row.clone())?;
    let mut remaining: std::collections::BTreeSet<String> = pre.cells().cloned().collect();
    let mut replaced = std::collections::BTreeSet::new();
    for step in &steps {
        match &step.change.operation {
            Operation::Update(columns) => {
                for column in columns.keys() {
                    if remaining.remove(column) {
                        replaced.insert(column.clone());
                    }
                }
            }
            Operation::Delete => replaced.append(&mut remaining),
            Operation::Insert(_) => remaining.clear(),
        }
    }
    let generation = match net {
        Some(net) if net.generation.is_some() => None,
        _ => Some(first.change.generation),
    };
    let replaced =
        replaced.iter().filter(|column| !net.is_some_and(|net| net.setters.contains_key(*column)));
    let sources = pre.sources(generation, replaced)?;
    Ok(coven_format::write::Execution { steps, sources })
}

/// Check the sources that a record of the write of `header` names: each is a
/// change the write had read, of the same row, and one that counts has the
/// table and the column it is named for.
pub fn validate(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    record: PartRecord<'_>,
) -> Result<(), DbError> {
    if let PartRecord::Change(row) = record {
        check_sources(db, call, header, &row.row, &row.sources)?;
    }
    check_sources(db, call, header, record.row(), &record.execution().sources)
}

/// Whether `earlier` is in the authored past of the write `header` heads:
/// the slots through its `read_through`, and its device's earlier writes
/// (§7.1). A landed write whose entry this device forgot was read: its
/// entry goes only once every write still to be judged has read past its
/// slot (§16.7).
pub fn had_read(
    db: &StoreSql,
    header: &WriteHeader,
    earlier: coven_merge::WriteId,
) -> Result<bool, DbError> {
    let stored = coven_database_base::write_metadata::stored_write(db, earlier)?;
    had_read_stored(db, header, earlier, stored.as_ref())
}

/// [`had_read`] of the write `earlier`, whose stored row is `stored`.
fn had_read_stored(
    db: &StoreSql,
    header: &WriteHeader,
    earlier: WriteId,
    stored: Option<&StoredWrite>,
) -> Result<bool, DbError> {
    let slot = match stored {
        Some(stored) => stored.slot,
        None if coven_database_base::write_metadata::landed(db, earlier)? => return Ok(true),
        None => None,
    };
    Ok(coven_merge::had_read(header.position, header.read_through, earlier, slot))
}

/// Each record of `part` encoded, which validates it: the bytes a record is
/// retained and queued as, produced once for a write. A merge error is the
/// write's own invalid change.
pub fn encode_records(
    header: &WriteHeader,
    part: &coven_format::write::WritePart,
) -> Result<Vec<Vec<u8>>, DbError> {
    part.encode_records().map_err(|error| match error {
        coven_format::Error::Merge(error) => {
            DbError::InvalidWrite { write: header.position, error }
        }
        error => error.into(),
    })
}

/// Check that `sources` name only changes that the write of `header` had read,
/// each of `row`: its key and audience, and, for one that counts, its table and
/// the setter's column under the schema names. No more is read of a source that
/// doesn't count, since devices forget what they kept of it at different slots.
/// A rebuild's database can be at an older version than the write, and then has
/// none of its schema's names to check them by: it keeps the write's changes as
/// lost values (§18.3). A change that several cells name is looked up once.
fn check_sources(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    row: &RowId,
    sources: &WriteSources,
) -> Result<(), DbError> {
    let mut named = BTreeMap::new();
    for source in sources.changes() {
        if let Entry::Vacant(new) = named.entry(source) {
            let stored = coven_database_base::write_metadata::stored_write(db, source.write)?;
            if !had_read_stored(db, header, source.write, stored.as_ref())? {
                return Err(invalid("write source is outside authored past"));
            }
            new.insert(stored);
        }
    }
    let named_here = header.schema_version
        <= coven_database_base::transaction_constants::schema_version(db, call)?;
    // The schema version of each source that counts.
    let mut versions = BTreeMap::new();
    for (source, stored) in named {
        if source.row.key != row.key || source.row.audience != row.audience {
            return Err(invalid("source row identity"));
        }
        if !named_here
            || !past_changes::standing::counts_stored(db, call, header, source, stored.as_ref())?
        {
            continue;
        }
        let version = stored.ok_or(DbError::DamagedDatabase)?.schema_version;
        let table = source_names::table(db, version, &source.row.table, header.schema_version)?;
        if table.as_ref() != Some(&row.table) {
            return Err(invalid("source row identity"));
        }
        versions.insert(source, version);
    }
    for (column, source) in &sources.setters {
        let Some(&version) = versions.get(&source.change) else {
            continue;
        };
        let named = source_names::column(
            db,
            version,
            &source.change.row.table,
            &source.column,
            header.schema_version,
            &row.table,
        )?;
        if named.as_ref() != Some(column) {
            return Err(invalid("source cell identity"));
        }
    }
    Ok(())
}
