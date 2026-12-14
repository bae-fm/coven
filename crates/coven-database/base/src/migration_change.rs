//! App-facing conversion values retain the identity and references of their source columns.

use crate::migration_names::MigrationMatch;
use crate::schema::{Schema, TableSchema};
use crate::write_encoding::{sql_value, value};
use crate::{DbError, RowKey};
use coven_format::value::Value as WireValue;
use coven_format::write::RowChange as WrittenRow;
use coven_merge::{ColumnValue, ForeignKey, Operation, Parent};
use sqlive::rusqlite::types::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

type WriteConversion = dyn Fn(&mut crate::RowChange) -> Result<(), DbError> + Send + Sync;

/// What a breaking migration does with received late old-version writes.
#[derive(Clone)]
pub enum OldWrites {
    /// Convert eligible changes without rewriting their original upload records.
    Convert(Arc<WriteConversion>),
    /// Keep each original change as a frozen schema loss; never discard its values.
    Drop,
}

/// One row change of a waiting write (E13).
#[derive(Clone, Debug, PartialEq)]
pub struct RowChange {
    /// The table being changed.
    pub table: String,
    /// The row's primary key.
    pub key: RowKey,
    /// The row operation.
    pub op: ChangeOp,
    /// The columns an insert or update writes, or the cells a delete removes.
    pub columns: Vec<ColumnChange>,
    original: WrittenRow,
}

impl RowChange {
    /// Rename a column, carrying its original references with it.
    pub fn rename_column(&mut self, from: &str, to: &str) {
        for column in &mut self.columns {
            if column.name == from {
                column.name = to.to_owned();
            }
            if let Some(source) = &mut column.source {
                for name in source.renames.values_mut() {
                    if name == from {
                        *name = to.to_owned();
                    }
                }
                source.renames.insert(from.to_owned(), to.to_owned());
            }
        }
    }

    /// The change `row` records, in the names of `schema`.
    pub fn read(row: &WrittenRow, schema: &Schema) -> Result<Self, DbError> {
        let table = table(schema, &row.row.table)?;
        // An insert or update shows the values it writes; a delete, the
        // cells it removes. An update carries no value it replaced (D5.5).
        let (op, values) = match &row.change.operation {
            Operation::Insert(columns) => (ChangeOp::Insert, written(columns)),
            Operation::Update(columns) => (ChangeOp::Update, written(columns)),
            Operation::Delete => (
                ChangeOp::Delete,
                row.old.iter().map(|(name, value)| (name, value, None)).collect(),
            ),
        };
        let columns = values
            .into_iter()
            .map(|(name, value, parents)| {
                let value = sql_value(value);
                let constraints = references(table, name, schema)?;
                let reference = (!constraints.is_empty()).then(|| ReferenceColumn {
                    constraints,
                    value: value.clone(),
                    parents: parents.cloned().unwrap_or_default(),
                });
                Ok(ColumnChange {
                    name: name.clone(),
                    value,
                    source: Some(ColumnSource {
                        name: name.clone(),
                        reference,
                        renames: BTreeMap::new(),
                    }),
                })
            })
            .collect::<Result<_, DbError>>()?;
        Ok(Self {
            table: row.row.table.clone(),
            key: RowKey::decode(&row.row.key)?,
            op,
            columns,
            original: row.clone(),
        })
    }

    /// This change as a row of `schema`, its columns renamed by `names`.
    pub fn write(&self, schema: &Schema, names: &MigrationMatch) -> Result<WrittenRow, DbError> {
        let original = &self.original;
        let table = table(schema, &self.table)?;
        let renames = self.sources().map(|(a, b)| (a.to_owned(), b.to_owned())).collect();
        let mut reference_sources = std::collections::BTreeSet::new();
        let mut old = BTreeMap::new();
        let mut new = BTreeMap::new();
        let mut columns_seen = std::collections::BTreeSet::new();
        for column in &self.columns {
            if !columns_seen.insert(&column.name) {
                return Err(DbError::MigrationDuplicateColumn {
                    table: self.table.clone(),
                    column: column.name.clone(),
                });
            }
            if !table.columns.iter().any(|c| c.name == column.name) {
                return Err(DbError::MigrationColumnMissing {
                    table: self.table.clone(),
                    column: column.name.clone(),
                });
            }
            let reference = column.source.as_ref().and_then(|source| source.reference.as_ref());
            let constraints = references(table, &column.name, schema)?;
            if reference.is_some_and(|r| r.value != column.value)
                || (!constraints.is_empty() && reference.is_none())
            {
                return Err(reference_error(&self.table, &column.name));
            }
            if let Some(reference) = reference {
                let mapped = reference
                    .constraints
                    .iter()
                    .filter_map(|key| names.foreign_key(&original.row.table, key, Some(&renames)))
                    .collect::<Vec<_>>();
                if constraints.iter().any(|key| !mapped.contains(key))
                    || (!constraints.is_empty()
                        && !reference_sources
                            .insert(&column.source.as_ref().expect("reference source").name))
                {
                    return Err(reference_error(&self.table, &column.name));
                }
            }
            let written = value((&column.value).into())?;
            if self.op == ChangeOp::Delete {
                old.insert(column.name.clone(), written);
            } else {
                let parents = match reference {
                    Some(reference) => rename_parents(
                        &reference.parents,
                        &original.row.table,
                        &renames,
                        names,
                        &constraints,
                    )?,
                    None => BTreeMap::new(),
                };
                new.insert(column.name.clone(), ColumnValue { value: written, parents });
            }
        }
        let key: Vec<_> =
            self.key.values().iter().map(|v| value(v.into())).collect::<Result<_, _>>()?;
        coven_format::key::encode_key(&key)?;
        let primary = table
            .indices
            .iter()
            .find(|index| index.primary)
            .ok_or_else(|| DbError::MigrationPrimaryKeyMissing { table: self.table.clone() })?;
        if key.len() != primary.columns.len() {
            return Err(DbError::MigrationKeyArity {
                table: self.table.clone(),
                expected: primary.columns.len(),
                actual: key.len(),
            });
        }
        let original_op = match original.change.operation {
            Operation::Insert(_) => ChangeOp::Insert,
            Operation::Update(_) => ChangeOp::Update,
            Operation::Delete => ChangeOp::Delete,
        };
        let key = crate::write_rows::equality_key(&key)?;
        if self.op != original_op
            || key != original.row.key
            || names.tables.get(&original.row.table) != Some(&table.name)
        {
            return Err(coven_format::Error::Invalid {
                field: "converted row identity or operation",
                rule: coven_format::error::Rule::ColumnOperation,
            }
            .into());
        }
        Ok(WrittenRow {
            row: coven_merge::RowId {
                table: table.name.clone(),
                key,
                audience: original.row.audience.clone(),
            },
            change: coven_merge::Change {
                generation: original.change.generation,
                operation: match self.op {
                    ChangeOp::Insert => Operation::Insert(new),
                    ChangeOp::Update => Operation::Update(new),
                    ChangeOp::Delete => Operation::Delete,
                },
            },
            old,
            sources: coven_format::write_sources::WriteSources {
                generation: original.sources.generation.clone(),
                setters: original
                    .sources
                    .setters
                    .iter()
                    .filter_map(|(name, source)| {
                        let mapped = self
                            .columns
                            .iter()
                            .find(|c| c.source.as_ref().is_some_and(|s| s.name == *name));
                        match mapped {
                            Some(column) => Some((column.name.clone(), source.clone())),
                            None if self.op == ChangeOp::Delete => {
                                Some((name.clone(), source.clone()))
                            }
                            None => None,
                        }
                    })
                    .collect(),
            },
            // A converted copy keeps naming the original creation it copied.
            // Operations stay in the original record, which owner and
            // foreign-key checks read before conversion (§18.6).
            creator: original.creator.clone(),
            execution: Default::default(),
        })
    }

    /// Each column of this change with the column its value came from.
    pub fn sources(&self) -> impl Iterator<Item = (&str, &str)> {
        self.columns.iter().flat_map(|c| {
            c.source.iter().flat_map(move |s| {
                s.renames
                    .iter()
                    .map(|(from, to)| (from.as_str(), to.as_str()))
                    .chain(std::iter::once((s.name.as_str(), c.name.as_str())))
            })
        })
    }
}

/// The operation a waiting write performs on a row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeOp {
    /// Insert the row.
    Insert,
    /// Change columns of the row.
    Update,
    /// Delete the row.
    Delete,
}

/// One column of a change, retaining its original parent generations privately.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnChange {
    /// The column name.
    pub name: String,
    /// The value an insert or update writes, or the cell a delete removes.
    /// `Value::Null` is SQL NULL. An update shows no value it replaced.
    pub value: Value,
    source: Option<ColumnSource>,
}

#[derive(Clone, Debug, PartialEq)]
struct ColumnSource {
    name: String,
    reference: Option<ReferenceColumn>,
    renames: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq)]
struct ReferenceColumn {
    constraints: Vec<ForeignKey>,
    value: Value,
    parents: BTreeMap<ForeignKey, Parent>,
}

impl ColumnChange {
    /// A column the conversion adds; it carries no references.
    pub fn new(name: impl Into<String>, value: Value) -> Self {
        Self { name: name.into(), value, source: None }
    }
}

/// Each column an insert or update writes, with its value and parents.
pub type Written<'a> = Vec<(&'a String, &'a WireValue, Option<&'a BTreeMap<ForeignKey, Parent>>)>;

/// The values `columns` write, by column.
pub fn written(columns: &BTreeMap<String, ColumnValue<WireValue>>) -> Written<'_> {
    columns.iter().map(|(name, column)| (name, &column.value, Some(&column.parents))).collect()
}

/// The table `name` of `schema`.
pub fn table<'a>(schema: &'a Schema, name: &str) -> Result<&'a TableSchema, DbError> {
    schema
        .tables
        .get(&name.to_ascii_lowercase())
        .ok_or_else(|| DbError::MigrationTableMissing { table: name.into() })
}

/// The foreign keys of `source` that include the column `name`.
pub fn references(
    source: &TableSchema,
    name: &str,
    schema: &Schema,
) -> Result<Vec<ForeignKey>, DbError> {
    source
        .foreign_keys_of(name)
        .map(|fk| {
            table(schema, &fk.target)?;
            Ok(schema.foreign_key(source, fk))
        })
        .collect()
}

/// `parents` under the keys that `renames` and `names` give them.
pub fn rename_parents(
    parents: &BTreeMap<ForeignKey, Parent>,
    source_table: &str,
    renames: &BTreeMap<String, String>,
    names: &MigrationMatch,
    constraints: &[ForeignKey],
) -> Result<BTreeMap<ForeignKey, Parent>, DbError> {
    let mut renamed = BTreeMap::new();
    for (key, parent) in parents {
        let Some(identity) = names.foreign_key(source_table, key, Some(renames)) else {
            continue;
        };
        if !constraints.contains(&identity) {
            continue;
        }
        let mut parent = parent.clone();
        parent.row.table = identity.parent.clone();
        match renamed.entry(identity) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(parent);
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                return Err(DbError::MigrationReferenceCollision {
                    table: source_table.into(),
                    reference: entry.key().clone(),
                })
            }
        }
    }
    Ok(renamed)
}

/// The error for a converted value in `column` that names no row.
pub fn reference_error(table: &str, column: &str) -> DbError {
    DbError::MigrationReference { table: table.to_owned(), column: column.to_owned() }
}
