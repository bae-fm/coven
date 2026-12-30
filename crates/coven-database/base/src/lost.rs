//! Decoding the durable lost-value fields into the read API.

use crate::write_encoding::decoded;
use crate::{DbError, RowKey, Slot, WriteId};
use coven_format::{
    loss::{Loss, LossCause, LossValues},
    merge_fields,
};
use coven_merge::Rule;
use sqlive::rusqlite::types::Value;

/// SQLite sorts without collecting a row's potentially unbounded loss history.
/// Escape names so their byte order matches the format's logical key order.
pub fn sort_key(column: Option<String>, setter: &[u8]) -> sqlive::rusqlite::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    match column {
        Some(column) => {
            bytes.push(0);
            sort_name(&mut bytes, &column);
            bytes.extend_from_slice(setter);
        }
        None => {
            let setters = decoded(merge_fields::decode_setters(setter))?;
            bytes.push(1);
            for (name, write) in setters {
                bytes.push(1);
                sort_name(&mut bytes, &name);
                bytes.extend_from_slice(&write.device.0.to_be_bytes());
                bytes.extend_from_slice(&write.number.to_be_bytes());
            }
            bytes.push(0);
        }
    }
    Ok(bytes)
}

/// Append `name` to `bytes` as coven orders lost values by name.
pub fn sort_name(bytes: &mut Vec<u8>, name: &str) {
    for byte in name.bytes() {
        bytes.extend_from_slice(&[1, byte]);
    }
    bytes.push(0);
}

/// One durable lost cell or removed row.
#[derive(Clone, Debug, PartialEq)]
pub struct LostValue {
    /// The application's table.
    pub table: String,
    /// The row's primary key.
    pub key: RowKey,
    /// The displaced cell or removed row's cells.
    pub lost: Lost,
    /// What replaced these values.
    pub replaced_by: Replacement,
    /// Old-shape values kept independently of the current schema (§18.7).
    /// Their table or columns may no longer exist; dismissal still works.
    pub frozen: bool,
    /// What was lost: a removed row or acknowledged losses.
    pub target: LossTarget,
}

/// What a lost-value record is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LossTarget {
    /// A row taken out, at this generation.
    Removed {
        /// The row.
        row: coven_merge::RowId,
        /// The generation the removal was of.
        generation: u64,
    },
    /// Losses the app has dismissed.
    Acknowledgements(Vec<coven_format::dismissal::Dismissal>),
}

/// Values retained when a cell loses or a row is removed.
#[derive(Clone, Debug, PartialEq)]
pub enum Lost {
    /// One displaced cell.
    Cell(LostCell),
    /// Every retained column, with its own setter.
    Row(Vec<LostCell>),
}

/// One retained value and the write that set it.
#[derive(Clone, Debug, PartialEq)]
pub struct LostCell {
    /// The column's name.
    pub column: String,
    /// The SQLite value as written, without foreign-key null substitution.
    pub value: Value,
    /// The write that set this cell.
    pub set_by: WriteId,
}

/// The write, rules, breaking schema version, dropped data or refused
/// permission responsible for a loss.
#[derive(Clone, Debug, PartialEq)]
pub enum Replacement {
    /// A write that had not read the displaced value.
    Write(WriteId),
    /// All removal rules holding for the row.
    Rules(Vec<RemovalRule>),
    /// A breaking schema change the write had not read.
    SchemaChange {
        /// The schema version reached by the breaking change.
        version: u32,
    },
    /// This original row change used dropped data (§9.5, §14.1). Sources name
    /// generation/setter changes, additional direct-execution sources, then
    /// verified foreign-key causes (§9.6), in authored role/execution order,
    /// with repeats. Row identity distinguishes several causes in the same
    /// write. An empty delete still names its write.
    DataDependency {
        /// The write containing this row change.
        write: WriteId,
        /// The failed sources, in role order.
        sources: Vec<ChangeSource>,
    },
    /// A member's row change lacked permission; other changes may apply (§9.6).
    NotAuthorized {
        /// The write containing this row change.
        write: WriteId,
        /// Why it was refused.
        reason: RowAuthorizationFailure,
    },
}

/// Why a member's row change was refused (§9.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowAuthorizationFailure {
    /// A direct target belongs to this member, or a foreign target had no
    /// valid foreign-key derivation from an authorized direct change.
    NotOwner {
        /// The member whose write created the row.
        owner: coven_foundation::id_source::MemberId,
    },
    /// A direct target is in a table limited to admins, and the write's
    /// author was no admin in the state just before its slot.
    NotAdmin,
    /// The proposed derived payload differs from the reconstructed schema effect.
    InvalidForeignKeyEffect,
}

/// An original row change or direct execution target used as data (§9.5, §9.6).
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeSource {
    /// The write containing it.
    pub write: WriteId,
    /// Its original table name, before any conversion.
    pub table: String,
    /// The row's primary key.
    pub key: RowKey,
    /// The row's audience.
    pub audience: coven_merge::Audience,
}

/// A rule responsible for a removed row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemovalRule {
    /// A reference to an absent, stale or removed parent.
    ForeignKey {
        /// The referencing columns, in constraint order.
        columns: Vec<String>,
        /// The referenced table.
        parent: String,
        /// The referenced columns, in constraint order.
        parent_columns: Vec<String>,
    },
    /// A failed CHECK.
    Check {
        /// The constraint's name.
        constraint: String,
    },
    /// A generated column that is NOT NULL and NULL, of another type than it
    /// declares in a STRICT table, or whose expression fails (§9.3).
    GeneratedColumn {
        /// The column's name.
        column: String,
    },
    /// An index whose term or condition fails with an SQL error (§9.3).
    Index {
        /// The index's name.
        name: String,
    },
    /// The row belongs to a deleted circle.
    DeletedCircle {
        /// The kept entry responsible for the deletion.
        entry: Slot,
    },
    /// The same key is shown from another audience.
    OtherAudience,
    /// A competing row won the unique values.
    Unique {
        /// Column names or expression text, in constraint order.
        terms: Vec<String>,
        /// The WHERE expression of a partial constraint.
        partial: Option<String>,
    },
}

impl LostValue {
    /// The lost value `record` holds.
    pub fn from_record(record: Loss) -> Result<Self, DbError> {
        let key = RowKey::decode(&record.row.key)?;
        let cell = |column, cell: coven_merge::Cell<coven_format::value::Value>| LostCell {
            column,
            value: crate::write_encoding::sql_value(&cell.value.value),
            set_by: cell.write,
        };
        let lost = match record.values {
            LossValues::Cell { column, cell: value } => Lost::Cell(cell(column, value)),
            LossValues::Row(cells) => {
                Lost::Row(cells.into_iter().map(|(column, value)| cell(column, value)).collect())
            }
        };
        let original = record.cause.change_write();
        let replaced_by = match record.cause {
            LossCause::Write(write) => Replacement::Write(write),
            LossCause::Rules(rules) => Replacement::Rules(
                rules
                    .into_iter()
                    .map(|rule| match rule {
                        Rule::ForeignKey(key) => RemovalRule::ForeignKey {
                            columns: key.columns.0,
                            parent: key.parent,
                            parent_columns: key.parent_columns.0,
                        },
                        Rule::Unique(constraint) => RemovalRule::Unique {
                            terms: constraint.terms,
                            partial: constraint.partial,
                        },
                        Rule::Check(constraint) => RemovalRule::Check { constraint },
                        Rule::GeneratedColumn(column) => RemovalRule::GeneratedColumn { column },
                        Rule::Index(name) => RemovalRule::Index { name },
                        Rule::DeletedCircle(entry) => RemovalRule::DeletedCircle { entry },
                        Rule::OtherAudience => RemovalRule::OtherAudience,
                    })
                    .collect(),
            ),
            LossCause::Excluded { version, .. } => Replacement::SchemaChange { version },
            LossCause::Dependency { write, sources } => Replacement::DataDependency {
                write,
                sources: sources
                    .into_iter()
                    .map(|source| {
                        Ok(ChangeSource {
                            write: source.write,
                            key: RowKey::decode(&source.row.key)?,
                            table: source.row.table,
                            audience: source.row.audience,
                        })
                    })
                    .collect::<Result<_, DbError>>()?,
            },
            LossCause::NotAuthorized { write, reason } => Replacement::NotAuthorized {
                write,
                reason: match reason {
                    coven_format::loss::AuthorizationFailure::NotOwner { owner } => {
                        RowAuthorizationFailure::NotOwner { owner }
                    }
                    coven_format::loss::AuthorizationFailure::NotAdmin => {
                        RowAuthorizationFailure::NotAdmin
                    }
                    coven_format::loss::AuthorizationFailure::InvalidForeignKeyEffect => {
                        RowAuthorizationFailure::InvalidForeignKeyEffect
                    }
                },
            },
        };
        let row = record.row;
        let frozen = record.frozen;
        let target = if matches!(replaced_by, Replacement::Rules(_)) && !frozen {
            LossTarget::Removed { row: row.clone(), generation: record.generation }
        } else {
            let cells = match &lost {
                Lost::Cell(cell) => std::slice::from_ref(cell),
                Lost::Row(cells) => cells,
            };
            LossTarget::Acknowledgements(if cells.is_empty() {
                vec![coven_format::dismissal::Dismissal {
                    row: row.clone(),
                    target: coven_format::dismissal::DismissalTarget::EmptyRow,
                    write: original.expect("an empty frozen loss names its original change"),
                }]
            } else {
                cells
                    .iter()
                    .map(|cell| coven_format::dismissal::Dismissal {
                        row: row.clone(),
                        target: coven_format::dismissal::DismissalTarget::Cell(cell.column.clone()),
                        write: cell.set_by,
                    })
                    .collect()
            })
        };
        Ok(LostValue { table: row.table, key, lost, replaced_by, frozen, target })
    }
}
