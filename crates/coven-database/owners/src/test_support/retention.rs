//! Writes that record a file at coordinates a device stored, for tests of what
//! file retention protects.

use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
use coven_format::value::Value;
use coven_format::write::RowChange;
use coven_foundation::id_source::{DeviceId, FileId, ObjectId};
use coven_merge::Operation;
use std::collections::BTreeMap;

pub const FILES: &str = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY,file TEXT)";

pub fn files_table() -> SyncedTable {
    SyncedTable::new("t", RowIdentity::SharedKey).file_column(FileColumn::new("file"))
}

/// The one file's record id, which row `row` of `t` references.
pub const RECORD: FileId = FileId(uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0046));

/// Coordinates naming `object`, stored by `device`.
pub fn stored(device: u64, object: ObjectId, key: &str) -> Value {
    Value::Text(format!("file {device} {object} {}", key.repeat(32)))
}

pub fn insert(table: &str, key: &str, columns: Vec<(&str, Value)>) -> RowChange {
    use coven_merge::Change;
    RowChange {
        row: crate::test_support::store_row(table, key),
        creator: None,
        execution: Default::default(),
        change: Change {
            generation: 0,
            operation: Operation::Insert(
                columns
                    .into_iter()
                    .map(|(name, value)| (name.into(), coven_format::test_utils::column(value)))
                    .collect(),
            ),
        },
        old: BTreeMap::new(),
        sources: coven_format::write_sources::WriteSources {
            generation: None,
            setters: BTreeMap::new(),
        },
    }
}

/// A version-1 write by `device` at `time`: the record of `RECORD` at these
/// coordinates, and the row referencing it.
pub fn write(device: u64, time: u64, coordinates: Value) -> coven_format::write::WriteRecord {
    use coven_format::write::{WriteDisposition, WriteHeader, WritePart, WriteRecord};
    use coven_merge::{Audience, Timestamp, WriteId};
    let id = WriteId { device: DeviceId(device), number: 1 };
    let record = RECORD.0.to_string();
    WriteRecord {
        header: WriteHeader {
            position: id,
            timestamp: Timestamp::new(time, 0, id.device).unwrap(),
            read_through: 0,
            schema_version: 1,
            disposition: WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            audience: Audience::Store,
            dismissals: vec![],
            executions: vec![],
            rows: vec![
                insert(
                    "coven_files",
                    &record,
                    vec![
                        ("id", Value::Text(record.clone())),
                        ("audience", Value::Text(Audience::Store.to_string())),
                        ("size", Value::Integer(1)),
                        ("hash", Value::Blob(vec![3; 32])),
                        ("coordinates", coordinates),
                        ("namespace", Value::Text("files".into())),
                    ],
                ),
                insert(
                    "t",
                    "row",
                    vec![("id", Value::Text("row".into())), ("file", Value::Text(record))],
                ),
            ],
        }],
    }
}
