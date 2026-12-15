//! Histories and result adapters shared by the database/Lean differentials.
pub use coven_database_base::lean_test_utils::{run_lean, sort_frozen};
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::value::Value as Scalar;
use coven_format::write::{RowChange, WriteDisposition, WriteHeader, WritePart, WriteRecord};
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, Change, ColumnValue, Operation, RowId, Timestamp, Write, WriteId};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsStr;

pub const SCHEMA: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT)";
pub fn tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("rows", RowIdentity::SharedKey)]
}
/// Every case in one Lean process: the sequence runner's `batch` answers one
/// result per case, in order.
pub fn run_lean_batch(runner: &OsStr, cases: Vec<Value>) -> Vec<Value> {
    let count = cases.len();
    let mut answers = match run_lean(runner, &serde_json::json!({"kind": "batch", "cases": cases}))
    {
        Value::Array(answers) => answers,
        other => panic!("one answer per case, not {other}"),
    };
    assert_eq!(answers.len(), count);
    answers.iter_mut().for_each(sort_frozen);
    answers
}

// Deterministic xorshift and causal-order sampling, as in the core differential,
// operating on format records rather than the core's string-valued writes.
pub struct Generator(u64);
impl Generator {
    pub fn new(seed: u64) -> Self {
        Self(seed + 1)
    }
    pub fn pick(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}
pub fn merge_write(record: &WriteRecord, earlier: &[WriteRecord]) -> Write<Scalar> {
    Write {
        id: record.header.position,
        timestamp: record.header.timestamp,
        had_read: earlier
            .iter()
            .enumerate()
            .filter(|(slot, r)| {
                (*slot as u64) < record.header.read_through
                    || (r.header.position.device == record.header.position.device
                        && r.header.position.number < record.header.position.number)
            })
            .map(|(_, r)| r.header.position)
            .collect(),
        changes: record
            .parts
            .iter()
            .flat_map(|p| &p.rows)
            .map(|r| (r.row.clone(), r.change.clone()))
            .collect(),
    }
}
pub fn row(n: usize) -> RowId {
    crate::test_support::store_row("rows", &n.to_string())
}
pub fn insert(n: u64, r: usize) -> WriteRecord {
    let position = WriteId { device: DeviceId(100 + n), number: 1 };
    WriteRecord {
        header: WriteHeader {
            position,
            timestamp: Timestamp::new(n + 1, 0, position.device).unwrap(),
            read_through: 0,
            schema_version: 1,
            disposition: WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            executions: Vec::new(),
            audience: Audience::Store,
            rows: vec![RowChange {
                creator: None,
                execution: Default::default(),
                row: row(r),
                change: Change {
                    generation: 0,
                    operation: Operation::Insert(
                        [("id", r.to_string()), ("a", format!("a{n}")), ("b", format!("b{n}"))]
                            .into_iter()
                            .map(|(c, value)| {
                                (
                                    c.into(),
                                    ColumnValue {
                                        value: Scalar::Text(value),
                                        parents: BTreeMap::new(),
                                    },
                                )
                            })
                            .collect(),
                    ),
                },
                old: BTreeMap::new(),
                sources: coven_format::write_sources::WriteSources {
                    generation: None,
                    setters: BTreeMap::new(),
                },
            }],
            dismissals: Vec::new(),
        }],
    }
}

pub fn stamp(ts: Timestamp) -> u128 {
    ((ts.milliseconds() as u128) << 80) | ((ts.counter() as u128) << 64) | ts.device().0 as u128
}

/// Run the Lean model's runner on one input and read its answer.
pub fn lean_model(runner: &std::ffi::OsStr, input: serde_json::Value) -> serde_json::Value {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut child = Command::new(runner)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}
