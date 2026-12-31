//! The tables of a snapshot's staging and the rows its records become in them
//! (§16.2). A row is encoded once: the bytes that staging hashes are the bytes
//! that its insert binds.

use coven_database_base::snapshot_error::StagedDigest;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::{STAGED_WRITES, STAGE_WRITE};
use coven_database_domains::staging::snapshot_layout::{staged_table_name, SnapshotLayout};
use sqlive::rusqlite::types::{ToSqlOutput, ValueRef};
use sqlive::rusqlite::{params_from_iter, ToSql};

/// A staging's tables beside those of its rows, which come before them in the
/// order that [`StagedTables`] has.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Beside {
    Generations,
    Columns,
    Listed,
    Past,
    Creations,
    Losses,
    Records,
    /// The applied writes, in the table that every staging shares.
    Writes,
}

/// How a staging declares one of its tables.
struct Declared {
    name: &'static str,
    /// Each column's name and what follows it in the declaration.
    columns: &'static [(&'static str, &'static str)],
    key: &'static str,
}

/// The tables that [`Beside`] names but the last, in its order. A row's values
/// are in the order of the columns. Each table is sorted by the row, or the
/// section, that its records are of, and then by the snapshot's own order, so
/// reading a table back gives its rows in the order that staging wrote them.
/// None has a column for the audience: a staging has one, its header's. A past
/// change's own entry has an empty column name and foreign key, and the entries
/// of its references have theirs.
const BESIDE: [Declared; 7] = [
    Declared {
        name: "generations",
        columns: &[
            ("table_name", "TEXT NOT NULL"),
            ("key", "BLOB NOT NULL"),
            ("generation", "BLOB NOT NULL"),
            ("device", "BLOB NOT NULL"),
            ("number", "BLOB NOT NULL"),
        ],
        key: "table_name,key,generation",
    },
    Declared {
        name: "columns",
        columns: &[("table_name", "TEXT NOT NULL"), ("column_name", "TEXT NOT NULL")],
        key: "table_name,column_name",
    },
    Declared {
        name: "listed",
        columns: &[("table_name", "TEXT NOT NULL"), ("key", "BLOB NOT NULL")],
        key: "table_name,key",
    },
    Declared {
        name: "past",
        columns: &[
            ("table_name", "TEXT NOT NULL"),
            ("key", "BLOB NOT NULL"),
            ("position", "INTEGER NOT NULL"),
            ("device", "BLOB NOT NULL"),
            ("number", "BLOB NOT NULL"),
            ("column_name", "TEXT NOT NULL"),
            ("foreign_key", "BLOB NOT NULL"),
            ("ended", "BLOB NOT NULL"),
            ("incarnation", "BLOB"),
            ("reference", "BLOB"),
        ],
        key: "table_name,key,position",
    },
    Declared {
        name: "creations",
        columns: &[
            ("table_name", "TEXT NOT NULL"),
            ("key", "BLOB NOT NULL"),
            ("write_id", "BLOB NOT NULL"),
            ("creator", "BLOB"),
        ],
        key: "table_name,key",
    },
    Declared {
        name: "losses",
        columns: &[
            ("table_name", "TEXT NOT NULL"),
            ("key", "BLOB NOT NULL"),
            ("position", "INTEGER NOT NULL"),
            ("record", "BLOB NOT NULL"),
        ],
        key: "table_name,key,position",
    },
    Declared {
        name: "records",
        columns: &[
            ("section", "INTEGER NOT NULL"),
            ("position", "INTEGER NOT NULL"),
            ("record", "BLOB NOT NULL"),
        ],
        key: "section,position",
    },
];

/// One staging's number and the tables that hold its records on the input
/// connection: its rows' tables in the layout's order, then those beside them.
#[derive(Clone)]
pub(super) struct StagedTables {
    pub(super) id: i64,
    pub(super) names: Vec<String>,
}

impl StagedTables {
    /// Create the tables of the staging `id`.
    pub(super) fn create(db: &StoreSql, layout: &SnapshotLayout, id: i64) -> Result<Self, DbError> {
        let mut names = Vec::new();
        for table in &layout.tables {
            db.batch(&table.create_staged(id))?;
            names.push(table.staged(id));
        }
        for Declared { name, columns, key } in BESIDE {
            let name = staged_table_name(id, name);
            let columns: Vec<_> =
                columns.iter().map(|(column, kind)| format!("{column} {kind}")).collect();
            db.batch(&format!(
                "CREATE TEMP TABLE {}({},PRIMARY KEY({key})) WITHOUT ROWID",
                name.trim_start_matches("temp."),
                columns.join(",")
            ))?;
            names.push(name);
        }
        Ok(Self { id, names })
    }

    /// Where `table` is in the order of a staging's tables.
    pub(super) fn beside(layout: &SnapshotLayout, table: Beside) -> usize {
        layout.tables.len() + table as usize
    }
}

/// Drop a staging's tables whole.
pub(super) fn remove(db: &StoreSql, staging: &StagedTables) -> Result<(), DbError> {
    for table in &staging.names {
        db.batch(&format!("DROP TABLE {table}"))?;
    }
    coven_database_domains::history::snapshot_metadata::remove(db, staging.id)
}

/// Read back every record that `tables` hold and digest them, each table's
/// rows in the order of its key, which is the order staging wrote them in.
pub(super) fn digest(db: &StoreSql, tables: &StagedTables) -> Result<StagedDigest, DbError> {
    let mut digests = TableDigests::new(tables);
    let mut encoding = Vec::new();
    let mut table = |at: usize, select: &str, params: &[&dyn ToSql]| {
        db.for_each(select, params, |row| {
            encoding.clear();
            for column in 0..row.as_ref().column_count() {
                encode(row.get_ref(column)?, &mut encoding);
            }
            digests.0[at].update(&encoding);
            Ok::<_, DbError>(())
        })
    };
    for (at, name) in tables.names.iter().enumerate() {
        table(at, &format!("SELECT * FROM {name}"), &[])?;
    }
    table(tables.names.len(), &format!("{STAGED_WRITES} ORDER BY device,number"), &[&tables.id])?;
    Ok(digests.finish())
}

/// The statements that write one staging's rows, one for each of its tables.
pub(super) struct Inserts {
    staging: i64,
    statements: Vec<String>,
}

impl Inserts {
    pub(super) fn new(layout: &SnapshotLayout, staging: i64) -> Self {
        let insert = |table: &str, columns: &[String]| {
            format!(
                "INSERT INTO {}({}) VALUES({})",
                table,
                columns.join(","),
                vec!["?"; columns.len()].join(",")
            )
        };
        let rows =
            layout.tables.iter().map(|table| insert(&table.staged(staging), &table.staged_names()));
        let beside = BESIDE.iter().map(|Declared { name, columns, .. }| {
            let columns: Vec<_> = columns.iter().map(|(column, _)| (*column).to_owned()).collect();
            insert(&staged_table_name(staging, name), &columns)
        });
        Self { staging, statements: rows.chain(beside).chain([STAGE_WRITE.to_owned()]).collect() }
    }
}

/// Write `row` to its table by the statement of `inserts`.
pub(super) fn write_row(
    db: &StoreSql,
    inserts: &Inserts,
    row: StagedRow<'_>,
) -> Result<(), DbError> {
    // The stagings' shared table of applied writes names the staging first.
    let shared = row.table + 1 == inserts.statements.len();
    let staging = shared.then_some(ToSqlOutput::from(inserts.staging));
    let values = staging.into_iter().chain(row.values().map(ToSqlOutput::Borrowed));
    db.execute(&inserts.statements[row.table], params_from_iter(values))?;
    Ok(())
}

/// The digest of each of a staging's tables, as staging writes their rows or as
/// the disk gives them back.
pub(super) struct TableDigests(Vec<coven_crypto::ContentHasher>);

impl TableDigests {
    pub(super) fn new(tables: &StagedTables) -> Self {
        // A table is named for its staging; the digest names it without.
        let staging = format!("_coven_staged_{}_", tables.id);
        let names = tables.names.iter().map(|name| name.replacen(&staging, "", 1));
        let hashers = names.chain(["_coven_snapshot_writes".to_owned()]).map(|name| {
            let mut hasher = coven_crypto::ContentHasher::new();
            hasher.update(&(name.len() as u64).to_be_bytes());
            hasher.update(name.as_bytes());
            hasher
        });
        Self(hashers.collect())
    }

    /// Add the next row of its table.
    pub(super) fn add(&mut self, row: StagedRow<'_>) {
        self.0[row.table].update(row.bytes);
    }

    pub(super) fn finish(self) -> StagedDigest {
        let mut hasher = coven_crypto::ContentHasher::new();
        for table in self.0 {
            hasher.update(table.finish().as_bytes());
        }
        StagedDigest(*hasher.finish().as_bytes())
    }
}

/// Rows for a staging's tables, in the order that staging writes them.
#[derive(Default)]
pub(super) struct StagedRows {
    bytes: Vec<u8>,
    /// Each row's table and where its bytes end.
    rows: Vec<(usize, usize)>,
}

impl StagedRows {
    /// Add a row of the table at `table` in the order of a staging's tables.
    pub(super) fn add(&mut self, table: usize, values: &[&dyn ToSql]) -> Result<(), DbError> {
        for value in values {
            match value.to_sql()? {
                ToSqlOutput::Borrowed(value) => encode(value, &mut self.bytes),
                ToSqlOutput::Owned(value) => encode((&value).into(), &mut self.bytes),
                _ => {
                    return Err(DbError::Invariant {
                        what: "a staged row has values of SQLite's own types",
                    })
                }
            }
        }
        self.rows.push((table, self.bytes.len()));
        Ok(())
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = StagedRow<'_>> {
        let mut start = 0;
        self.rows.iter().map(move |&(table, end)| {
            let bytes = &self.bytes[start..end];
            start = end;
            StagedRow { table, bytes }
        })
    }
}

/// One of [`StagedRows`].
#[derive(Clone, Copy)]
pub(super) struct StagedRow<'a> {
    /// Its table's place in the order of a staging's tables.
    pub(super) table: usize,
    bytes: &'a [u8],
}

impl<'a> StagedRow<'a> {
    pub(super) fn values(self) -> impl Iterator<Item = ValueRef<'a>> {
        let mut bytes = self.bytes;
        std::iter::from_fn(move || (!bytes.is_empty()).then(|| decode(&mut bytes)))
    }
}

/// Add a value to `bytes`, under the tag of its type and with the length of a
/// text or a blob, so no two rows share an encoding.
fn encode(value: ValueRef<'_>, bytes: &mut Vec<u8>) {
    let mut sized = |tag, value: &[u8]| {
        bytes.push(tag);
        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
        bytes.extend_from_slice(value);
    };
    match value {
        ValueRef::Text(value) => sized(3, value),
        ValueRef::Blob(value) => sized(4, value),
        ValueRef::Null => bytes.push(0),
        ValueRef::Integer(value) => {
            bytes.push(1);
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        ValueRef::Real(value) => {
            bytes.push(2);
            bytes.extend_from_slice(&value.to_bits().to_be_bytes());
        }
    }
}

/// Take the next value that [`encode`] added.
fn decode<'a>(bytes: &mut &'a [u8]) -> ValueRef<'a> {
    fn take<'a>(bytes: &mut &'a [u8], length: usize) -> &'a [u8] {
        let (taken, rest) = bytes.split_at(length);
        *bytes = rest;
        taken
    }
    let number = |bytes: &mut &'a [u8]| {
        u64::from_be_bytes(take(bytes, 8).try_into().expect("eight bytes were taken"))
    };
    let sized = |bytes: &mut &'a [u8]| {
        let length = number(bytes) as usize;
        take(bytes, length)
    };
    match take(bytes, 1)[0] {
        0 => ValueRef::Null,
        1 => ValueRef::Integer(number(bytes).cast_signed()),
        2 => ValueRef::Real(f64::from_bits(number(bytes))),
        3 => ValueRef::Text(sized(bytes)),
        4 => ValueRef::Blob(sized(bytes)),
        tag => unreachable!("no value is encoded under the tag {tag}"),
    }
}
