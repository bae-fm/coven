//! The tables of a snapshot's staging and the rows its records become in them
//! (§16.2). A row is encoded once: the bytes that staging hashes are the bytes
//! that its insert binds.

use coven_database_base::snapshot_error::StagedDigest;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::staging::snapshot_layout::{staged_table_name, SnapshotLayout};
pub(super) use coven_database_domains::staging::staged_tables::Beside;
use coven_database_domains::staging::staged_tables::{self, filed, Declared, BESIDE};
use coven_database_transactions::snapshots::snapshot_judging::{judge, Unjudged};
use sqlive::rusqlite::types::{ToSqlOutput, ValueRef};
use sqlive::rusqlite::{params_from_iter, Params, ToSql};

/// One staging's number and the tables that have its records, on the connection
/// that staged them: its rows' tables in the layout's order, then those beside
/// them.
#[derive(Clone)]
pub(super) struct StagedTables {
    pub(super) id: i64,
    pub(super) names: Vec<String>,
    /// The load whose staging file has the records, which the names are views
    /// of. None for temporary tables of the input connection.
    pub(super) load: Option<u64>,
}

impl StagedTables {
    /// Create the tables of the staging `id`, or its views of the staging file
    /// of the load `load`.
    pub(super) fn create(
        db: &StoreSql,
        layout: &SnapshotLayout,
        id: i64,
        load: Option<u64>,
    ) -> Result<Self, DbError> {
        match load {
            None => staged_tables::create(db, layout, id)?,
            Some(_) => staged_tables::create_views(db, layout, "main", id)?,
        }
        Ok(Self { id, names: staged_tables::names(layout, id), load })
    }

    /// How many of the tables, the first ones, have columns that staging works
    /// out of the rows.
    pub(super) fn computed(&self, layout: &SnapshotLayout) -> usize {
        self.load.map_or(0, |_| layout.tables.len())
    }

    /// Where `table` is in the order of a staging's tables.
    pub(super) fn beside(layout: &SnapshotLayout, table: Beside) -> usize {
        layout.tables.len() + table as usize
    }
}

/// The digests of what one staging has.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Digests {
    /// Of its records, which are the same for each staging of a snapshot's file,
    /// wherever its tables are.
    pub(super) records: StagedDigest,
    /// Of the columns that staging works out of its rows in a staging file. A
    /// default such as `CURRENT_TIMESTAMP` gives each staging another one.
    computed: StagedDigest,
}

/// Read back each record of `tables` and digest them, each table's rows in the
/// order of its key, which is the order staging wrote them in.
pub(super) fn digest(db: &StoreSql, tables: &StagedTables) -> Result<StagedDigest, DbError> {
    let mut digests = TableDigests::new(tables, 0);
    for (at, name) in tables.names.iter().enumerate() {
        read_back(db, &format!("SELECT * FROM {name}"), [], at, usize::MAX, &mut digests)?;
    }
    Ok(digests.finish().records)
}

/// [`digest`], with the digest of the computed columns that a staging file has.
pub(super) fn digests(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    tables: &StagedTables,
) -> Result<Digests, DbError> {
    let mut digests = TableDigests::new(tables, tables.computed(layout));
    for (at, name) in tables.names.iter().enumerate() {
        let (select, records) = match layout.tables.get(at) {
            Some(table) if tables.load.is_some() => {
                let mut columns = table.staged_names();
                let records = columns.len();
                columns.extend(table.computed_names(schema));
                let select = format!(
                    "SELECT {} FROM {} WHERE {}={} ORDER BY {}",
                    columns.join(","),
                    table.filed("main"),
                    table.staging(),
                    tables.id,
                    table.column("key")
                );
                (select, records)
            }
            _ => (format!("SELECT * FROM {name}"), usize::MAX),
        };
        read_back(db, &select, [], at, records, &mut digests)?;
    }
    Ok(digests.finish())
}

/// Add each row that `select` gives, run with `parameters`, of the table at `at`:
/// its first `records` columns are a record's, and the others computed.
fn read_back(
    db: &StoreSql,
    select: &str,
    parameters: impl Params,
    at: usize,
    records: usize,
    digests: &mut TableDigests,
) -> Result<(), DbError> {
    let mut encoding = Vec::new();
    db.for_each(select, parameters, |row| {
        let columns = row.as_ref().column_count();
        for (columns, hasher) in [
            (0..columns.min(records), Some(&mut digests.records[at])),
            (columns.min(records)..columns, digests.computed.get_mut(at)),
        ] {
            let Some(hasher) = hasher.filter(|_| !columns.is_empty()) else { continue };
            encoding.clear();
            for column in columns {
                encode(row.get_ref(column)?, &mut encoding);
            }
            hasher.update(&encoding);
        }
        Ok(())
    })
}

/// The statements that write one staging's rows, one for each of its tables.
pub(super) struct Inserts(Vec<String>);

impl Inserts {
    pub(super) fn new(layout: &SnapshotLayout, tables: &StagedTables) -> Self {
        let parameters = |count: usize| (1..=count).map(|number| format!("?{number}"));
        let insert = |table: &str, columns: Vec<String>, values: Vec<String>| {
            format!("INSERT INTO {table}({}) VALUES({})", columns.join(","), values.join(","))
        };
        let staging = tables.id.to_string();
        let filed_in = tables.load.is_some();
        let rows = layout.tables.iter().map(|table| {
            let mut columns = table.staged_names();
            let mut values: Vec<_> = parameters(columns.len()).collect();
            if !filed_in {
                return insert(&table.staged(tables.id), columns, values);
            }
            columns.extend([table.staging(), table.row()]);
            columns.extend(table.app_columns());
            // The row's number in its table comes after the record's values. The
            // audience, which they leave out, is before each value of a cell.
            values.extend([staging.clone(), format!("?{}", values.len() + 1)]);
            values.extend(table.app_values(|at| at));
            insert(&table.filed("main"), columns, values)
        });
        let beside = BESIDE.iter().map(|Declared { name, columns, .. }| {
            let mut names: Vec<_> =
                columns.iter().map(|(column, _)| (*column).to_owned()).collect();
            let mut values: Vec<_> = parameters(names.len()).collect();
            if !filed_in {
                return insert(&staged_table_name(tables.id, name), names, values);
            }
            names.push("staging".to_owned());
            values.push(staging.clone());
            insert(&filed("main", name), names, values)
        });
        Self(rows.chain(beside).collect())
    }
}

/// The rows that a staging put in each rows table of its staging file: how
/// many, and the key of the last.
#[derive(Clone, Default)]
pub(super) struct FiledRows {
    count: i64,
    last: Vec<u8>,
}

/// Write `row` to its table by the statement of `inserts`. `filed` has what the
/// staging put in each rows table of a staging file, and nothing for temporary
/// tables.
pub(super) fn write_row(
    db: &StoreSql,
    inserts: &Inserts,
    filed: &mut [FiledRows],
    row: StagedRow<'_>,
) -> Result<(), DbError> {
    let number = match filed.get_mut(row.table) {
        Some(rows) => {
            rows.count += 1;
            if let Some(ValueRef::Blob(key)) = row.values().next() {
                rows.last.clear();
                rows.last.extend_from_slice(key);
            }
            Some(ToSqlOutput::from(rows.count))
        }
        None => None,
    };
    let values = row.values().map(ToSqlOutput::Borrowed).chain(number);
    db.execute(&inserts.0[row.table], params_from_iter(values))?;
    Ok(())
}

/// Judge the rows that a batch of the staging `id` put in its staging file,
/// which are those after `before`, and add what staging worked out of them to
/// `digests`.
pub(super) fn judge_filed(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    id: i64,
    before: &[FiledRows],
    filed: &[FiledRows],
    digests: &mut TableDigests,
) -> Result<(), DbError> {
    for (at, (before, after)) in before.iter().zip(filed).enumerate() {
        if before.count == after.count {
            continue;
        }
        let table = &layout.tables[at];
        judge(db, schema, Unjudged::filed(table, id, &before.last))?;
        let computed = format!(
            "SELECT {} FROM {} WHERE {}=?1 AND {key}>?2 ORDER BY {key}",
            table.computed_names(schema).join(","),
            table.filed("main"),
            table.staging(),
            key = table.column("key")
        );
        read_back(db, &computed, (id, &before.last), at, 0, digests)?;
    }
    Ok(())
}

/// The digest of each of a staging's tables, as staging writes their rows or as
/// the disk gives them back.
pub(super) struct TableDigests {
    records: Vec<coven_crypto::ContentHasher>,
    /// The computed columns of each of the first tables, those of the rows.
    computed: Vec<coven_crypto::ContentHasher>,
}

impl TableDigests {
    /// Of a staging with `tables`, whose first `rows` are those of its rows.
    pub(super) fn new(tables: &StagedTables, rows: usize) -> Self {
        // A table is named for its staging; the digest names it without.
        let staging = format!("_coven_staged_{}_", tables.id);
        let hasher = |name: &String| {
            let name = name.replacen(&staging, "", 1);
            let mut hasher = coven_crypto::ContentHasher::new();
            hasher.update(&(name.len() as u64).to_be_bytes());
            hasher.update(name.as_bytes());
            hasher
        };
        Self {
            records: tables.names.iter().map(hasher).collect(),
            computed: tables.names[..rows].iter().map(hasher).collect(),
        }
    }

    /// Add the next row of its table.
    pub(super) fn add(&mut self, row: StagedRow<'_>) {
        self.records[row.table].update(row.bytes);
    }

    pub(super) fn finish(self) -> Digests {
        let digest = |tables: Vec<coven_crypto::ContentHasher>| {
            let mut hasher = coven_crypto::ContentHasher::new();
            for table in tables {
                hasher.update(table.finish().as_bytes());
            }
            StagedDigest(*hasher.finish().as_bytes())
        };
        Digests { records: digest(self.records), computed: digest(self.computed) }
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
