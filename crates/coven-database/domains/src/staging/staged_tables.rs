//! The tables that one staging of a snapshot's file has beside those of its
//! rows (§16.2), and where a staging's tables are: temporary tables of its own
//! on the input connection, or its part of a staging file's tables, which views
//! on a connection give the same names and columns.

use crate::staging::snapshot_layout::{staged_table_name, SnapshotLayout, TableLayout};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use sqlive::sql::identifier;

/// A staging's tables beside those of its rows, which come before them in the
/// order of a staging's tables.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Beside {
    /// A merge row's earlier generations.
    Generations,
    /// The columns that the records name.
    Columns,
    /// The rows that the snapshot lists.
    Listed,
    /// The entries of past changes.
    Past,
    /// The creations.
    Creations,
    /// The losses, as their frames.
    Losses,
    /// The records of the history sections, as their frames.
    Records,
    /// The applied writes.
    Writes,
}

/// How a staging declares one of its tables.
pub struct Declared {
    /// The name a staging calls it by.
    pub name: &'static str,
    /// Each column's name and what follows it in the declaration.
    pub columns: &'static [(&'static str, &'static str)],
    /// The columns of its primary key.
    pub key: &'static str,
    /// Whether its records are of rows, which its first two columns name by
    /// their table and key: a file that reaches further replaces those of each
    /// row that it lists (§16.5).
    pub of_rows: bool,
}

/// The tables that [`Beside`] names, in its order. A row's values are in the
/// order of the columns. Each table is sorted by the row, or the section, that
/// its records are of, and then by the snapshot's own order, so reading a table
/// back gives its rows in the order that staging wrote them. None has a column
/// for the audience: a staging has one, its header's. A past change's own entry
/// has an empty column name and foreign key, and the entries of its references
/// have theirs.
pub const BESIDE: [Declared; 8] = [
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
        of_rows: true,
    },
    Declared {
        name: "columns",
        columns: &[("table_name", "TEXT NOT NULL"), ("column_name", "TEXT NOT NULL")],
        key: "table_name,column_name",
        of_rows: false,
    },
    Declared {
        name: "listed",
        columns: &[("table_name", "TEXT NOT NULL"), ("key", "BLOB NOT NULL")],
        key: "table_name,key",
        of_rows: true,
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
        of_rows: true,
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
        of_rows: true,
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
        of_rows: true,
    },
    Declared {
        name: "records",
        columns: &[
            ("section", "INTEGER NOT NULL"),
            ("position", "INTEGER NOT NULL"),
            ("record", "BLOB NOT NULL"),
        ],
        key: "section,position",
        of_rows: false,
    },
    Declared {
        name: "writes",
        columns: crate::history::snapshot_metadata::COLUMNS,
        key: "device,number",
        of_rows: false,
    },
];

/// The names of a staging's tables, in their order: its rows' in the layout's
/// order, then those beside them. A staging file's tables have these names as
/// views.
pub fn names(layout: &SnapshotLayout, staging: i64) -> Vec<String> {
    let rows = layout.tables.iter().map(|table| table.staged(staging));
    let beside = BESIDE.iter().map(|declared| staged_table_name(staging, declared.name));
    rows.chain(beside).collect()
}

/// Create the temporary tables of the staging `staging`.
pub fn create(db: &StoreSql, layout: &SnapshotLayout, staging: i64) -> Result<(), DbError> {
    for table in &layout.tables {
        db.batch(&table.create_staged(staging))?;
    }
    for Declared { name, columns, key, .. } in &BESIDE {
        db.batch(&format!(
            "CREATE TEMP TABLE {}({},PRIMARY KEY({key})) WITHOUT ROWID",
            staged_table_name(staging, name).trim_start_matches("temp."),
            declarations(columns),
        ))?;
    }
    Ok(())
}

/// Drop the temporary tables of the staging `staging`.
pub fn remove(db: &StoreSql, layout: &SnapshotLayout, staging: i64) -> Result<(), DbError> {
    names(layout, staging).iter().try_for_each(|name| Ok(db.batch(&format!("DROP TABLE {name}"))?))
}

/// `columns` as a CREATE TABLE declares them.
pub(crate) fn declarations(columns: &[(&str, &str)]) -> String {
    columns.iter().map(|(name, kind)| format!("{name} {kind}")).collect::<Vec<_>>().join(",")
}

/// The staging file's tables, in the file's own connection (§16.2). Each
/// row has the number of its staging first, so one staging's rows are together
/// in the order of their keys, and a row that two stagings have is there twice.
pub fn create_file(db: &StoreSql, schema: &WriteSchema) -> Result<(), DbError> {
    for table in &SnapshotLayout::new(schema).tables {
        db.batch(&table.create_filed(schema))?;
    }
    for Declared { name, columns, key, .. } in &BESIDE {
        db.batch(&format!(
            "CREATE TABLE {}(staging INTEGER NOT NULL,{},PRIMARY KEY(staging,{key})) WITHOUT ROWID",
            filed("main", name),
            declarations(columns),
        ))?;
    }
    Ok(())
}

/// A table of a staging file beside its rows' tables, in the database that a
/// connection has the file as.
pub fn filed(database: &str, name: &str) -> String {
    format!("{}._coven_staged_{name}", identifier(database))
}

/// The keys of the rows whose records in a staging another file of the same
/// snapshot replaces (§16.5). A staging file keeps those records: a load
/// writes nothing to it, and leaves them out of the views it reads.
pub const REPLACED: &str = "temp._coven_staged_replaced";

/// Create [`REPLACED`] on the connection that a load reads a staging file with.
pub fn create_replaced(db: &StoreSql) -> Result<(), DbError> {
    Ok(db.batch("CREATE TEMP TABLE _coven_staged_replaced(staging INTEGER NOT NULL,table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(staging,table_name,key)) WITHOUT ROWID")?)
}

/// Whether `staging`'s record of the row `key` of `table`, each an SQL
/// expression, is one that no other file replaces.
pub(crate) fn not_replaced(staging: &str, table: &str, key: &str) -> String {
    format!(
        "NOT EXISTS(SELECT 1 FROM {REPLACED} AS replaced WHERE replaced.staging={staging} AND replaced.table_name={table} AND replaced.key={key})"
    )
}

/// Create the temporary views that give the staging `staging`'s part of the
/// staging file the names and the columns of a staging's temporary tables. The
/// connection has the file as `database`.
pub fn create_views(
    db: &StoreSql,
    layout: &SnapshotLayout,
    database: &str,
    staging: i64,
) -> Result<(), DbError> {
    layout.tables.iter().try_for_each(|table| rows_view(db, table, database, staging, ""))?;
    BESIDE.iter().try_for_each(|declared| beside_view(db, declared, database, staging, ""))
}

/// Leave the records that [`REPLACED`] names out of the views of `staging`.
pub fn leave_out_replaced(
    db: &StoreSql,
    layout: &SnapshotLayout,
    database: &str,
    staging: i64,
) -> Result<(), DbError> {
    let number = staging.to_string();
    for table in &layout.tables {
        db.batch(&format!("DROP VIEW {}", table.staged(staging)))?;
        let kept =
            not_replaced(&number, &text(&table.table), &format!("s.{}", table.column("key")));
        rows_view(db, table, database, staging, &format!(" AND {kept}"))?;
    }
    for declared in BESIDE.iter().filter(|declared| declared.of_rows) {
        db.batch(&format!("DROP VIEW {}", staged_table_name(staging, declared.name)))?;
        let kept = not_replaced(&number, "s.table_name", "s.key");
        beside_view(db, declared, database, staging, &format!(" AND {kept}"))?;
    }
    Ok(())
}

/// Drop the views of the staging `staging`.
pub fn drop_views(db: &StoreSql, layout: &SnapshotLayout, staging: i64) -> Result<(), DbError> {
    names(layout, staging).iter().try_for_each(|name| Ok(db.batch(&format!("DROP VIEW {name}"))?))
}

fn rows_view(
    db: &StoreSql,
    table: &TableLayout,
    database: &str,
    staging: i64,
    kept: &str,
) -> Result<(), DbError> {
    Ok(db.batch(&format!(
        "CREATE TEMP VIEW {} AS SELECT {} FROM {} AS s WHERE s.{}={staging}{kept}",
        table.staged(staging).trim_start_matches("temp."),
        selected(table.staged_names()),
        table.filed(database),
        table.staging(),
    ))?)
}

fn beside_view(
    db: &StoreSql,
    declared: &Declared,
    database: &str,
    staging: i64,
    kept: &str,
) -> Result<(), DbError> {
    Ok(db.batch(&format!(
        "CREATE TEMP VIEW {} AS SELECT {} FROM {} AS s WHERE s.staging={staging}{kept}",
        staged_table_name(staging, declared.name).trim_start_matches("temp."),
        selected(declared.columns.iter().map(|(name, _)| (*name).to_owned())),
        filed(database, declared.name),
    ))?)
}

/// The select list that gives `columns` of `s` under their own names.
pub(crate) fn selected(columns: impl IntoIterator<Item = String>) -> String {
    columns
        .into_iter()
        .map(|column| format!("s.{column} AS {column}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// `value` as an SQL string.
pub(crate) fn text(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
