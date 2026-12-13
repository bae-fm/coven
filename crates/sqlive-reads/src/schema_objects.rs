//! The main schema's tables and views, as the footprint builder looks them up
//! (SPEC.md section 8): which object a name names, a table's columns, and a
//! view's SELECT.

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU32;

use crate::view_trees::ViewTrees;
use rusqlite::{ffi, Connection};
use sqlite3_parser::{
    ast::{
        Cmd, ColumnConstraint, CreateTableBody, DeferSubclause, Expr, IndexedColumn,
        InitDeferredPred, Name, NamedColumnConstraint, NamedTableConstraint, Select, Stmt,
        TableConstraint,
    },
    lexer::sql::Parser,
    Bump, FallibleIterator,
};

/// Every table of the main schema but SQLite's own, with its type: an
/// ordinary table, a virtual table, or the shadow table that holds a virtual
/// table's rows. A write can change each of them.
pub const MAIN_TABLES: &str = "SELECT name,type FROM pragma_table_list
     WHERE schema='main' AND type IN ('table','shadow','virtual') AND name NOT GLOB 'sqlite_*'";

/// The names SQLite gives a rowid table's rowid where no column has them.
pub(crate) const ROWID_NAMES: [&str; 3] = ["rowid", "oid", "_rowid_"];

/// Each contentful FTS5 table of the main schema, with the shadow table that
/// holds its rows: `<name>_content`, which keeps each row's rowid in `id` and
/// its columns in order in `c0`, `c1` and on, one column after `id` for each
/// of the table's own. A contentless table and one whose content is another
/// table have no such shadow table; one that keeps a locale for its values
/// has more columns in it.
pub const FTS5_CONTENT: &str = "SELECT v.name,c.name FROM pragma_table_list AS v
     JOIN pragma_table_list AS c ON c.schema='main' AND c.type='shadow'
       AND c.name=v.name||'_content'
     JOIN main.sqlite_schema AS s ON s.type='table' AND s.name=v.name
     WHERE v.schema='main' AND v.type='virtual' AND s.sql LIKE '% USING fts5%'
       AND c.ncol=(SELECT count(*) FROM pragma_table_xinfo(v.name,'main') WHERE hidden=0)+1";

/// The main schema as the footprint builder looks it up, for one version of it:
/// the one the connection's schema cookie counted when `read` ran. Its holder
/// keeps it while the cookie stays, and reads another when the cookie changes.
///
/// `read` reads every table and view, with the SQL that made each, its
/// columns and its indexes, so no lookup asks SQLite again.
#[derive(Default)]
pub struct MainSchema {
    /// Each table and view, by its name, ASCII lowercased as SQLite compares
    /// names.
    objects: HashMap<String, MainObject>,
    /// The tables `MAIN_TABLES` lists, each by its stored name.
    main_tables: Vec<String>,
}

/// One table or view of the main schema.
#[derive(Clone)]
struct MainObject {
    /// Its name as the schema stores it.
    stored: String,
    kind: ObjectKind,
    /// The SQL that made it, when `sqlite_schema` holds it.
    sql: Option<String>,
    /// Its columns, in order, or why SQLite can't list them, as for a view
    /// whose table was dropped, which only a lookup of those columns reports.
    columns: Result<Vec<DeclaredColumn>, Unlisted>,
}

#[derive(Clone)]
enum ObjectKind {
    View,
    Table(MainTable),
}

/// What the schema holds of a table beyond what it holds of a view.
#[derive(Clone)]
struct MainTable {
    form: TableForm,
    without_rowid: bool,
    indexes: Vec<DeclaredIndex>,
}

/// A table's type, as `pragma_table_list` gives it, or a table whose rows
/// the host keeps in memory.
#[derive(Clone)]
enum TableForm {
    Ordinary,
    /// A table the host declares and keeps the rows of in memory, which
    /// SQLite reads through a virtual table of its name and `sqlite_schema`
    /// doesn't list.
    Host,
    /// A table that holds a virtual table's rows.
    Shadow,
    Virtual {
        /// Whether it is a contentful FTS5 table (`FTS5_CONTENT`).
        contentful: bool,
    },
}

/// SQLite's error for a table or view whose columns it can't list.
#[derive(Clone)]
struct Unlisted {
    error: ffi::Error,
    message: Option<String>,
}

/// One column of a main schema table or view, as SQLite declares it.
#[derive(Clone)]
pub(crate) struct DeclaredColumn {
    pub(crate) name: String,
    pub(crate) declared: String,
    pub(crate) hidden: bool,
    pub(crate) not_null: bool,
    /// The column's one-based position in the primary key, when it is in it.
    pub(crate) primary_key: Option<NonZeroU32>,
}

/// One index of a main schema table.
#[derive(Clone)]
pub(crate) struct DeclaredIndex {
    /// Whether SQLite made it for the table's primary key.
    pub(crate) primary_key: bool,
    /// The columns of a unique index with no WHERE, each by its name with its
    /// collation, a name being `None` where the index is over an expression
    /// or the rowid; `None` for any other index.
    pub(crate) unique: Option<Vec<(Option<String>, String)>>,
}

impl MainSchema {
    /// The main schema as `connection` sees it now.
    pub fn read(connection: &Connection) -> rusqlite::Result<Self> {
        let contentful = connection
            .prepare_cached(FTS5_CONTENT)?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        let mut made = connection
            .prepare_cached(
                "SELECT name,sql FROM main.sqlite_schema WHERE type IN ('table','view')",
            )?
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)))?
            .collect::<rusqlite::Result<HashMap<_, _>>>()?;
        let objects = connection
            .prepare_cached("SELECT name,type,wr FROM pragma_table_list WHERE schema='main'")?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, bool>(2)?))
            })?
            .map(|listed| {
                let (stored, listed_type, without_rowid) = listed?;
                let columns = match declared_columns(connection, &stored, Some("main")) {
                    Ok(columns) => Ok(columns),
                    // SQLITE_ERROR says the schema's own SQL doesn't
                    // resolve; any other code is a failure of this read.
                    Err(rusqlite::Error::SqliteFailure(error, message))
                        if error.extended_code == ffi::SQLITE_ERROR =>
                    {
                        Err(Unlisted { error, message })
                    }
                    Err(error) => return Err(error),
                };
                let table = |form| -> rusqlite::Result<ObjectKind> {
                    let indexes = declared_indexes(connection, &stored)?;
                    Ok(ObjectKind::Table(MainTable { form, without_rowid, indexes }))
                };
                let kind = match listed_type.as_str() {
                    "view" => ObjectKind::View,
                    "table" => table(TableForm::Ordinary)?,
                    "shadow" => table(TableForm::Shadow)?,
                    "virtual" => {
                        table(TableForm::Virtual { contentful: contentful.contains(&stored) })?
                    }
                    other => unreachable!("pragma_table_list gives no type {other}"),
                };
                let object =
                    MainObject { columns, kind, sql: made.remove(&stored).flatten(), stored };
                Ok((object.stored.to_ascii_lowercase(), object))
            })
            .collect::<rusqlite::Result<_>>()?;
        let main_tables = connection
            .prepare_cached(MAIN_TABLES)?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self { objects, main_tables })
    }

    /// The tables `declarations` declare, each one a CREATE TABLE, whose
    /// rows a host keeps in memory (SPEC.md section 3). The footprint builder reads
    /// them as it reads the main schema's ordinary tables.
    pub fn of_host_tables(declarations: &[&str]) -> rusqlite::Result<Self> {
        let connection = Connection::open_in_memory()?;
        for declaration in declarations {
            connection.execute_batch(declaration)?;
        }
        let mut schema = Self::read(&connection)?;
        for object in schema.objects.values_mut() {
            if let ObjectKind::Table(table) = &mut object.kind {
                table.form = TableForm::Host;
            }
        }
        // SQLite's own table of the schema is the scratch database's.
        schema.objects.retain(|name, _| !name.starts_with("sqlite_"));
        Ok(schema)
    }

    /// Add `host`'s tables (`of_host_tables`) to the schema.
    pub fn add_host_tables(&mut self, host: &Self) {
        self.objects
            .extend(host.objects.iter().map(|(name, object)| (name.clone(), object.clone())));
        self.main_tables.extend(host.main_tables.iter().cloned());
    }

    /// Each host table's name, as declared, with its columns' names,
    /// declared types and whether the primary key holds them, in order.
    pub fn host_table_columns(&self, name: &str) -> Option<Vec<(&str, &str, bool)>> {
        let object = self.named(name)?;
        let columns = object.columns.as_ref().ok()?;
        Some(
            columns
                .iter()
                .map(|column| {
                    (column.name.as_str(), column.declared.as_str(), column.primary_key.is_some())
                })
                .collect(),
        )
    }

    /// The name, as declared, of every table `of_host_tables` read.
    pub fn host_table_names(&self) -> impl Iterator<Item = &str> {
        self.objects.values().filter_map(|object| match &object.kind {
            ObjectKind::Table(MainTable { form: TableForm::Host, .. }) => {
                Some(object.stored.as_str())
            }
            _ => None,
        })
    }

    /// The table or view named `name`, in any ASCII letter case.
    fn named(&self, name: &str) -> Option<&MainObject> {
        self.objects.get(&name.to_ascii_lowercase())
    }

    /// Each host table (`of_host_tables`) by its name, as declared, with the
    /// CREATE TABLE that declares it.
    pub(crate) fn host_table_sql(&self) -> impl Iterator<Item = (&str, &str)> {
        self.objects.values().filter_map(|object| match (&object.kind, &object.sql) {
            (ObjectKind::Table(MainTable { form: TableForm::Host, .. }), Some(sql)) => {
                Some((object.stored.as_str(), sql.as_str()))
            }
            _ => None,
        })
    }
}

/// How the analysis of a statement looks names up in the main schema.
impl MainSchema {
    /// The table or view named `name`, which the caller knows the schema
    /// holds.
    fn held(&self, name: &str) -> rusqlite::Result<&MainObject> {
        self.named(name).ok_or(rusqlite::Error::QueryReturnedNoRows)
    }

    /// The stored name and type of the object `name` names: `table` or
    /// `view`, or `virtual` for a contentful FTS5 table (`FTS5_CONTENT`),
    /// whose rows its content table holds. Anything else, as another virtual
    /// table, is `None`.
    pub(crate) fn object(&self, name: &Name<'_>) -> Option<(&str, &'static str)> {
        let object = self.named(&crate::sql::name(name.0))?;
        let kind = match &object.kind {
            ObjectKind::View => "view",
            ObjectKind::Table(table) => match table.form {
                TableForm::Ordinary | TableForm::Host => "table",
                TableForm::Virtual { contentful: true } => "virtual",
                TableForm::Virtual { contentful: false } | TableForm::Shadow => return None,
            },
        };
        Some((&object.stored, kind))
    }

    /// Every table of the main schema but SQLite's own (`MAIN_TABLES`).
    pub(crate) fn tables(&self) -> impl Iterator<Item = &str> {
        self.main_tables.iter().map(String::as_str)
    }

    /// Whether the host keeps the rows of the table `name` in memory.
    pub(crate) fn is_host_table(&self, name: &str) -> bool {
        self.named(name).is_some_and(|object| {
            matches!(&object.kind, ObjectKind::Table(MainTable { form: TableForm::Host, .. }))
        })
    }

    /// Whether the schema holds a table or view named `name`.
    pub(crate) fn holds(&self, name: &str) -> bool {
        self.named(name).is_some()
    }

    /// Whether the main schema lists a table named `name`.
    pub(crate) fn has_table(&self, name: &str) -> bool {
        self.named(name).is_some_and(|object| matches!(&object.kind, ObjectKind::Table(_)))
    }

    /// The columns of the table or view `name`, in order.
    pub(crate) fn columns(&self, name: &str) -> rusqlite::Result<&[DeclaredColumn]> {
        match &self.held(name)?.columns {
            Ok(columns) => Ok(columns),
            Err(Unlisted { error, message }) => {
                Err(rusqlite::Error::SqliteFailure(*error, message.clone()))
            }
        }
    }

    /// The table `name`, which the caller knows is no view.
    fn table(&self, name: &str) -> rusqlite::Result<&MainTable> {
        match &self.held(name)?.kind {
            ObjectKind::Table(table) => Ok(table),
            ObjectKind::View => Err(rusqlite::Error::QueryReturnedNoRows),
        }
    }

    /// The indexes of the table `name`.
    pub(crate) fn indexes(&self, name: &str) -> rusqlite::Result<&[DeclaredIndex]> {
        Ok(&self.table(name)?.indexes)
    }

    /// Whether the table `name` is WITHOUT ROWID.
    pub(crate) fn without_rowid(&self, name: &str) -> rusqlite::Result<bool> {
        Ok(self.table(name)?.without_rowid)
    }

    /// The SQL that made the table or view `name`.
    pub(crate) fn sql(&self, name: &str) -> rusqlite::Result<&str> {
        self.held(name)?.sql.as_deref().ok_or(rusqlite::Error::QueryReturnedNoRows)
    }

    /// `read` run on the column names and the SELECT of the view `stored`,
    /// as the parser reads its CREATE VIEW, or the parser's message when it
    /// can't: SQLite and the parser can accept different language versions.
    pub(crate) fn read_view<T>(
        &self,
        stored: &str,
        read: impl FnOnce(Option<&[IndexedColumn<'_>]>, &Select<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Result<T, String>> {
        let bump = Bump::new();
        let result = match ViewTrees::new(&bump).tree(self, stored)? {
            Ok(tree) => read(tree.columns, tree.select).map(Ok),
            Err(why) => Ok(Err(why)),
        };
        result
    }

    /// `read` run on the generated columns of the table `stored`, each by its
    /// name with its expression, as the parser reads its CREATE TABLE; or the
    /// parser's message when it can't read the CREATE TABLE.
    pub(crate) fn read_generated<T>(
        &self,
        stored: &str,
        read: impl FnOnce(&[(&Name<'_>, &Expr<'_>)]) -> T,
    ) -> rusqlite::Result<Result<T, String>> {
        let sql = self.sql(stored)?;
        let bump = Bump::new();
        let mut parser = Parser::new(&bump, sql.as_bytes());
        let result = match parser.next() {
            Ok(Some(Cmd::Stmt(Stmt::CreateTable {
                body: CreateTableBody::ColumnsAndConstraints { columns, .. },
                ..
            }))) => {
                let generated: Vec<(&Name<'_>, &Expr<'_>)> = columns
                    .iter()
                    .filter_map(|column| {
                        column.constraints.iter().find_map(
                            |NamedColumnConstraint { constraint, .. }| match constraint {
                                ColumnConstraint::Generated { expr, .. } => {
                                    Some((&column.col_name, expr))
                                }
                                _ => None,
                            },
                        )
                    })
                    .collect();
                Ok(read(&generated))
            }
            Ok(_) => Err(format!("table {stored} holds no CREATE TABLE the parser reads")),
            Err(error) => Err(format!("table {stored}: {error}")),
        };
        Ok(result)
    }
}

/// A foreign key as a table's CREATE TABLE declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeclaredForeignKey {
    /// The child columns, lowercase, in order.
    pub(crate) columns: Vec<String>,
    /// The parent table, as the key names it.
    pub(crate) parent: String,
    /// The parent columns, lowercase, in order, or `None` where the key
    /// references the parent's primary key.
    pub(crate) parent_columns: Option<Vec<String>>,
    /// Whether SQLite checks the key only at commit: it is declared
    /// `DEFERRABLE INITIALLY DEFERRED`.
    pub(crate) deferred: bool,
}

impl MainSchema {
    /// The foreign keys of the table `stored`, as the parser reads its CREATE
    /// TABLE, or the parser's message when it can't: `PRAGMA
    /// foreign_key_list` doesn't say whether a key is deferred.
    pub(crate) fn foreign_keys(
        &self,
        stored: &str,
    ) -> rusqlite::Result<Result<Vec<DeclaredForeignKey>, String>> {
        let sql = self.sql(stored)?;
        let bump = Bump::new();
        let mut parser = Parser::new(&bump, sql.as_bytes());
        let (columns, constraints) = match parser.next() {
            Ok(Some(Cmd::Stmt(Stmt::CreateTable {
                body: CreateTableBody::ColumnsAndConstraints { columns, constraints, .. },
                ..
            }))) => (columns, constraints),
            Ok(_) => {
                return Ok(Err(format!("table {stored} holds no CREATE TABLE the parser reads")))
            }
            Err(error) => return Ok(Err(format!("table {stored}: {error}"))),
        };
        let names = |columns: &[IndexedColumn<'_>]| crate::sql::column_list_names(columns);
        let mut keys: Vec<DeclaredForeignKey> = Vec::new();
        for column in columns.iter() {
            let name = crate::sql::name(column.col_name.0).to_ascii_lowercase();
            for NamedColumnConstraint { constraint, .. } in column.constraints {
                match constraint {
                    ColumnConstraint::ForeignKey { clause, defer_clause } => {
                        keys.push(DeclaredForeignKey {
                            columns: vec![name.clone()],
                            parent: crate::sql::name(clause.tbl_name.0),
                            parent_columns: clause.columns.map(names),
                            deferred: defer_clause.as_ref().is_some_and(deferred),
                        });
                    }
                    // SQLite gives a DEFERRABLE clause of its own to the
                    // key the table declared last.
                    ColumnConstraint::Defer(clause) => {
                        if let Some(key) = keys.last_mut() {
                            key.deferred = deferred(clause);
                        }
                    }
                    _ => {}
                }
            }
        }
        for NamedTableConstraint { constraint, .. } in constraints.unwrap_or_default() {
            if let TableConstraint::ForeignKey { columns, clause, defer_clause } = constraint {
                keys.push(DeclaredForeignKey {
                    columns: names(columns),
                    parent: crate::sql::name(clause.tbl_name.0),
                    parent_columns: clause.columns.map(names),
                    deferred: defer_clause.as_ref().is_some_and(deferred),
                });
            }
        }
        Ok(Ok(keys))
    }
}

/// Whether `clause` makes SQLite check its key only at commit.
fn deferred(clause: &DeferSubclause) -> bool {
    clause.deferrable && clause.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
}

/// The columns SQLite gives `name`, a table, view or table function, in
/// order. With no database, SQLite resolves the name across its schemas.
pub(crate) fn declared_columns(
    connection: &Connection,
    name: &str,
    database: Option<&str>,
) -> rusqlite::Result<Vec<DeclaredColumn>> {
    let mut metadata = connection.prepare_cached(match database {
        Some(_) => "SELECT name,type,hidden,\"notnull\",pk FROM pragma_table_xinfo(?1,?2)",
        None => "SELECT name,type,hidden,\"notnull\",pk FROM pragma_table_xinfo(?1)",
    })?;
    let parameters = std::iter::once(name).chain(database);
    let columns = metadata
        .query_map(rusqlite::params_from_iter(parameters), |row| {
            Ok(DeclaredColumn {
                name: row.get(0)?,
                declared: row.get(1)?,
                hidden: row.get::<_, i64>(2)? != 0,
                not_null: row.get(3)?,
                primary_key: NonZeroU32::new(row.get(4)?),
            })
        })?
        .collect();
    columns
}

/// The indexes of the table `table`.
fn declared_indexes(connection: &Connection, table: &str) -> rusqlite::Result<Vec<DeclaredIndex>> {
    let listed = connection
        .prepare_cached(
            "SELECT name, origin='pk', \"unique\" AND NOT partial
             FROM pragma_index_list(?1,'main')",
        )?
        .query_map([table], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, bool>(2)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    listed
        .into_iter()
        .map(|(index, primary_key, unique)| {
            let columns = || {
                connection
                    .prepare_cached(
                        "SELECT name, coll FROM pragma_index_xinfo(?1,'main')
                         WHERE key ORDER BY seqno",
                    )?
                    .query_map([&index], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            };
            Ok(DeclaredIndex { primary_key, unique: unique.then(columns).transpose()? })
        })
        .collect()
}

#[cfg(test)]
#[path = "schema_objects_tests.rs"]
mod tests;
