//! The version of each app collation and deterministic function the store's
//! indexes were built with, and of the SQLite library that built them, and
//! the rebuild a new version takes (§4).

use coven_database_base::sqlite::StoreSql;
use std::collections::{BTreeMap, BTreeSet};

use sqlite3_parser::ast::{ColumnConstraint, CreateTableBody, Stmt, TableConstraint};
use sqlite3_parser::Bump;

use coven_database_base::internal_schema;
use coven_database_base::schema_sql::stored_statement;
use coven_database_base::{CovenSchemaError, DbError, OpenError, OpenStep};
use coven_foundation::progress::ProgressReport;
use sqlive::sql::{identifier, tokens, Token};

/// What a version belongs to. SQLite keeps collations and functions apart,
/// so one name can be both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Versioned {
    /// An app collation.
    Collation,
    /// An app function.
    Function,
}

impl Versioned {
    /// The word coven records the kind by.
    pub fn kind(self) -> &'static str {
        match self {
            Self::Collation => "collation",
            Self::Function => "function",
        }
    }
}

/// A registered collation's or deterministic function's version. The name
/// is ASCII lowercase, as SQLite compares names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlVersion {
    pub(crate) kind: Versioned,
    pub(crate) name: String,
    pub(crate) version: u32,
}

/// At a writable open, before the app's migrations: rebuild the indexes
/// that use a collation or deterministic function registered at another
/// version than the one recorded, or at none recorded, and every expression
/// index when the SQLite library is another version than the one that last
/// opened the store for writing; then record the versions, all in one
/// transaction (§4). What decides which rows every device keeps, or keeps a
/// computed value, refuses an app version's change, since coven rebuilds
/// only indexes; so does SQLite, when a unique index rebuilt in a new order
/// holds two equal values. Either way nothing changes.
///
/// An expression index keeps the values its expressions computed when each
/// entry was written, and a new SQLite can compute some of them
/// differently: 3.53 writes more digits when it turns a number into text.
/// SQLite's own `REINDEX EXPRESSIONS` rebuilds the same indexes, all at
/// once; coven rebuilds them one by one.
pub fn rebuild(
    db: &mut StoreSql,
    synced: &[coven_database_base::SyncedTable],
    registered: &[SqlVersion],
    progress: &mut ProgressReport<OpenStep>,
) -> Result<(), DbError> {
    let recorded = recorded(db)?;
    let changed: Vec<&SqlVersion> = registered
        .iter()
        .filter(|v| recorded.get(&(v.kind, v.name.clone())) != Some(&v.version))
        .collect();
    let library_changed = recorded_library(db)? != Some(library());
    if changed.is_empty() && !library_changed {
        return Ok(());
    }
    let changes = |(kind, name): &(Versioned, String)| {
        changed.iter().any(|version| version.kind == *kind && version.name == *name)
    };
    let synced = |table: &str| synced.iter().any(|t| t.name.eq_ignore_ascii_case(table));
    db.transaction(|db| {
        // Rebuilt by name, each once, in name order.
        let mut rebuilt = BTreeSet::new();
        if !changed.is_empty() {
            for object in app_objects(db)? {
                let parsed = ObjectSql::parse(&object);
                let mut uses = BTreeSet::new();
                for expression in &parsed.expressions {
                    uses.extend(expression_uses(db, &object.table, expression)?);
                }
                // A CHECK or a synced table's unique index decides which rows
                // every device keeps (§9.2, §9.3): a device at the old version
                // would decide differently. A generated column keeps what the
                // old version computed. A synced table's plain index decides
                // rows only by which it fails on, which the app's contract
                // says a new version leaves alone (§4).
                let decides = match parsed.kind {
                    ObjectKind::Table => true,
                    ObjectKind::Index { unique } => unique && synced(&object.table),
                };
                if decides {
                    if let Some((_, name)) = uses.iter().find(|used| changes(used)) {
                        return Err(DbError::VersionChangeRefused {
                            name: name.clone(),
                            table: object.table,
                        });
                    }
                }
                // A collation's indexes are rebuilt by its name, below.
                if matches!(parsed.kind, ObjectKind::Index { .. })
                    && uses.iter().any(|used| used.0 == Versioned::Function && changes(used))
                {
                    rebuilt.insert(object.name);
                }
            }
        }
        if library_changed {
            rebuilt.extend(expression_indexes(db)?);
        }
        // SQLite rebuilds every index in a collation, a table's own order
        // included when its primary key is in it.
        let collations: Vec<_> = changed
            .iter()
            .filter(|v| v.kind == Versioned::Collation)
            .map(|v| identifier(&v.name))
            .collect();
        // Qualified, so SQLite never reads an index's name as a collation's.
        let rebuilds: Vec<String> = collations
            .into_iter()
            .chain(rebuilt.iter().map(|index| format!("main.{}", identifier(index))))
            .collect();
        if !rebuilds.is_empty() {
            progress.begin(OpenStep::Rebuilding, rebuilds.len() as u64);
        }
        for (done, rebuild) in rebuilds.iter().enumerate() {
            db.batch(&format!("REINDEX {rebuild}"))?;
            progress.done(done as u64 + 1);
        }
        for version in &changed {
            db.execute(
                "INSERT INTO _coven_sql_versions(kind,name,version) VALUES(?1,?2,?3)
                 ON CONFLICT(kind,name) DO UPDATE SET version=excluded.version",
                (version.kind.kind(), &version.name, version.version),
            )?;
        }
        if library_changed {
            record_library(db)?;
        }
        Ok(())
    })
}

/// The SQLite library this process runs, as SQLite numbers its versions:
/// 3.53.2 is 3053002.
pub fn library() -> u32 {
    u32::try_from(sqlive::rusqlite::version_number())
        .expect("SQLite numbers its versions from 3000000")
}

/// The SQLite library that last opened the store for writing; none in a
/// store from before coven recorded it.
pub fn recorded_library(db: &StoreSql) -> Result<Option<u32>, DbError> {
    Ok(db
        .query(
            "SELECT version FROM _coven_sql_versions WHERE kind='library' AND name='sqlite'",
            [],
            |r| r.get(0),
        )?
        .into_iter()
        .next())
}

/// Create coven's internal tables on a database that has none, before the
/// app's migrations or any other work reads them. A read-only connection
/// requires the database to hold the current internal version already.
pub fn prepare_internal_schema(sql: &mut StoreSql) -> Result<(), OpenError> {
    let internal: i32 = sql.query_row("PRAGMA application_id", [], |r| r.get(0))?;
    let internal = internal as u32;
    if internal > internal_schema::VERSION {
        return Err(CovenSchemaError::SchemaTooNew {
            current: internal,
            supported: internal_schema::VERSION,
        }
        .into());
    }
    if internal < internal_schema::VERSION {
        if sql.read_only()? {
            return Err(CovenSchemaError::ReadOnly.into());
        }
        // Coven creates its current internal schema on a database that holds
        // none, which reads as version zero, and has no upgrade from an older
        // version. The check above refuses a newer schema, so coven never
        // rewrites one.
        sql.transaction(|db| {
            db.batch(&internal_schema::initial_schema())?;
            record_library(db)?;
            Ok(db.batch(&format!("PRAGMA application_id = {}", internal_schema::VERSION))?)
        })
        .map_err(|source| CovenSchemaError::Failed { source: Box::new(source) })?;
    }
    Ok(())
}

/// Record the SQLite library a writable open runs, as the one that built
/// the store's indexes. A new database records it as it is created: its
/// indexes are all built by this library.
pub fn record_library(db: &StoreSql) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_sql_versions(kind,name,version) VALUES('library','sqlite',?1)
         ON CONFLICT(kind,name) DO UPDATE SET version=excluded.version",
        [library()],
    )?;
    Ok(())
}

/// Every index SQLite counts as an expression index, coven's own included:
/// one with a term that is an expression, or a column the table computes
/// as it is read (a VIRTUAL generated column). A partial index's condition
/// doesn't count.
pub fn expression_indexes(db: &StoreSql) -> Result<Vec<String>, DbError> {
    Ok(db.query(
        "SELECT s.name FROM main.sqlite_schema AS s
         WHERE s.type='index' AND EXISTS(
             SELECT 1 FROM pragma_index_xinfo(s.name,'main') AS x
             WHERE x.key AND (x.cid=-2 OR x.cid IN (
                 SELECT t.cid FROM pragma_table_xinfo(s.tbl_name,'main') AS t WHERE t.hidden=2)))
         ORDER BY s.name",
        [],
        |r| r.get(0),
    )?)
}

/// At a read-only open, which can't rebuild: every registered collation
/// and deterministic function the store's indexes were built with is at
/// the version they were built with. A name with no recorded version is
/// one nothing in the store uses yet (§4).
pub fn require_built(db: &StoreSql, registered: &[SqlVersion]) -> Result<(), DbError> {
    let recorded = recorded(db)?;
    for version in registered {
        if let Some(&built) = recorded.get(&(version.kind, version.name.clone())) {
            if built != version.version {
                return Err(DbError::VersionNotRebuilt {
                    name: version.name.clone(),
                    built,
                    registered: version.version,
                });
            }
        }
    }
    Ok(())
}

/// The version recorded for each app collation and function.
pub fn recorded(db: &StoreSql) -> Result<BTreeMap<(Versioned, String), u32>, DbError> {
    db.query(
        "SELECT kind,name,version FROM _coven_sql_versions WHERE kind IN ('collation','function')",
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get(2)?)),
    )?
    .into_iter()
    .map(|(kind, name, version)| {
        let kind = match kind.as_str() {
            "collation" => Versioned::Collation,
            "function" => Versioned::Function,
            _ => return Err(DbError::DamagedDatabase),
        };
        Ok(((kind, name), version))
    })
    .collect()
}

/// One of the app's tables or indexes, as SQLite stores it.
pub struct AppObject {
    name: String,
    table: String,
    sql: String,
}

/// The app's tables and the indexes it declared; SQLite's own and coven's
/// use none of the app's collations or functions.
pub fn app_objects(db: &StoreSql) -> Result<Vec<AppObject>, DbError> {
    Ok(db
        .query(
            "SELECT name,tbl_name,sql FROM main.sqlite_schema
             WHERE type IN ('table','index') AND sql IS NOT NULL",
            [],
            |r| Ok(AppObject { name: r.get(0)?, table: r.get(1)?, sql: r.get(2)? }),
        )?
        .into_iter()
        .filter(|object| {
            !coven_database_base::internal_schema::reserved_name(&object.table)
                && !object.table.to_ascii_lowercase().starts_with("sqlite_")
        })
        .collect())
}

/// What kind of object the app's SQL made.
pub enum ObjectKind {
    /// A table.
    Table,
    /// An index.
    Index {
        /// Whether the index is unique.
        unique: bool,
    },
}

/// The expressions of a table or index that can use the app's collations
/// and functions: a table's CHECKs and generated columns, and an index's
/// terms and condition.
pub struct ObjectSql {
    kind: ObjectKind,
    expressions: Vec<String>,
}

impl ObjectSql {
    /// The kind of `object`.
    pub fn parse(object: &AppObject) -> Self {
        let bump = Bump::new();
        let mut expressions = Vec::new();
        let kind = match stored_statement(&bump, &object.sql) {
            Stmt::CreateTable {
                body: CreateTableBody::ColumnsAndConstraints { columns, constraints, .. },
                ..
            } => {
                for definition in &columns {
                    for constraint in definition.constraints {
                        if let ColumnConstraint::Check(expr)
                        | ColumnConstraint::Generated { expr, .. } = &constraint.constraint
                        {
                            expressions.push(expr.to_string());
                        }
                    }
                }
                for constraint in constraints.into_iter().flatten() {
                    if let TableConstraint::Check(expr, _) = &constraint.constraint {
                        expressions.push(expr.to_string());
                    }
                }
                ObjectKind::Table
            }
            // A table made from a SELECT declares neither, and a virtual
            // table's module keeps its own.
            Stmt::CreateTable { .. } | Stmt::CreateVirtualTable { .. } => ObjectKind::Table,
            Stmt::CreateIndex { unique, columns, where_clause, .. } => {
                expressions.extend(columns.iter().map(|term| term.expr.to_string()));
                expressions.extend(where_clause.map(|condition| condition.to_string()));
                ObjectKind::Index { unique }
            }
            _ => panic!("stored table or index is neither CREATE TABLE nor CREATE INDEX"),
        };
        Self { kind, expressions }
    }
}

/// The collations and functions an expression on `table` uses, as SQLite
/// resolves them while preparing it: each function it calls (`x REGEXP y`
/// calls `regexp`), each collation it names, and the collation of each
/// column it reads.
pub fn expression_uses(
    db: &StoreSql,
    table: &str,
    expression: &str,
) -> Result<BTreeSet<(Versioned, String)>, DbError> {
    let reads = db.reads(&format!("SELECT ({expression}) FROM main.{}", identifier(table)))?;
    let mut uses: BTreeSet<_> =
        reads.functions.into_iter().map(|name| (Versioned::Function, name)).collect();
    for column in &reads.columns {
        let collation = db.column_collation(table, column)?;
        uses.insert((Versioned::Collation, collation.to_ascii_lowercase()));
    }
    for pair in tokens(expression)?.windows(2) {
        if let [collate, Token::Word(name) | Token::Quoted(name)] = pair {
            if collate.word("collate") {
                uses.insert((Versioned::Collation, name.to_ascii_lowercase()));
            }
        }
    }
    Ok(uses)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_sql_versions SELECT CASE i%2 WHEN 0 THEN 'collation' ELSE 'function' END,'name_' || i,i FROM fixture;",
    )
    .unwrap();
}

/// Record that SQLite `version` made the database's expression indexes.
#[cfg(any(test, feature = "test-utils"))]
pub fn record_library_version(db: &StoreSql, version: i64) {
    db.execute("UPDATE _coven_sql_versions SET version=?1 WHERE kind='library'", [version])
        .unwrap();
}

#[cfg(test)]
#[path = "sql_versions_tests.rs"]
mod tests;
