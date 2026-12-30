//! Indexed relations between synced rows, independent of app-table indexes.
use crate::schema::TableSchema;
use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::write_encoding::{audience, encoded};
use crate::DbError;
use coven_format::merge_fields;
use coven_merge::{ForeignKey, RowId, UniqueConstraint};
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// The rows of `table` whose `key` references `parent`.
pub fn children(
    database: &StoreSql,
    table: &TableSchema,
    key: &ForeignKey,
    parent: &RowId,
) -> Result<BTreeSet<RowId>, DbError> {
    Ok(database.query("SELECT DISTINCT r.table_name,r.key,r.audience FROM _coven_references v JOIN _coven_rows r ON r.id=v.row_id WHERE v.parent_table=?1 AND v.parent_key=?2 AND v.parent_audience=?3 AND v.foreign_key_id=(SELECT id FROM _coven_foreign_keys WHERE table_name=?4 AND identity=?5)", params![parent.table,parent.key,&parent.audience,table.name,encoded(merge_fields::encode_foreign_key(key))?], read_identity)?.into_iter().collect())
}

/// The registered row of a synced table's foreign key. Preparing the schema
/// registers every one, so a reference can only name a registered key (Appendix B.1).
pub fn foreign_key(
    database: &StoreSql,
    call: &StoreCall<'_>,
    table: &str,
    key: &ForeignKey,
) -> Result<i64, DbError> {
    let id = crate::transaction_constants::foreign_key_id(
        database,
        call,
        table,
        &encoded(merge_fields::encode_foreign_key(key))?,
    )?;
    Ok(id.unwrap_or_else(|| panic!("foreign key {key:?} of {table} was never registered")))
}

/// Register one `_coven_columns` row per column and one `_coven_foreign_keys`
/// row per foreign key of each synced table (Appendix B.1). Runs after a migration has
/// carried renamed identities over and removed vanished ones, and on every
/// writable open.
pub fn register_schema(
    database: &StoreSql,
    schema: &crate::schema::Schema,
    tables: &[crate::SyncedTable],
) -> Result<(), DbError> {
    // The declarations a later open or migration compares against (§18.3).
    database.execute("DELETE FROM _coven_declared_tables", [])?;
    for declaration in tables {
        let table = &schema.tables[&declaration.name.to_ascii_lowercase()];
        database.execute(
            "INSERT INTO _coven_declared_tables(table_name,permission) VALUES(?1,?2)",
            params![table.name, registered_permission(declaration.permission)],
        )?;
    }
    crate::file_table::register(database, schema, tables)?;
    for declaration in &crate::file_table::synced(tables) {
        let table = &schema.tables[&declaration.name.to_ascii_lowercase()];
        for column in &table.columns {
            // A dropped column a frozen loss still names takes up the name
            // again when a migration brings it back (§18.7).
            database.execute(
                "INSERT INTO _coven_columns(table_name,column_name,synced) VALUES(?1,?2,1)
                 ON CONFLICT(table_name,column_name) DO UPDATE SET synced=1 WHERE synced=0",
                sqlive::rusqlite::params![table.name, column.name],
            )?;
        }
        for key in &table.foreign_keys {
            definition_id(
                database,
                FOREIGN_KEYS,
                &table.name,
                &encoded(merge_fields::encode_foreign_key(&schema.foreign_key(table, key)))?,
            )?;
        }
    }
    Ok(())
}

/// The row of a column a frozen loss names. Frozen values keep columns a
/// breaking migration dropped (§18.7); such a column no longer syncs, so it
/// has a row only once a frozen loss names it. A synced column is registered.
pub fn frozen_column(database: &StoreSql, table: &str, column: &str) -> Result<i64, DbError> {
    database.execute(
        "INSERT INTO _coven_columns(table_name,column_name,synced) VALUES(?1,?2,0) ON CONFLICT DO NOTHING",
        sqlive::rusqlite::params![table, column],
    )?;
    Ok(database.query_row(
        "SELECT id FROM _coven_columns WHERE table_name=?1 AND column_name=?2",
        sqlive::rusqlite::params![table, column],
        |r| r.get(0),
    )?)
}

/// The table name a migration parks a column under while it moves columns
/// between tables, so two can trade names (§18).
pub const COLUMN_STAGED: &str = "coven_migration_column_";

/// Column `id`, which a migration dropped, no longer syncs. Its row stays
/// only while a frozen loss names it (§18.7).
pub fn drop_column(database: &StoreSql, id: i64) -> Result<(), DbError> {
    retire_column(database, id)?;
    database.execute(
        "DELETE FROM _coven_columns WHERE id=?1 AND NOT EXISTS(SELECT 1 FROM _coven_lost WHERE column_id=?1)",
        [id],
    )?;
    Ok(())
}

/// Column `id` keeps its old name only for the frozen losses that name it,
/// while a migration moves its cells to another column.
pub fn retire_column(database: &StoreSql, id: i64) -> Result<(), DbError> {
    database.execute("UPDATE _coven_columns SET synced=0 WHERE id=?1", [id])?;
    Ok(())
}

/// Park column `id` under its staged table name with its new name `column`,
/// until the migration gives it its new table.
pub fn stage_column(database: &StoreSql, id: i64, column: &str) -> Result<(), DbError> {
    rename_column(database, id, &format!("{COLUMN_STAGED}{id}"), column)
}

/// A new synced column, parked under the staged table name of column `id`
/// with the name `column`, to take over `id`'s cells while `id` stays for
/// the frozen losses that name it; its row id.
pub fn stage_successor(database: &StoreSql, id: i64, column: &str) -> Result<i64, DbError> {
    let staged = format!("{COLUMN_STAGED}{id}");
    database.execute(
        "INSERT INTO _coven_columns(table_name,column_name,synced) VALUES(?1,?2,1)",
        params![staged, column],
    )?;
    Ok(database.query_row(
        "SELECT id FROM _coven_columns WHERE table_name=?1 AND column_name=?2",
        params![staged, column],
        |r| r.get(0),
    )?)
}

/// Give column `id` the table and name it has after the migration.
pub fn rename_column(
    database: &StoreSql,
    id: i64,
    table: &str,
    column: &str,
) -> Result<(), DbError> {
    database.execute(
        "UPDATE _coven_columns SET table_name=?2,column_name=?3 WHERE id=?1",
        params![id, table, column],
    )?;
    Ok(())
}

/// Column `id`, whose cells the migration moved to `into`, goes; `into`,
/// a dropped column a frozen loss kept, syncs again.
pub fn merge_column(database: &StoreSql, id: i64, into: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_columns WHERE id=?1", [id])?;
    database.execute("UPDATE _coven_columns SET synced=1 WHERE id=?1", [into])?;
    Ok(())
}

/// How `_coven_declared_tables` names a permission: none for a table anyone
/// may change.
pub fn registered_permission(permission: crate::WritePermission) -> Option<&'static str> {
    match permission {
        crate::WritePermission::Anyone => None,
        crate::WritePermission::Owner => Some("owner"),
        crate::WritePermission::Admin => Some("admin"),
    }
}

/// The synced tables the app declared at the last writable open.
pub fn declared_tables(database: &StoreSql) -> Result<Vec<String>, DbError> {
    Ok(database.query("SELECT table_name FROM _coven_declared_tables", [], |r| r.get(0))?)
}

/// The first synced table whose write permission differs from the one the
/// last writable open declared. A table that open didn't declare has no
/// earlier declaration to change: a breaking migration has to start syncing
/// it (§18.3).
pub fn permission_changed(
    database: &StoreSql,
    schema: &crate::schema::Schema,
    tables: &[crate::SyncedTable],
) -> Result<Option<String>, DbError> {
    for declaration in tables {
        let Some(table) = schema.tables.get(&declaration.name.to_ascii_lowercase()) else {
            continue;
        };
        let declared = database
            .query(
                "SELECT permission FROM _coven_declared_tables WHERE table_name=?1",
                [&table.name],
                |r| r.get::<_, Option<String>>(0),
            )?
            .pop();
        if declared.is_some_and(|permission| {
            permission.as_deref() != registered_permission(declaration.permission)
        }) {
            return Ok(Some(table.name.clone()));
        }
    }
    Ok(None)
}

/// The number coven gives `constraint` of `table`.
pub fn constraint(
    database: &StoreSql,
    table: &str,
    constraint: &UniqueConstraint,
) -> Result<i64, DbError> {
    definition_id(
        database,
        CONSTRAINTS,
        table,
        &encoded(merge_fields::encode_unique_constraint(constraint))?,
    )
}

/// The rows of `audience` that claim `value` under `constraint`.
pub fn claimants(
    database: &StoreSql,
    table: &str,
    constraint: &UniqueConstraint,
    audience: &coven_merge::Audience,
    value: &[u8],
) -> Result<Vec<RowId>, DbError> {
    Ok(database.query("SELECT r.table_name,r.key,r.audience FROM _coven_claims c JOIN _coven_rows r ON r.id=c.row_id WHERE c.constraint_id=(SELECT id FROM _coven_constraints WHERE table_name=?1 AND identity=?2) AND c.audience=?3 AND c.value=?4", params![table,encoded(merge_fields::encode_unique_constraint(constraint))?,audience,value], read_identity)?)
}

/// Whether a row the removal rules took out claims a unique value of `table`
/// in `audience`: the claims table holds those rows' claims and no others'.
pub fn holds_claims(
    database: &StoreSql,
    table: &str,
    audience: &coven_merge::Audience,
) -> Result<bool, DbError> {
    Ok(database.query_row("SELECT EXISTS(SELECT 1 FROM _coven_constraints k JOIN _coven_claims c ON c.constraint_id=k.id WHERE k.table_name=?1 AND c.audience=?2)", params![table, audience], |r| r.get(0))?)
}

/// How many rows one `pointed_at` statement reads.
pub const POINTED_CHUNK: usize = 500;

/// Those of `rows` that a stored row names as a parent, whether or not the
/// row itself is stored.
pub fn pointed_at(database: &StoreSql, rows: &BTreeSet<RowId>) -> Result<BTreeSet<RowId>, DbError> {
    let rows: Vec<&RowId> = rows.iter().collect();
    let mut pointed = BTreeSet::new();
    for chunk in rows.chunks(POINTED_CHUNK) {
        let values = vec!["(?,?,?)"; chunk.len()].join(",");
        pointed.extend(database.query(
            &format!("WITH k(t,k,a) AS (VALUES {values}) SELECT DISTINCT k.t,k.k,k.a FROM k CROSS JOIN _coven_references v ON v.parent_table=k.t AND v.parent_key=k.k AND v.parent_audience=k.a"),
            sqlive::rusqlite::params_from_iter(chunk.iter().flat_map(|row| {
                [&row.table as &dyn sqlive::rusqlite::ToSql, &row.key, &row.audience]
            })),
            read_identity,
        )?);
    }
    Ok(pointed)
}

/// The row id in `r`'s first columns.
pub fn read_identity(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<RowId> {
    Ok(RowId { table: r.get(0)?, key: r.get(1)?, audience: audience(r, 2)? })
}

/// A table-scoped metadata definition's statements: record it once, read
/// its stable row id, move it to another table and identity, and forget it.
pub struct Definitions {
    insert: &'static str,
    id: &'static str,
    rename: &'static str,
    forget: &'static str,
    /// The table name a migration parks a definition under while it moves
    /// definitions between tables, so two can trade names (§18).
    staged: &'static str,
}

/// The registry of synced foreign keys.
pub const FOREIGN_KEYS: Definitions = Definitions {
    insert:
        "INSERT INTO _coven_foreign_keys(table_name,identity) VALUES(?1,?2) ON CONFLICT DO NOTHING",
    id: "SELECT id FROM _coven_foreign_keys WHERE table_name=?1 AND identity=?2",
    rename:
        "UPDATE _coven_foreign_keys SET table_name=?2,identity=coalesce(?3,identity) WHERE id=?1",
    forget: "DELETE FROM _coven_foreign_keys WHERE id=?1",
    staged: "coven_migration_fk_",
};

/// The registry of synced unique constraints.
pub const CONSTRAINTS: Definitions = Definitions {
    insert:
        "INSERT INTO _coven_constraints(table_name,identity) VALUES(?1,?2) ON CONFLICT DO NOTHING",
    id: "SELECT id FROM _coven_constraints WHERE table_name=?1 AND identity=?2",
    rename:
        "UPDATE _coven_constraints SET table_name=?2,identity=coalesce(?3,identity) WHERE id=?1",
    forget: "DELETE FROM _coven_constraints WHERE id=?1",
    staged: "coven_migration_constraint_",
};

/// A definition a migration carries: a foreign key or a unique constraint.
#[derive(Clone, Copy)]
pub enum Definition {
    /// Foreign keys.
    ForeignKey,
    /// Unique constraints.
    Constraint,
}

impl Definition {
    /// The statements that read and register these definitions.
    pub fn statements(self) -> Definitions {
        match self {
            Definition::ForeignKey => FOREIGN_KEYS,
            Definition::Constraint => CONSTRAINTS,
        }
    }
}

/// Park `definition` `id` under its staged table name, keeping its
/// identity, until the migration gives it its new one.
pub fn stage_definition(
    database: &StoreSql,
    definition: Definition,
    id: i64,
) -> Result<(), DbError> {
    let statements = definition.statements();
    database.execute(
        statements.rename,
        params![id, format!("{}{id}", statements.staged), None::<Vec<u8>>],
    )?;
    Ok(())
}

/// Give `definition` `id` the table and encoded identity it has after the
/// migration.
pub fn rename_definition(
    database: &StoreSql,
    definition: Definition,
    id: i64,
    table: &str,
    identity: &[u8],
) -> Result<(), DbError> {
    database.execute(definition.statements().rename, params![id, table, identity])?;
    Ok(())
}

/// Forget `definition` `id`, which the migration dropped: no later
/// incarnation reuses it.
pub fn forget_definition(
    database: &StoreSql,
    definition: Definition,
    id: i64,
) -> Result<(), DbError> {
    database.execute(definition.statements().forget, [id])?;
    Ok(())
}

/// Insert a table-scoped metadata definition once and return its stable row id.
pub fn definition_id(
    database: &StoreSql,
    definitions: Definitions,
    table: &str,
    identity: &dyn sqlive::rusqlite::ToSql,
) -> Result<i64, DbError> {
    let parameters = sqlive::rusqlite::params![table, identity];
    database.execute(definitions.insert, parameters)?;
    Ok(database.query_row(definitions.id, parameters, |r| r.get(0))?)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_columns SELECT i,tab,'column_' || i,1 FROM fixture;
         INSERT INTO _coven_constraints SELECT i,tab,n FROM fixture;
         INSERT INTO _coven_foreign_keys SELECT i,tab,n FROM fixture;
         INSERT INTO _coven_declared_tables SELECT DISTINCT 'table_' || i,'owner' FROM fixture;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("row_queries.rs", "DELETE FROM _coven_columns WHERE id=?1"
    | "DELETE FROM _coven_columns WHERE id=?1 AND NOT EXISTS(SELECT 1 FROM _coven_lost WHERE column_id=?1)", "_coven_cells" | "_coven_written_values") =>
    Some("once per migration: drop a column, and SQLite then checks the cells' and the written values' foreign keys"),
("_coven_lost_column_deleted" | "_coven_lost_column_moved", "DELETE FROM _coven_columns WHERE id=?4 AND synced=0 AND NOT EXISTS(SELECT 1 FROM _coven_lost WHERE column_id=?4)", "_coven_cells" | "_coven_written_values") =>
    Some("only a dropped column's last frozen loss deletes a row, and SQLite then checks the cells' and the written values' foreign keys"),
("row_queries.rs", "SELECT table_name FROM _coven_declared_tables", "_coven_declared_tables") =>
    Some("a few times per open and migration run: each table the app declared at its last writable open"),
("row_queries.rs", "WITH k(t,k,a) AS (VALUES {values}) SELECT DISTINCT k.t,k.k,k.a FROM k CROSS JOIN _coven_references v ON v.parent_table=k.t AND v.parent_key=k.k AND v.parent_audience=k.a", "2" | "k") =>
    Some("a write's inserted rows are the statement's own values"),
        _ => None,
    }
}
