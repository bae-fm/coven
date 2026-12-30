//! Preparing the store's schema as a connection opens: coven's internal
//! tables, then the app's rebuilt indexes and migrations.

use crate::migrations::migration::validate_versions;
use crate::{Migration, MigrationOutcome};
use coven_database_base::schema::{ListedSchema, Schema};
use coven_database_base::sqlite::{shared_main_tables, SharedTables, StoreSql};
use coven_database_base::store_call::StoreCall;
use coven_database_base::{CompiledSchema, DbError, MigrationError, OpenError, SyncedTable};
use coven_database_domains::sql::sql_versions::prepare_internal_schema;

/// The app's schema at version `version`, read over the listing `main` of its
/// tables and checked against `tables`, the declarations it opens with, when no
/// migration of `migrations` is left to run.
pub fn checked_schema(
    sql: &StoreSql,
    main: &sqlive::MainTables,
    tables: &[SyncedTable],
    migrations: &[Migration],
    version: u32,
) -> Result<Schema, OpenError> {
    let schema =
        Schema::listed(sql, main)?.with_files(&coven_database_base::file_table::declared(tables));
    schema.validate(tables)?;
    coven_database_base::schema::validate_local_keys(sql, main, &schema, tables)?;
    if let Some(table) = coven_database_base::row_queries::permission_changed(sql, &schema, tables)?
    {
        return Err(DbError::Schema(coven_database_base::SchemaError::WritePermissionChanged {
            table,
        })
        .into());
    }
    if let Some(table) = coven_database_base::file_table::changed(sql, &schema, tables)? {
        return Err(DbError::Schema(coven_database_base::SchemaError::FileColumnsChanged {
            table,
        })
        .into());
    }
    // With no migration to run, each table keeps its name and nothing starts
    // or stops syncing.
    crate::migrations::migration_run::sync_stops(
        sql,
        tables,
        |table| Some(table.to_owned()),
        |_| false,
    )?;
    crate::migrations::migration_run::sync_starts(
        sql,
        tables,
        |table| Some(table.to_owned()),
        |table| Some(table.to_owned()),
        |_| false,
        |table| coven_database_base::write_rows::has_rows(sql, table),
        |table| {
            crate::migrations::migration_declarations::still_stopped(
                sql, migrations, tables, version, table,
            )
        },
    )?;
    Ok(schema)
}

/// How a connection prepares the app's schema as it opens.
pub enum Preparation<'a> {
    /// A read-only connection requires the app's versions rebuilt and the
    /// migrations done, and reports nothing.
    /// A read-only open, which runs no migration.
    ReadOnly {
        /// The app's before-commit functions.
        before_commit: &'a coven_database_domains::sql::before_commit::BeforeCommits,
    },
    /// A writable connection rebuilds what a new version of SQLite or of the
    /// app's collations and functions changes, then migrates.
    Writable {
        /// The device and wall clock authoring the migrations' write, and
        /// where the installation's state comes from.
        author: crate::migrations::migration_run::MigrationOrigin,
        /// How the device journals the raise a breaking migration publishes,
        /// when the composition root supplied one.
        operation: Option<&'a crate::migrations::migration::MigrationOperation>,
        /// Stages each audience's copy of the rows, which a run with a
        /// breaking migration is checked against (§18.3).
        audiences: &'a crate::migrations::audience_database::Stage<'a>,
        /// The app's before-commit function, which the migration's
        /// transaction runs last (§9.4).
        before_commit: &'a coven_database_domains::sql::before_commit::BeforeCommits,
        /// The app's fills, which an open that writes checks (§9.4). A
        /// read-only one loads nothing, so it takes and checks none.
        fills: &'a [coven_database_base::Fill],
        /// How the waits of an installation that isn't registered are
        /// recorded, when the composition root supplied sync's records.
        waits: Option<UnregisteredWaits>,
    },
}

/// Start the waits of an installation that isn't registered, over the state its
/// database keeps, with the pending records of the app's sync
/// (`rebuild_wait::unregistered`).
pub type UnregisteredWaits =
    fn(&StoreSql, &StoreCall<'_>, coven_foundation::id_source::DeviceId) -> Result<(), DbError>;

/// [`UnregisteredWaits`] recording pending records of type `P`.
pub fn unregistered_waits<P: coven_database_base::PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    device: coven_foundation::id_source::DeviceId,
) -> Result<(), DbError> {
    crate::migrations::rebuild_wait::unregistered::<P>(db, call, device)
}

/// Check that the store's schema is the one the app's build compiled its
/// statements against, when the app gave it (§4.2), and that the app's
/// triggers on coven's tables do only what app SQL may (§9.4). Coven's own
/// objects and functions, whose names are reserved, count only when the
/// compiled schema lists them (Appendix C.1). Without a compiled schema to
/// compare with, nothing says that the store's triggers passed before, so
/// each open checks them.
pub fn check_app_schema(
    sql: &StoreSql,
    tables: &[SyncedTable],
    compiled_schema: Option<&CompiledSchema>,
) -> Result<(), DbError> {
    match compiled_schema {
        Some(compiled) => coven_database_base::check_compiled_schema(compiled, sql, tables),
        None => coven_database_base::sqlite::check_followed_triggers(sql),
    }
}

/// Check that the app's `fills` can stand in for their triggers in a load
/// (§9.4), unless they passed before under the same `compiled_schema`, synced
/// tables and fills. The caller holds a transaction. The changes that the
/// check prepares and nothing runs are no writes of that transaction, so they
/// leave the tables that it may have written as they were.
fn check_app_fills(
    sql: &StoreSql,
    tables: &[SyncedTable],
    compiled_schema: Option<&CompiledSchema>,
    fills: &[coven_database_base::Fill],
) -> Result<(), DbError> {
    if fills.is_empty() {
        return Ok(());
    }
    let written = sql.take_tables_written();
    let check = || coven_database_domains::sql::fills::check(sql, tables, fills);
    let checked = match compiled_schema {
        Some(compiled) => coven_database_base::check_compiled_fills(compiled, tables, fills, check),
        None => check(),
    };
    sql.take_tables_written();
    sql.restore_tables_written(&written);
    checked
}

/// Prepare the app's schema as `preparation` says, reporting a writable
/// connection's rebuild and migration steps to `progress`. Once the app's
/// schema is at its newest version, check it against `compiled_schema`.
/// Return each migration's outcome and the schema the app's declarations
/// read, which nothing changes afterwards. `shared` is the listing of the
/// tables that the database's connections share.
#[allow(clippy::too_many_arguments)]
pub fn prepare_schema(
    sql: &mut StoreSql,
    call: &StoreCall<'_>,
    shared: &SharedTables,
    tables: &[SyncedTable],
    migrations: &[Migration],
    versions: &[coven_database_domains::sql::sql_versions::SqlVersion],
    compiled_schema: Option<&CompiledSchema>,
    preparation: Preparation<'_>,
    progress: &mut coven_foundation::progress::ProgressReport<coven_database_base::OpenStep>,
) -> Result<(Vec<MigrationOutcome>, Schema), OpenError> {
    let supported = validate_versions(migrations)?;
    prepare_internal_schema(sql)?;
    // Rebuild the indexes, or on a read-only connection require them rebuilt,
    // before the app's migrations run, since their statements use the indexes.
    match &preparation {
        Preparation::ReadOnly { .. } => {
            coven_database_domains::sql::sql_versions::require_built(sql, versions)?
        }
        Preparation::Writable { .. } => {
            coven_database_domains::sql::sql_versions::rebuild(sql, tables, versions, progress)?
        }
    }
    let current = coven_database_base::transaction_constants::schema_version(sql, call)?;
    if current > supported {
        return Err(MigrationError::SchemaTooNew { current, supported }.into());
    }
    // Coven checks the declared kind of each migration it already applied,
    // even when its SQL ran on an earlier open: coven kept the schema of each
    // breaking migration it applied and of no other, so a kind the app now
    // declares differently fails the open.
    for migration in migrations.iter().filter(|m| m.version <= current) {
        let breaking = sql.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_conversion_schemas WHERE version=?1)",
            [migration.version],
            |r| r.get(0),
        )?;
        migration.check_kind(breaking)?;
    }
    let (author, operation, audiences, before_commit, fills, unregistered) = match preparation {
        Preparation::ReadOnly { before_commit } => {
            // A writer of another process can migrate meanwhile, so the
            // listing and the checks' reads of the schema are of one
            // snapshot.
            let schema = sql.read_transaction(|| {
                let listed = shared_main_tables(shared, sql).map_err(DbError::from)?;
                checked_schema(sql, &listed, tables, migrations, current)
            })?;
            coven_database_domains::sql::before_commit::validate(sql, before_commit)?;
            check_app_schema(sql, tables, compiled_schema)?;
            sql.refresh_policy(sqlive::Refresh::Changed)?;
            return Ok((Vec::new(), schema));
        }
        Preparation::Writable { before_commit, fills, .. } if current == supported => {
            let listed = shared_main_tables(shared, sql).map_err(DbError::from)?;
            let schema = checked_schema(sql, &listed, tables, migrations, current)?;
            coven_database_domains::sql::before_commit::validate(sql, before_commit)?;
            check_app_schema(sql, tables, compiled_schema)?;
            sql.discarded_transaction(|db| check_app_fills(db, tables, compiled_schema, fills))?;
            sql.transaction(|db| {
                coven_database_base::row_queries::register_schema(db, &schema, tables)
            })?;
            sql.refresh_policy(sqlive::Refresh::Changed)?;
            return Ok((Vec::new(), schema));
        }
        Preparation::Writable { author, operation, audiences, before_commit, fills, waits } => {
            (author, operation, audiences, before_commit, fills, waits)
        }
    };
    let mut at = migrations.iter().find(|m| m.version > current).expect("pending migration");
    let device = author.0;
    progress.begin(
        coven_database_base::OpenStep::Migrating,
        migrations.iter().filter(|m| m.version > current).count() as u64,
    );
    // Coven stages each audience's copy of the current rows and checks a run
    // with a breaking migration against each copy (§18.3).
    let pending: Vec<&Migration> = migrations.iter().filter(|m| m.version > current).collect();
    let first = pending[0];
    let failed = |source: DbError| MigrationError::Failed {
        version: first.version,
        name: first.name,
        source: Box::new(source),
    };
    // The schema as the run finds it. Nothing has changed it yet, so the
    // shared listing has its tables.
    let listed = shared_main_tables(shared, sql)
        .map_err(DbError::from)
        .and_then(|tables| ListedSchema::of(sql, tables))
        .map_err(failed)?;
    let mut staged = None;
    if pending
        .iter()
        .any(|m| matches!(m.kind, crate::migrations::migration::MigrationKind::Breaking(_)))
    {
        staged = Some(audiences(sql, &listed).map_err(failed)?);
    }
    let result = sql.with_profile(|db| {
        db.transaction(|db| {
            let crate::migrations::migration_run::MigrationRun {
                outcomes,
                marker,
                unwritten,
                schema,
                listed: last_listed,
                started,
                taken_out,
            } = crate::migrations::migration_run::run(
                db,
                call,
                tables,
                migrations,
                current,
                supported,
                author,
                listed,
                staged.as_ref(),
                &mut at,
                progress,
            )?;
            // The migrations brought the schema to its newest version, which
            // the before-commit functions' compiled reads, and every later
            // step, rely on.
            coven_database_domains::sql::before_commit::validate(db, before_commit)?;
            check_app_schema(db, tables, compiled_schema)?;
            if let Some(staged) = staged.as_mut() {
                crate::migrations::audience_database::verify(
                    staged, db, call, &pending, &schema, tables, &started, &taken_out,
                )?;
            }
            let breaking = outcomes
                .iter()
                .filter(|outcome| outcome.change == coven_database_base::MigrationChange::Breaking)
                .map(|outcome| outcome.version)
                .max();
            let raises = if let Some(minimum) = breaking {
                // Coven captures the raise snapshots through the marker before
                // the app writes again. With no store, coven has no shared
                // version to raise, and a device that isn't registered has no
                // marker.
                let schema = coven_database_base::write_schema::WriteSchema::of(
                    db,
                    call,
                    tables.to_vec(),
                    schema.clone(),
                )?;
                if let Some(marker) = marker {
                    crate::migrations::raise_capture::capture(db, &schema, marker, supported)?;
                }
                crate::migrations::raise_capture::require(db, minimum)?;
                if unwritten.is_some() {
                    crate::migrations::migration_run::clear_synced_rows(db, call, &schema)?;
                }
                if let Some(crate::migrations::migration_run::Unwritten::Waits) = unwritten {
                    let unregistered = unregistered.ok_or(DbError::Invariant {
                        what: "an unregistered installation that migrates has sync's records",
                    })?;
                    unregistered(db, call, device)?;
                }
                true
            } else {
                // When the migrations only add, coven moves a raise that has not
                // published yet to this version and captures it again at this
                // version (§18.5).
                crate::migrations::raise_capture::raise_to(db, tables, device, supported)?
            };
            if raises {
                if let Some(operation) = operation {
                    crate::migrations::raise_capture::journal(db, operation, supported)?;
                }
            }
            // The run, and the rows it took out, put each file that lost a
            // reference in the list of files with none. A file that a row
            // names again, or whose record went with the rows, leaves it here.
            coven_database_domains::merge::file_protection::settle_unreferenced(db)?;
            // The run's statements made the last change to the main schema.
            coven_database_base::row_queries::register_schema(db, &schema, tables)?;
            db.refresh_policy(sqlive::Refresh::Listed(&last_listed))?;
            check_app_fills(db, tables, compiled_schema, fills)?;
            // The migrations changed the app's rows (§9.4).
            coven_database_domains::sql::before_commit::run(db, before_commit)?;
            Ok((outcomes, schema, last_listed))
        })
    });
    let (outcomes, schema, listed) = result.map_err(|source| match source {
        // The check refuses the store's schema, not a migration: the
        // migrations rolled back, and the store stays at its version.
        DbError::CompiledSchemaDiffers(_)
        | DbError::Schema(coven_database_base::SchemaError::Fill { .. }) => source.into(),
        source => OpenError::from(MigrationError::Failed {
            version: at.version,
            name: at.name,
            source: Box::new(source),
        }),
    })?;
    // The run's transaction committed, so the cookie the last listing was
    // made at is a committed one.
    shared.keep(listed);
    Ok((outcomes, schema))
}

#[cfg(test)]
#[path = "schema_preparation_tests.rs"]
mod tests;
