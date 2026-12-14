//! Preparing the store's schema as a connection opens: coven's internal
//! tables, then the app's rebuilt indexes and migrations.

use crate::migration::validate_versions;
use crate::{Migration, MigrationOutcome};
use coven_database_base::internal_schema;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::{CovenSchemaError, DbError, MigrationError, OpenError, SyncedTable};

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
            crate::sql_versions::record_library(db)?;
            Ok(db.batch(&format!("PRAGMA application_id = {}", internal_schema::VERSION))?)
        })
        .map_err(|source| CovenSchemaError::Failed { source: Box::new(source) })?;
    }
    Ok(())
}

/// The app's schema, read and checked against `tables`, the declarations it
/// opens with, when no migration is left to run.
pub fn checked_schema(sql: &StoreSql, tables: &[SyncedTable]) -> Result<Schema, OpenError> {
    let schema = Schema::read(sql, &coven_database_base::file_table::declared(tables))?;
    schema.validate(tables)?;
    coven_database_base::schema::validate_local_keys(sql, &schema, tables)?;
    coven_database_base::sqlite::check_followed_triggers(sql)?;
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
    Ok(schema)
}

/// How a connection prepares the app's schema as it opens.
pub enum Preparation<'a> {
    /// A read-only connection requires the app's versions rebuilt and the
    /// migrations done, and reports nothing.
    /// A read-only open, which runs no migration.
    ReadOnly {
        /// The app's before-commit functions.
        before_commit: &'a crate::before_commit::BeforeCommits,
    },
    /// A writable connection rebuilds what a new version of SQLite or of the
    /// app's collations and functions changes, then migrates.
    Writable {
        /// The device and wall clock authoring the migrations' write, and
        /// where the installation's state comes from.
        author: crate::migration_run::MigrationOrigin,
        /// How the device journals the raise a breaking migration publishes,
        /// when the composition root supplied one.
        operation: Option<&'a crate::migration::MigrationOperation>,
        /// Stages each audience's copy of the rows, which a run with a
        /// breaking migration is checked against (§18.3).
        audiences: &'a crate::audience_database::Stage<'a>,
        /// The app's before-commit function, which the migration's
        /// transaction runs last (§9.4).
        before_commit: &'a crate::before_commit::BeforeCommits,
    },
}

/// Check that the store's schema is the one the app's build compiled its
/// statements against, the merge of `compiled_schema`'s fingerprint texts,
/// when the app gave them (§4.2). Coven's own objects and functions, whose
/// names are reserved, count only when a text lists them (Appendix C.1).
pub fn check_compiled_schema(
    sql: &StoreSql,
    compiled_schema: Option<&[&'static str]>,
) -> Result<(), DbError> {
    match compiled_schema {
        Some(texts) => Ok(sql.check_compiled_schema(texts)?),
        None => Ok(()),
    }
}

/// Prepare the app's schema as `preparation` says, reporting a writable
/// connection's rebuild and migration steps to `progress`. Once the app's
/// schema is at its newest version, check it against `compiled_schema`.
/// Return each migration's outcome and the schema the app's declarations
/// read, which nothing changes afterwards.
#[allow(clippy::too_many_arguments)]
pub fn prepare_schema(
    sql: &mut StoreSql,
    call: &StoreCall<'_>,
    tables: &[SyncedTable],
    migrations: &[Migration],
    versions: &[crate::sql_versions::SqlVersion],
    compiled_schema: Option<&[&'static str]>,
    preparation: Preparation<'_>,
    progress: &mut coven_foundation::progress::ProgressReport<coven_database_base::OpenStep>,
) -> Result<(Vec<MigrationOutcome>, Schema), OpenError> {
    let supported = validate_versions(migrations)?;
    prepare_internal_schema(sql)?;
    // Rebuild the indexes, or on a read-only connection require them rebuilt,
    // before the app's migrations run, since their statements use the indexes.
    match &preparation {
        Preparation::ReadOnly { .. } => crate::sql_versions::require_built(sql, versions)?,
        Preparation::Writable { .. } => {
            crate::sql_versions::rebuild(sql, tables, versions, progress)?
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
    let (author, operation, audiences, before_commit) = match preparation {
        Preparation::ReadOnly { before_commit } => {
            let schema = checked_schema(sql, tables)?;
            crate::before_commit::validate(sql, before_commit)?;
            check_compiled_schema(sql, compiled_schema)?;
            sql.refresh_policy(sqlive::Refresh::Changed)?;
            return Ok((Vec::new(), schema));
        }
        Preparation::Writable { before_commit, .. } if current == supported => {
            let schema = checked_schema(sql, tables)?;
            crate::before_commit::validate(sql, before_commit)?;
            check_compiled_schema(sql, compiled_schema)?;
            sql.transaction(|db| {
                coven_database_base::row_queries::register_schema(db, &schema, tables)
            })?;
            sql.refresh_policy(sqlive::Refresh::Changed)?;
            return Ok((Vec::new(), schema));
        }
        Preparation::Writable { author, operation, audiences, before_commit } => {
            (author, operation, audiences, before_commit)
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
    let mut staged = None;
    if pending.iter().any(|m| matches!(m.kind, crate::migration::MigrationKind::Breaking(_))) {
        let first = pending[0];
        let before = audiences(sql, call);
        staged = Some(before.map_err(|source| MigrationError::Failed {
            version: first.version,
            name: first.name,
            source: Box::new(source),
        })?);
    }
    let result = sql.with_profile(|db| {
        db.transaction(|db| {
            let crate::migration_run::MigrationRun { outcomes, marker, schema } =
                crate::migration_run::run(
                    db, call, tables, migrations, current, supported, author, &mut at, progress,
                )?;
            // The migrations brought the schema to its newest version, which
            // the before-commit functions' compiled reads, and every later
            // step, rely on.
            crate::before_commit::validate(db, before_commit)?;
            check_compiled_schema(db, compiled_schema)?;
            if let Some(staged) = staged.as_mut() {
                crate::audience_database::verify(staged, db, call, &pending, tables)?;
            }
            let breaking = outcomes
                .iter()
                .filter(|outcome| outcome.change == coven_database_base::MigrationChange::Breaking)
                .map(|outcome| outcome.version)
                .max();
            let raises = if let Some(minimum) = breaking {
                // Coven captures the raise snapshots through the marker before
                // the app writes again. With no store, coven has no shared
                // version to raise, and an installation that loads its store has
                // no marker.
                let schema = coven_database_base::write_schema::WriteSchema::of(
                    db,
                    call,
                    tables.to_vec(),
                    schema.clone(),
                )?;
                // Coven rebuilds a circle that still waits for its rebuild to
                // this migration's version, in this migration's transaction.
                if let Some(marker) = marker {
                    coven_database_base::reload_gate::follow(db, marker)?;
                }
                if let Some(marker) = marker {
                    crate::raise_capture::capture(db, &schema, marker, supported)?;
                }
                crate::raise_capture::require(db, minimum)?;
                true
            } else {
                // When the migrations only add, coven moves a raise that has not
                // published yet to this version and captures it again at this
                // version (§18.5).
                crate::raise_capture::raise_to(db, tables, device, supported)?
            };
            if raises {
                if let Some(operation) = operation {
                    crate::raise_capture::journal(db, operation, supported)?;
                }
            }
            // The run's statements made the last change to the main schema.
            coven_database_base::row_queries::register_schema(db, &schema, tables)?;
            db.refresh_policy(sqlive::Refresh::Whole)?;
            // The migrations changed the app's rows (§9.4).
            crate::before_commit::run(db, before_commit)?;
            Ok((outcomes, schema))
        })
    });
    result.map_err(|source| match source {
        // The check refuses the store's schema, not a migration: the
        // migrations rolled back, and the store stays at its version.
        DbError::CompiledSchemaDiffers(_) | DbError::UnusableFingerprint(_) => source.into(),
        source => {
            MigrationError::Failed { version: at.version, name: at.name, source: Box::new(source) }
                .into()
        }
    })
}
