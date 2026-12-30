//! The database a rebuild of a circle runs in: a coven store of its own, in
//! the folder `rebuild` of the store's folder, at the version the circle is
//! at, holding this device's copy of the store and the circle as they were
//! (§18.3). The real store is changed only by installing what the rebuild
//! makes, never by running it.

use super::builder::OpenInputs;
use super::{DatabaseBuilder, StoreDatabase};
use coven_database_base::{CovenSchemaError, DbError, MigrationError, OpenError, SyncedTable};
use coven_database_transactions::migrations::migration::MigrationKind;
use coven_database_transactions::{Migration, SnapshotWriteError};
use coven_foundation::clock::ClockRef;
use coven_foundation::files::{FileError, SettingsError, StoreDir, StoreDirAccess};
use coven_foundation::id_source::IdSourceRef;
use coven_merge::Audience;

/// Why a rebuild could not run.
#[derive(Debug, thiserror::Error)]
pub enum RebuildError {
    /// The app has no breaking migration past the circle's version: nothing
    /// to rebuild it for.
    #[error("{circle} at version {version} is not below a breaking migration")]
    NotBelow {
        /// The circle.
        circle: Audience,
        /// Its version.
        version: u32,
    },
    /// The rebuild's store could not open at the circle's version or migrate.
    #[error(transparent)]
    Open(#[from] OpenError),
    /// The circle's state could not be read out of the rebuild's store.
    #[error(transparent)]
    Export(#[from] SnapshotWriteError<ExportStopped>),
    /// The rebuild's store failed.
    #[error(transparent)]
    Database(#[from] DbError),
    /// The rebuild's folder could not be made.
    #[error("the rebuild's store: {0}")]
    Directory(#[from] SettingsError),
    /// The rebuild's folder could not be removed.
    #[error("the rebuild's folder: {0}")]
    Folder(#[from] FileError),
    /// A rebuild failed, and so did removing what it left.
    #[error("{operation}; removing what it left also failed: {cleanup}")]
    Cleanup {
        /// The failure that ended the rebuild.
        operation: Box<RebuildError>,
        /// The failure of the removal that followed.
        cleanup: Box<RebuildError>,
    },
}

impl RebuildError {
    /// The failed database call that ended the rebuild, when one did.
    pub fn database_error(&self) -> Option<&DbError> {
        match self {
            Self::Database(error)
            | Self::Open(OpenError::Database(error))
            | Self::Export(SnapshotWriteError::Database(error)) => Some(error),
            Self::Open(
                OpenError::Migration(MigrationError::Failed { source, .. })
                | OpenError::CovenSchema(CovenSchemaError::Failed { source }),
            ) => Some(source),
            Self::Cleanup { operation, .. } => operation.database_error(),
            Self::NotBelow { .. }
            | Self::Open(
                OpenError::Migration(
                    MigrationError::NotContiguous { .. } | MigrationError::SchemaTooNew { .. },
                )
                | OpenError::CovenSchema(
                    CovenSchemaError::ReadOnly | CovenSchemaError::SchemaTooNew { .. },
                )
                | OpenError::Settings(_)
                | OpenError::Lock(_)
                | OpenError::MissingConfiguration { .. }
                | OpenError::Bug(_),
            )
            | Self::Export(SnapshotWriteError::Format(_) | SnapshotWriteError::Output(_))
            | Self::Directory(_)
            | Self::Folder(_) => None,
        }
    }

    /// Whether the app's migration can't run over the rows the rebuild made, or its
    /// converter over a landed change. Neither the rows as of a marker's place nor
    /// the change can differ later, so the same migration fails on them each time. A full disk, a busy file or a bug is none of these (§18.3).
    pub fn cannot_migrate(&self) -> bool {
        if matches!(self, Self::Database(DbError::ConversionFailed { .. })) {
            return true;
        }
        let Self::Open(OpenError::Migration(MigrationError::Failed { source, .. })) = self else {
            return false;
        };
        match source.as_ref() {
            DbError::Sqlite(error) => {
                use sqlive::rusqlite::ErrorCode;
                !coven_database_base::sqlite_error_is_disk(error)
                    && !matches!(
                        error.sqlite_error_code(),
                        Some(
                            ErrorCode::OutOfMemory
                                | ErrorCode::DatabaseBusy
                                | ErrorCode::DatabaseLocked
                                | ErrorCode::FileLockingProtocolFailed
                                | ErrorCode::OperationInterrupted
                        )
                    )
            }
            DbError::Schema(_)
            | DbError::StatementFailed
            | DbError::ReferenceAudience { .. }
            | DbError::KeyNotUuid { .. }
            | DbError::InvalidAudience { .. }
            | DbError::InvalidWrite { .. }
            | DbError::WriteFormat(_)
            | DbError::TooLarge { .. }
            | DbError::TotalTooLarge { .. }
            | DbError::MigrationKindMismatch { .. }
            | DbError::MigrationReadsAcross { .. } => true,
            _ => false,
        }
    }
}

/// A rebuild's store, open at the version its circle is at. Its owner is the
/// only one that writes to it or closes it; `discard` closes it and removes
/// its folder.
pub struct RebuildDatabase {
    /// None once `discard` took it to close.
    database: Option<StoreDatabase>,
    /// The rebuild's own store, which `migrate` opens again.
    scratch: StoreDir,
    /// What the real store opened with.
    inputs: OpenInputs,
    /// This device's changes of the store that a circle's rebuild leaves out.
    left_out: Vec<coven_format::write_sources::ChangeId>,
    /// The write of no device that migrated the store's rows alone, if one did.
    of_no_device: Option<coven_merge::WriteId>,
    clock: ClockRef,
    ids: IdSourceRef,
    /// The real store's handle, whose `coven_library_bytes` counts the
    /// rebuild's store while its folder is there: the folder is on this
    /// device's disk, so the storage figures count it (§17.8).
    parent: StoreDatabase,
}

impl StoreDatabase {
    /// Open a database of its own for rebuilding `circle`, which is at
    /// breaking version `version`: the app's migrations through the version
    /// before the first breaking one past `version`, declared as that
    /// migration's `starts_from` (§18.3). A circle with no breaking
    /// migration past its version is `NotBelow`. A leftover rebuild from a
    /// crash is replaced; on a failure nothing is left behind. The rebuild
    /// reads the store without the changes `left_out`, which are this device's
    /// and which the store refused.
    pub async fn open_rebuild(
        &self,
        circle: Audience,
        version: u32,
        left_out: Vec<coven_format::write_sources::ChangeId>,
    ) -> Result<RebuildDatabase, RebuildError> {
        let (real, inputs, clock, ids) = self
            .call(|inner| {
                Ok::<_, DbError>((
                    inner.access.directory.clone(),
                    inner.open_inputs.clone(),
                    inner.clock.clone(),
                    inner.ids.clone(),
                ))
            })
            .await?;
        let first = first_past(&inputs, &circle, version)?;
        // Delete a leftover rebuild's folder and its row, then add the new
        // rebuild's row at no bytes before making its folder (§17.8).
        self.remove_rebuild().await?;
        self.begin_counting_rebuild().await?;
        let scratch = match real.rebuild_directory().await {
            Ok(scratch) => scratch,
            Err(operation) => return Err(removed_after(self, operation.into()).await),
        };
        let (migrations, tables) = before(&inputs, first);
        let opened = opener(&inputs, migrations, tables, &scratch, &clock, &ids)
            .loading_store()
            .open()
            .await;
        let database = match opened {
            Ok(database) => database,
            Err(operation) => return Err(removed_after(self, operation.into()).await),
        };
        let counted = self.count_rebuild(&database).await;
        let mut rebuild = RebuildDatabase {
            database: Some(database),
            scratch,
            inputs,
            left_out,
            of_no_device: None,
            clock,
            ids,
            parent: self.clone(),
        };
        match counted {
            Ok(()) => Ok(rebuild),
            Err(operation) => Err(match rebuild.discard_inner().await {
                Ok(()) => operation.into(),
                Err(cleanup) => RebuildError::Cleanup {
                    operation: Box::new(operation.into()),
                    cleanup: Box::new(cleanup),
                },
            }),
        }
    }
}

impl RebuildDatabase {
    /// Begin staging a snapshot into the rebuild's store (§16.2).
    pub async fn stage_snapshot(
        &self,
        id: coven_format::admin::SnapshotFileId,
        prefix: coven_format::sealed_snapshot::SnapshotObjectPrefix,
    ) -> Result<crate::SnapshotStaging, DbError> {
        let Some(database) = &self.database else {
            return Err(DbError::StoreClosed);
        };
        database.stage_snapshot(id, prefix).await
    }

    /// Load snapshots staged here and the slots after them into the
    /// rebuild's store, as a device loads them (§16.2).
    ///
    /// The store's parts in slots after `store_through` aren't read: past the
    /// slot before the store's raise beyond the circle's version, the store
    /// holds no rows at the circle's version. A write above the rebuild's
    /// version is kept as a frozen lost value naming the breaking version it
    /// needs, not waited for (§18.3).
    pub async fn load<P: coven_database_base::PendingValue, W>(
        &self,
        reload: coven_database_transactions::SnapshotReload<
            crate::SnapshotStaging,
            coven_database_transactions::DownloadedWriteStream<W>,
        >,
        store_through: u64,
    ) -> Result<(), DbError>
    where
        W: std::io::Read + Send + 'static,
    {
        let Some(database) = &self.database else {
            return Err(DbError::StoreClosed);
        };
        let rebuilding = coven_database_base::snapshot_coverage::Rebuilding {
            store_through,
            breaking: self.inputs.breaking(),
            left_out: self.left_out.clone(),
        };
        database.load_through::<P, W>(reload, None, Some(rebuilding), None).await
    }

    /// Close the rebuild's store and remove its folder with its row in the
    /// real store's `coven_library_bytes`, reporting the first failure
    /// (both, as `Cleanup`, when both fail).
    pub async fn discard(mut self) -> Result<(), RebuildError> {
        self.discard_inner().await
    }

    async fn discard_inner(&mut self) -> Result<(), RebuildError> {
        let closed = match self.database.take() {
            Some(database) => database.close().await.map_err(RebuildError::from),
            None => Ok(()),
        };
        let removed = self.parent.remove_rebuild().await;
        match (closed, removed) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(cleanup)) => Err(cleanup.into()),
            (Err(operation), Ok(())) => Err(operation),
            (Err(operation), Err(cleanup)) => Err(RebuildError::Cleanup {
                operation: Box::new(operation),
                cleanup: Box::new(cleanup.into()),
            }),
        }
    }

    /// Count the rebuild's store, just opened again, in the real store's
    /// `rebuild` row, and keep it.
    async fn reopened(&mut self, database: StoreDatabase) -> Result<(), RebuildError> {
        let counted = self.parent.count_rebuild(&database).await;
        self.database = Some(database);
        Ok(counted?)
    }
}

/// The position of the first breaking migration past `version`, which is
/// where a store at `version` stops.
fn first_past(inputs: &OpenInputs, circle: &Audience, version: u32) -> Result<usize, RebuildError> {
    next_past(inputs, version)
        .ok_or_else(|| RebuildError::NotBelow { circle: circle.clone(), version })
}

/// The position of the first breaking migration past `version`, if the app has
/// one.
fn next_past(inputs: &OpenInputs, version: u32) -> Option<usize> {
    inputs
        .migrations
        .iter()
        .position(|m| m.version > version && matches!(m.kind, MigrationKind::Breaking(_)))
}

/// The app's migrations before its migration number `first`, and the synced
/// tables that one starts from.
fn before(inputs: &OpenInputs, first: usize) -> (&[Migration], &[SyncedTable]) {
    (&inputs.migrations[..first], &inputs.migrations[first].starts_from)
}

/// The builder of the store in the rebuild's folder `scratch`, which runs
/// `migrations` and declares `tables`. Each step of a rebuild opens its store
/// with it, and adds the step's installation.
///
/// The app's host tables are declared, and empty. Each handle opens with no
/// rows in them (coven.md §4.1), and a migration runs inside the open, before
/// the app can put one, so the device's ordinary open reads them empty too. A
/// rebuild must give the rows that each holder's migration gives, so this store
/// gets no rows of the app's own handle.
///
/// The store leaves out these settings of the app's ordinary open:
///
/// - `compiled_schema` describes the newest version alone, and the app runs no
///   compiled statement on this store.
/// - `before_commit`: its functions write local tables alone, which the
///   exported snapshot lacks, and at an earlier version a table that one
///   follows may not exist yet.
/// - `fills`: at an earlier version a trigger or table that one names may not
///   exist yet, so a load into this store runs the triggers for each row.
/// - `joining_write` and `migration_operation`: this store sends nothing and is
///   no device's own.
/// - `pending_records` is sync's type for the record that a breaking migration
///   makes of each audience's wait for its rebuild (§18.3). Only an `Own` or
///   `Loading` installation that has a store and isn't registered makes one.
///   `open_rebuild` opens as `Loading` on a new, empty database that has no
///   store yet, and a rebuild's steps open as `Rebuilding`, so neither makes
///   one.
fn opener(
    inputs: &OpenInputs,
    migrations: &[Migration],
    tables: &[SyncedTable],
    scratch: &StoreDir,
    clock: &ClockRef,
    ids: &IdSourceRef,
) -> DatabaseBuilder {
    DatabaseBuilder::new(scratch.clone(), inputs.build)
        .synced_tables(tables.to_vec())
        .migrations(migrations.to_vec())
        .namespaces(inputs.namespaces.clone())
        .sqlite_settings(inputs.sqlite.clone())
        .sql_functions(inputs.functions.clone())
        .sync_functions_as_opened(inputs.sync_functions.clone())
        .host_tables(&inputs.host_tables)
        .clock(clock.clone())
        .id_source(ids.clone())
}

/// `operation` after removing the rebuild's folder and its row in the real
/// store `parent`.
async fn removed_after(parent: &StoreDatabase, operation: RebuildError) -> RebuildError {
    match parent.remove_rebuild().await {
        Ok(()) => operation,
        Err(cleanup) => RebuildError::Cleanup {
            operation: Box::new(operation),
            cleanup: Box::new(cleanup.into()),
        },
    }
}

#[path = "circle_rebuild_migration.rs"]
mod migration;
pub use migration::ExportStopped;

#[cfg(test)]
#[path = "circle_rebuild_tests.rs"]
pub(crate) mod tests;
