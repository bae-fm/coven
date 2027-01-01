//! A rebuild's migration, reading forward and export (§18.3): the steps that
//! turn the circle loaded at its version into the circle at the app's.

use super::{removed_after, RebuildDatabase, RebuildError};
use crate::SnapshotStaging;
use coven_database_base::DbError;
use coven_database_transactions::migrations::migration_run::RebuildWrite;
use coven_database_transactions::SnapshotWriteError;
use coven_foundation::id_source::KeyId;

/// The staging a rebuild's circle is exported into stopped taking frames.
#[derive(Debug, thiserror::Error)]
#[error("the snapshot's staging stopped taking frames")]
pub struct ExportStopped;

impl coven_foundation::task::CarriesBug for ExportStopped {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        None
    }
}

impl RebuildDatabase {
    /// Migrate the rebuild's store, which holds only the store, up to
    /// `version`, the version of the circle about to load, where no marker of
    /// this device made those rows (§18.3). The migration write is of a new
    /// device id, which no device has, in the slot before the marker's. The export
    /// leaves it out.
    ///
    /// A failure removes the rebuild's folder, as `open_rebuild` does.
    pub async fn migrate_store_to(&mut self, version: u32) -> Result<(), RebuildError> {
        let Some(database) = &self.database else {
            return Err(DbError::StoreClosed.into());
        };
        let schema_version = match super::next_past(&self.inputs, version) {
            Some(next) => self.inputs.migrations[..next].last(),
            None => self.inputs.migrations.last(),
        }
        .map_or(0, |migration| migration.version);
        let device = self.ids.new_device_id();
        let header = database
            .call(move |inner| {
                inner.access.with_reader(|sql, _| {
                    let applied = coven_database_base::sequence::applied(sql)?;
                    let latest = coven_database_base::write_encoding::latest_timestamp(sql)?;
                    Ok::<_, DbError>(coven_format::write::WriteHeader {
                        position: coven_merge::WriteId { device, number: 1 },
                        timestamp: coven_database_base::write_encoding::timestamp(
                            latest,
                            std::time::UNIX_EPOCH,
                            device,
                        )?,
                        read_through: applied - 2,
                        schema_version,
                        disposition: coven_format::write::WriteDisposition::Migration,
                    })
                })
            })
            .await?;
        self.of_no_device = Some(header.position);
        self.run(RebuildWrite::OfNoDevice(header), version).await
    }

    /// Run one step's migrations in one run: those the rebuild's store hasn't,
    /// before the app's first breaking one past `breaking`, or through its
    /// newest. The breaking ones make the migration write `header` and not a
    /// new one: the device's marker at the place the store has read to
    /// (§18.3). The store is closed and opened again at that version; the
    /// per-audience check of the run's reads (§18.3) runs here as on any
    /// breaking open.
    ///
    /// A failure removes the rebuild's folder, as `open_rebuild` does; the
    /// caller's `discard` after it finds nothing left.
    pub async fn migrate(
        &mut self,
        header: coven_format::write::WriteHeader,
        breaking: u32,
    ) -> Result<(), RebuildError> {
        self.run(RebuildWrite::Marker(header), breaking).await
    }

    /// [`Self::migrate`], making the migration write `write`.
    async fn run(&mut self, write: RebuildWrite, breaking: u32) -> Result<(), RebuildError> {
        let Some(database) = self.database.take() else {
            return Err(DbError::StoreClosed.into());
        };
        let closed = database.close().await;
        let result = match closed {
            Err(error) => Err(RebuildError::from(error)),
            Ok(()) => {
                let (migrations, tables) = match super::next_past(&self.inputs, breaking) {
                    Some(next) => super::before(&self.inputs, next),
                    None => (&self.inputs.migrations[..], &self.inputs.tables[..]),
                };
                super::opener(
                    &self.inputs,
                    migrations,
                    tables,
                    &self.scratch,
                    &self.clock,
                    &self.ids,
                )
                .rebuilding(write)
                .open()
                .await
                .map_err(RebuildError::from)
            }
        };
        match result {
            Ok(database) => self.reopened(database).await,
            Err(operation) => Err(removed_after(&self.parent, operation).await),
        }
    }

    /// Stage the circle's counted state at the slot the rebuild's store has
    /// applied as the snapshot `id`, sealed under `key`, beside the others of
    /// `into`, the load that installs it, then remove the rebuild (§18.3). The rows are the circle's, migrated, as
    /// a device that held the circle and migrated would write them; the
    /// raise captures the rebuild's store made are not consulted, since it
    /// sends nothing. Returns the staging, finished, for the caller to load,
    /// and what the snapshot attests, as the raise that follows will (D7.5),
    /// which the install checks it against; on a failure the rebuild is
    /// removed, nothing stays staged in `into` and the failure is returned.
    pub async fn export(
        mut self,
        id: coven_format::admin::SnapshotFileId,
        key: KeyId,
        hasher: coven_crypto::AuthorshipHasher,
        into: &crate::LoadStagings,
    ) -> Result<(SnapshotStaging, Option<coven_database_domains::AttestingRaise>), RebuildError>
    {
        let exported = self.stage_export(id, key, hasher, into).await;
        let removed = self.discard_inner().await;
        match (exported, removed) {
            (Ok(exported), Ok(())) => Ok(exported),
            (Ok((staging, _)), Err(error)) => Err(refused(staging, error).await),
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(cleanup)) => Err(RebuildError::Cleanup {
                operation: Box::new(error),
                cleanup: Box::new(cleanup),
            }),
        }
    }

    async fn stage_export(
        &self,
        id: coven_format::admin::SnapshotFileId,
        key: KeyId,
        hasher: coven_crypto::AuthorshipHasher,
        into: &crate::LoadStagings,
    ) -> Result<(SnapshotStaging, Option<coven_database_domains::AttestingRaise>), RebuildError>
    {
        let Some(database) = &self.database else {
            return Err(DbError::StoreClosed.into());
        };
        if let Some(write) = self.of_no_device {
            database
                .call(move |inner| {
                    inner.access.with_writer(|writer, _| {
                        writer.transaction(|sql| {
                            coven_database_domains::merge::write_commit::take_from_its_slot(
                                sql, write,
                            )
                        })
                    })
                })
                .await?;
        }
        let audience = id.audience.clone();
        let (prefixes, prefix) = tokio::sync::oneshot::channel();
        let (frames, received) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
        let writing = database.write_counted_snapshot(
            id.clone(),
            key,
            hasher,
            move |header| {
                let prefix = coven_format::sealed_snapshot::SnapshotObjectPrefix {
                    audience,
                    key,
                    after: header.after,
                    through: header.through,
                    purpose: coven_format::sequence::Purpose::Ordinary,
                };
                prefixes.send(prefix).ok().ok_or(ExportStopped)
            },
            move |frame| frames.blocking_send(frame).ok().ok_or(ExportStopped),
        );
        let staging = async {
            // This block's own, so it drops however the block ends: a writer
            // that waits to send a frame then stops.
            let mut received = received;
            let Ok(prefix) = prefix.await else {
                return Ok(None);
            };
            let mut staging = into.stage_snapshot(id, prefix).await?;
            let mut batch = Vec::new();
            let fed = async {
                while let Some(frame) = received.recv().await {
                    batch.extend(frame);
                    if batch.len() >= SnapshotStaging::BATCH {
                        staging.stage(std::mem::take(&mut batch)).await?;
                    }
                }
                if !batch.is_empty() {
                    staging.stage(batch).await?;
                }
                staging.finish().await
            }
            .await;
            match fed {
                Ok(()) => Ok(Some(staging)),
                Err(error) => {
                    Err(crate::database::input_database::staging::refuse(vec![staging], error)
                        .await)
                }
            }
        };
        let (written, staged) = tokio::join!(writing, staging);
        match (written, staged) {
            (Ok(raise), Ok(Some(staging))) => Ok((staging, raise)),
            (Ok(_), Ok(None)) => Err(DbError::Invariant {
                what: "a snapshot's writer names its prefix before its first frame",
            }
            .into()),
            // The staging failed, and the writer with it where it still had
            // frames to send: the staging's failure says why.
            (Ok(_) | Err(SnapshotWriteError::Output(ExportStopped)), Err(error)) => {
                Err(error.into())
            }
            (Err(error), Ok(staging)) => {
                let error = RebuildError::from(error);
                match staging {
                    Some(staging) => Err(refused(staging, error).await),
                    None => Err(error),
                }
            }
            (Err(error), Err(_)) => Err(error.into()),
        }
    }
}

/// `error` after discarding `staging`.
async fn refused(staging: SnapshotStaging, error: RebuildError) -> RebuildError {
    match staging.discard().await {
        Ok(()) => error,
        Err(cleanup) => RebuildError::Cleanup {
            operation: Box::new(error),
            cleanup: Box::new(RebuildError::Database(cleanup)),
        },
    }
}

#[cfg(test)]
#[path = "circle_rebuild_migration_tests.rs"]
mod tests;
