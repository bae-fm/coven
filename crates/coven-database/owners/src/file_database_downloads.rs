//! The downloads the app asked for (§17.8), as sync's worker runs them: which
//! are queued, the one that runs, what a run left, and the write that
//! finishes one.

use super::FileDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DatabaseChanges, DbError, DownloadId};
use coven_database_domains::files::{file_downloads, file_queue};
use coven_database_domains::sql::memory_facts::{end_run_with, RunningDownload};
use coven_database_domains::{Download, DownloadFailure, PreparedPin};
use coven_foundation::files::Flushed;

/// What holds downloads beside the facts of the connection, as committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DownloadHolds {
    /// The app paused downloads (§17.8).
    pub paused: bool,
    /// The app moves files only on unmetered networks (§17.9).
    pub unmetered_only: bool,
    /// A self-replacement pauses this device's writes (§12.3).
    pub keys_changing: bool,
    /// No storage location is recorded on this device.
    pub no_storage: bool,
}

fn holds(db: &StoreSql) -> Result<DownloadHolds, DbError> {
    Ok(DownloadHolds {
        paused: file_downloads::paused(db)?,
        unmetered_only: file_queue::unmetered_only(db)?,
        keys_changing: coven_database_domains::sending::operation::writes_paused(db)?,
        no_storage: db
            .query_row("SELECT storage='none' FROM coven_sync_status", [], |r| r.get(0))?,
    })
}

impl FileDatabase {
    /// Each download in queue order, with the record its last try left, and
    /// what holds them, read in one committed state.
    pub async fn download_queue<P: coven_database_base::PendingValue>(
        &self,
        subject: impl Fn(DownloadId) -> P::Subject + Send + 'static,
    ) -> Result<(Vec<(Download, Option<P>)>, DownloadHolds), DbError> {
        self.run(move |db, call, _, _, _| {
            coven_database_base::transaction_constants::read_with_constants(db, call, || {
                let downloads = file_downloads::read(db)?
                    .into_iter()
                    .map(|download| {
                        let record =
                            coven_database_base::pending::find::<P>(db, &subject(download.id))?;
                        Ok((download, record))
                    })
                    .collect::<Result<Vec<_>, DbError>>()?;
                Ok((downloads, holds(db)?))
            })
        })
        .await
    }

    /// What holds downloads, and whether the app still asks for the download
    /// `id`, if one is given, read in one committed state.
    pub async fn download_holds(
        &self,
        id: Option<DownloadId>,
    ) -> Result<(DownloadHolds, bool), DbError> {
        self.run(move |db, call, _, _, _| {
            coven_database_base::transaction_constants::read_with_constants(db, call, || {
                let asked = id.map_or(Ok(true), |id| file_downloads::asked(db, id))?;
                Ok((holds(db)?, asked))
            })
        })
        .await
    }

    /// Say that this process runs the download `id`, which
    /// `coven_download_phases` shows until `fail_download` records how the run
    /// failed or the guard drops.
    pub fn running_download(&self, id: DownloadId) -> Result<RunningDownload, DbError> {
        Ok(self.database.facts.running_download(id))
    }

    /// Record what a failed run of the download `id` left, which ends the run,
    /// and return whether the app still asks for it. The copies of a move that failed go, with
    /// the folders made for them.
    pub async fn fail_download<P: coven_database_base::PendingValue>(
        &self,
        id: DownloadId,
        failure: DownloadFailure<P>,
    ) -> Result<bool, DbError> {
        self.database
            .call(move |inner| {
                inner.with_files("fail a download", |writer, call, _| {
                    end_run_with(writer, id, |db| file_downloads::fail(db, call, id, &failure))
                })
            })
            .await
    }

    /// Pin the files of `download` from `prepared` and end it, in one write
    /// (§17.8). Nothing when the app no longer asks for it: false.
    pub async fn finish_pin(
        &self,
        download: Download,
        prepared: PreparedPin,
    ) -> Result<bool, DbError> {
        self.database.write(move |sql| sql.finish_download(&download, Some(prepared))).await
    }

    /// Switch the files of the move `download` to the copies it placed and
    /// end it, in one write (§17.3). It takes the flush of the batch those
    /// copies were written in: they are on the drive before the commit that
    /// records them (Appendix C.3). Nothing when the app no longer asks for
    /// it: false.
    pub async fn finish_move(
        &self,
        download: Download,
        _flushed: Flushed,
    ) -> Result<bool, DbError> {
        self.database.write(move |sql| sql.finish_download(&download, None)).await
    }

    /// A run of a move ended before its switch and holds its copies no more:
    /// when the app cancelled the move meanwhile, they go (Appendix C.3).
    pub async fn leave_move(&self) -> Result<(), DbError> {
        self.database
            .call(|inner| inner.with_files("leave a move", |_, _, _| Ok::<_, DbError>(())))
            .await
    }

    /// Observe the download worker's work: the downloads the app asked for,
    /// what their tries left, and their pause, the files coven pins itself,
    /// the setting to move files only on unmetered networks, and a
    /// self-replacement's write pause, which holds a move to this device
    /// (§12.3). The first report is the state now, which starts the worker's
    /// first run.
    pub fn download_work_changes(&self) -> DatabaseChanges<DbError> {
        let table = |table: &str, column: &str, inserted_only: bool| {
            sqlive::TableRead::new(
                table.into(),
                [column.into()].into(),
                sqlive::RowScope::All,
                inserted_only,
            )
        };
        self.database.observer.changes(
            vec![
                // A cancel, which deletes a download's row, stops its run.
                table("coven_downloads", "state", false),
                table("_coven_download_pause", "paused", false),
                table("_coven_pin_requests", "file", true),
                table("_coven_unmetered_only", "unmetered_only", false),
                table("_coven_write_pause", "paused", false),
            ],
            true,
            DbError::from,
        )
    }
}
