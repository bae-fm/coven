//! What app SQL reads of this process's memory, which no table of the
//! database holds (§4): the stored objects it is sending, those it is
//! downloading whole (`transfers_in_flight.rs`), the download it runs, the
//! device's network as it last heard of it (`network_facts.rs`), the
//! sync it runs (`sync_run_facts.rs`), and the app's own facts, in the host
//! tables the app declares (`app_host_tables.rs`). Each
//! fact is a row of a host table (`coven_schema::MEMORY_TABLES`, or the
//! app's), keyed by
//! what it is a fact of, which sqlive keeps in memory beside the store's
//! database: coven's views read the tables, each transaction reads them as its
//! snapshot saw them, and a change to a row runs again the live queries that
//! read what its key gives them (sqlive's SPEC.md section 3). How far the
//! running pass has got (`pass_progress.rs`) is kept here too, in no table:
//! no SQL reads it.

use crate::files::folder_copies::{CopiesHeld, HeldCopies};
use coven_database_base::app_host_tables::{AppHostTables, HostTableRows};
use coven_database_base::network_facts::NetworkFacts;
use coven_database_base::pass_progress::PassReports;
use coven_database_base::pending::state_transaction_with_host_rows;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::sync_run_facts::{self, SyncRun, SyncRunFacts};
use coven_database_base::transfers_in_flight::TransfersInFlight;
use coven_database_base::{DbError, DownloadId};
use coven_foundation::counted::{UnderWay, Working};
use sqlive::{HostTables, Setup, SqlValue};
use std::collections::BTreeSet;

/// The facts of one open store and what changes them: the transfers in flight,
/// the download it runs, the copies a move holds and those being removed, the network, the sync it
/// runs, how far its pass has got and the app's own. Clones share them.
#[derive(Clone)]
pub struct ProcessFacts {
    /// The facts as app SQL reads them, coven's tables and the app's.
    tables: HostTables,
    /// The app's host tables among `tables`.
    app: AppHostTables,
    /// The paths of the copies that the running move holds.
    copies: HeldCopies,
    /// The removals of copies, and of the folders made for them, under way:
    /// each chosen under the writer, and run once it is free.
    removals: UnderWay,
    /// The files this process is sending and downloading now.
    transfers: TransfersInFlight,
    /// The device's network as this process last heard of it.
    network: NetworkFacts,
    /// The sync this process runs.
    sync_run: SyncRunFacts,
    /// How far the running pass of that sync has got.
    pass: PassReports,
}

impl ProcessFacts {
    /// No transfer in flight, no download running, no copy held, no network heard of
    /// yet, no sync run and no row in the `app`'s host tables, whose transfers' watches
    /// follow `observer`.
    pub fn new(observer: StoreHandle, app: &AppHostTables) -> sqlive::rusqlite::Result<Self> {
        let declarations: Vec<&str> =
            coven_schema::MEMORY_TABLES.iter().chain(app.declarations()).copied().collect();
        let tables = HostTables::new(&declarations)?;
        Ok(Self {
            app: app.clone(),
            copies: HeldCopies::new(),
            removals: UnderWay::new(),
            transfers: TransfersInFlight::new(observer.clone(), tables.clone()),
            pass: PassReports::new(observer),
            network: NetworkFacts::new(tables.clone()),
            sync_run: SyncRunFacts::new(tables.clone()),
            tables,
        })
    }

    /// Where the running pass reports how far it has got.
    pub fn pass(&self) -> PassReports {
        self.pass.clone()
    }

    /// The files this process is sending, as the upload worker marks them.
    pub fn uploads(&self) -> coven_database_base::InFlight {
        self.transfers.uploads()
    }

    /// The files this process is downloading whole, as each file's download
    /// marks them.
    pub fn downloads(&self) -> coven_database_base::InFlight {
        self.transfers.downloads()
    }

    /// Hold the copies at `paths` for the running move, as `HeldCopies::hold`
    /// does.
    pub fn hold_copies(&self, paths: Vec<String>) -> CopiesHeld {
        self.copies.hold(paths)
    }

    /// The paths of the copies that the running move holds, which none changes
    /// while `read` runs.
    pub fn with_held_copies<R>(&self, read: impl FnOnce(&BTreeSet<String>) -> R) -> R {
        self.copies.with(read)
    }

    /// Count a removal of copies, and of the folders made for them, as under
    /// way until the returned guard drops. One begins under the writer that
    /// chose it, and ends once the copies' records are gone.
    pub fn begin_copy_removal(&self) -> Working {
        self.removals.begin()
    }

    /// Resolves once no removal of copies is under way.
    pub async fn copies_removed(&self) {
        self.removals.done().await;
    }

    /// Say that this process runs the download `id`, until the commit that
    /// saves what its run left (`end_run_with`) or the returned guard's drop.
    pub fn running_download(&self, id: DownloadId) -> RunningDownload {
        self.tables.change(|rows| rows.put(RUNNING, vec![SqlValue::Integer(id.0)]));
        RunningDownload { tables: self.tables.clone(), id }
    }

    /// The store's watch says the network is now `network`.
    pub fn record_network(&self, network: coven_foundation::network_watch::NetworkState) {
        self.network.set(network);
    }

    /// Change the facts of the sync this process runs with `change`, which
    /// returns what to give the caller.
    pub fn change_sync_run<R>(&self, change: impl FnOnce(&mut SyncRun) -> R) -> R {
        self.sync_run.change(change)
    }

    /// Change the rows of the app's host tables with `edit`, all at once, as
    /// `HostTables::change` does.
    pub fn change_app_tables<R>(&self, edit: impl FnOnce(&mut HostTableRows<'_, '_>) -> R) -> R {
        self.tables.change(|rows| edit(&mut HostTableRows::new(rows, &self.app)))
    }

    /// Read the facts' tables on a connection to the store's database.
    pub fn register(
        &self,
        setup: &Setup<'_, coven_database_base::app_policy::CovenPolicy>,
    ) -> sqlive::rusqlite::Result<()> {
        setup.host_tables(&self.tables)
    }
}

/// The host table of the download that this process runs.
const RUNNING: &str = "_coven_running_download";

/// One run of a download, which `coven_download_phases` shows as running
/// until the commit that saves what the run left, or until this drops.
pub struct RunningDownload {
    tables: HostTables,
    id: DownloadId,
}

impl Drop for RunningDownload {
    fn drop(&mut self) {
        self.tables.change(|rows| stop_showing(rows, self.id));
    }
}

/// No download `id` runs here any more.
fn stop_showing(rows: &mut sqlive::HostRows<'_>, id: DownloadId) {
    rows.delete(RUNNING, &[SqlValue::Integer(id.0)]);
}

/// Save with `save`, in a transaction on `writer`, what a run of the download
/// `id` left. The run ends in the transaction's commit, so each read sees the
/// download either running or as the run left it.
pub fn end_run_with<T>(
    writer: &mut StoreSql,
    id: DownloadId,
    save: impl FnOnce(&StoreSql) -> Result<T, DbError>,
) -> Result<T, DbError> {
    state_transaction_with_host_rows(writer, save, |rows| stop_showing(rows, id))
}

/// Change the sync `facts`' process runs with `change`, in the commit of the
/// transaction on `writer` that `save` writes, as `sync_run_facts::change_with`
/// does.
pub fn change_sync_run_with(
    writer: &mut StoreSql,
    facts: &ProcessFacts,
    save: impl FnOnce(&StoreSql) -> Result<(), DbError>,
    change: impl FnOnce(&mut SyncRun) -> Result<(), DbError>,
) -> Result<(), DbError> {
    sync_run_facts::change_with(writer, &facts.sync_run, save, change)
}

#[cfg(test)]
#[path = "memory_facts_tests.rs"]
mod tests;
