//! What app SQL reads of this process's memory, which no table of the
//! database holds (§4): the stored objects it is sending, those it is
//! downloading for pins (`transfers_in_flight.rs`), the device-only copies it
//! is downloading and those it still reserves (`file_database_copies.rs`),
//! the device's network as it last heard of it (`network_facts.rs`), the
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

use crate::files::folder_copies::{
    CopyDownload, CopyNames, CopyPaths, ReservedCopies, ReservedCopy,
};
use coven_database_base::app_host_tables::{AppHostTables, HostTableRows};
use coven_database_base::network_facts::NetworkFacts;
use coven_database_base::pass_progress::PassReports;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::sync_run_facts::{self, SyncRun, SyncRunFacts};
use coven_database_base::transfers_in_flight::TransfersInFlight;
use coven_database_base::DbError;
use sqlive::{HostTables, Setup};
use std::collections::BTreeMap;

/// The facts of one open store and what changes them: the transfers in
/// flight, the device-only copies, the network, the sync it runs, how far
/// its pass has got and the app's own. Clones share them.
#[derive(Clone)]
pub struct ProcessFacts {
    /// The facts as app SQL reads them, coven's tables and the app's.
    tables: HostTables,
    /// The app's host tables among `tables`.
    app: AppHostTables,
    /// The paths of copies reserved to make files device-only, with the
    /// calls reserving them.
    reserved: ReservedCopies,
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
    /// No transfer in flight, no copy reserved, no network heard of yet, no
    /// sync run and no row in the `app`'s host tables, whose transfers'
    /// watches follow `observer`.
    pub fn new(observer: StoreHandle, app: &AppHostTables) -> sqlive::rusqlite::Result<Self> {
        let declarations: Vec<&str> =
            coven_schema::MEMORY_TABLES.iter().chain(app.declarations()).copied().collect();
        let tables = HostTables::new(&declarations)?;
        Ok(Self {
            app: app.clone(),
            reserved: ReservedCopies::new(tables.clone()),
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

    /// The files this process is downloading to keep whole, as each pin's
    /// download marks them.
    pub fn downloads(&self) -> coven_database_base::InFlight {
        self.transfers.downloads()
    }

    /// Mark one device-only copy as downloading for the returned guard's scope.
    pub fn downloading_copy(
        &self,
        path: String,
    ) -> Result<CopyDownload, coven_database_base::DbError> {
        CopyDownload::start(self.tables.clone(), path)
    }

    /// Reserve the copy paths under the writer that recorded them.
    pub fn reserve_copies(&self, paths: Vec<String>) -> CopyNames {
        CopyNames::new(self.reserved.clone(), paths)
    }

    /// Release the reservations a device-only switch brought into its write.
    pub fn release_copies(&self, reservations: &[CopyPaths]) {
        crate::files::folder_copies::release_reservations(&self.reserved, reservations);
    }

    /// The reserved copy paths as they stand now, for a caller under the writer.
    pub fn with_reserved_copies<R>(
        &self,
        read: impl FnOnce(&BTreeMap<String, ReservedCopy>) -> R,
    ) -> R {
        self.reserved.with(read)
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
