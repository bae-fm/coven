//! The file that each load of an empty library stages its snapshots in
//! (§16.2): a database of its own in the store's directory, which staging
//! writes on one connection, the load attaches to the writer, and this module
//! deletes once.

use coven_database_base::app_host_tables::AppHostTables;
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{AutoVacuum, CacheSpill, DbError, SqliteSettings, SyncedTable};
use coven_database_transactions::snapshots::snapshot_install::library_is_empty;
use coven_database_transactions::snapshots::snapshot_preparation::StagedIn;
use coven_foundation::files::{StoreDir, StoreDirAccess};
use coven_foundation::locks::lock_unpoisoned;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The loads that stage in a file, for as long as the store is open. It makes
/// a load's file at its first staging and deletes it once: when the last of its
/// stagings ended and no load took them, or when the load that took them
/// returned, or when the store closes.
pub(crate) struct StagingFiles {
    directory: StoreDir,
    /// What each file's connection opens with: what the writer's does, since it
    /// runs the app's defaults, CHECKs and generated columns.
    tables: Vec<SyncedTable>,
    host_tables: AppHostTables,
    functions: coven_database_domains::SqlFunctions,
    settings: SqliteSettings,
    /// The number of the next load, and of the next file. Each file has a new
    /// name, so one that could not be deleted stops no other load.
    next: AtomicU64,
    loads: Mutex<BTreeMap<u64, FiledLoad>>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) faults: Arc<StagingFaults>,
}

/// One load that stages in a file.
struct FiledLoad {
    /// How many of its stagings haven't ended.
    stagings: usize,
    file: Arc<StagingFile>,
}

/// A load's staging file, with the one connection that writes it. Its class is
/// the one of the store's directory, as the library's is.
pub(crate) struct StagingFile {
    number: u64,
    directory: StoreDir,
    /// None once the file's removal took it to close.
    connection: Mutex<Option<StoreSql>>,
    #[cfg(any(test, feature = "test-utils"))]
    faults: Arc<StagingFaults>,
}

/// What a test asked to fail.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub(super) struct StagingFaults {
    /// Have the next attach refused.
    pub(super) attach: Mutex<Option<AttachRefusal>>,
    /// Fail the next removal of the stagings that a load ends, as a disk error
    /// would: a staging file stays.
    pub(super) removal: std::sync::atomic::AtomicBool,
}

/// How a test has the attach of a staging file refused.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachRefusal {
    /// As a locked device refuses to open a closed file.
    DeviceLocked,
    /// As a process with no descriptor left is refused one.
    Other,
}

impl StagingFiles {
    /// The staging files of the store at `directory`, whose connections open
    /// with the app's `tables`, `host_tables`, `functions` and `settings`.
    pub(crate) fn new(
        directory: StoreDir,
        tables: Vec<SyncedTable>,
        host_tables: AppHostTables,
        functions: coven_database_domains::SqlFunctions,
        settings: SqliteSettings,
    ) -> Self {
        Self {
            directory,
            tables,
            host_tables,
            functions,
            // A batch's pages stay in memory until it commits, so staging reads
            // back what it computed without the disk. Pages of a file that is
            // deleted whole are never given back.
            settings: SqliteSettings {
                cache_spill: Some(CacheSpill::Off),
                auto_vacuum: Some(AutoVacuum::Off),
                ..settings
            },
            next: AtomicU64::new(1),
            loads: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, feature = "test-utils"))]
            faults: Arc::default(),
        }
    }

    /// The number of a load that will stage in a file, which its first staging
    /// makes.
    pub(super) fn next_load(&self) -> u64 {
        self.next.fetch_add(1, Ordering::SeqCst)
    }

    /// Begin a staging of the load `load`, which [`Self::end_staging`] or
    /// [`Self::end_load`] ends.
    pub(super) fn begin_staging(&self, load: u64, schema: &WriteSchema) -> Result<(), DbError> {
        let mut loads = lock_unpoisoned(&self.loads);
        if let Some(load) = loads.get_mut(&load) {
            load.stagings += 1;
            return Ok(());
        }
        let file = Arc::new(StagingFile::create(self, schema)?);
        loads.insert(load, FiledLoad { stagings: 1, file });
        Ok(())
    }

    /// Run `run` on the file of the load `load`, which has a staging that hasn't
    /// ended.
    pub(super) fn with<R>(
        &self,
        load: u64,
        run: impl FnOnce(&StagingFile) -> Result<R, DbError>,
    ) -> Result<R, DbError> {
        let file = lock_unpoisoned(&self.loads).get(&load).map(|load| load.file.clone());
        run(&*file.ok_or(DbError::Invariant {
            what: "a staging's file is there until the staging ends",
        })?)
    }

    /// End a staging of the load `load` that no load took. The last one deletes
    /// the file.
    pub(super) fn end_staging(&self, load: u64) -> Result<(), DbError> {
        // The last one takes the load out under the lock that counts it, so no
        // staging begins in a file that goes.
        let ended = {
            let mut loads = lock_unpoisoned(&self.loads);
            let Some(filed) = loads.get_mut(&load) else { return Ok(()) };
            filed.stagings -= 1;
            if filed.stagings > 0 {
                return Ok(());
            }
            loads.remove(&load)
        };
        ended.map_or(Ok(()), |load| load.file.remove())
    }

    /// End the load `load`, and delete its file.
    pub(super) fn end_load(&self, load: u64) -> Result<(), DbError> {
        let ended = lock_unpoisoned(&self.loads).remove(&load);
        ended.map_or(Ok(()), |load| load.file.remove())
    }

    /// End each load as the store closes, and give what failed.
    pub(crate) fn close(&self) -> Vec<DbError> {
        let loads = std::mem::take(&mut *lock_unpoisoned(&self.loads));
        loads.into_values().filter_map(|load| load.file.remove().err()).collect()
    }

    /// Visit the connection of each file, each under its own lock.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn each_connection(&self, mut visit: impl FnMut(&StoreSql)) {
        let files: Vec<_> =
            lock_unpoisoned(&self.loads).values().map(|load| load.file.clone()).collect();
        for file in files {
            if let Some(connection) = lock_unpoisoned(&file.connection).as_ref() {
                visit(connection);
            }
        }
    }
}

impl StagingFile {
    /// Make a new file with the tables of a staging of `schema`.
    fn create(files: &StagingFiles, schema: &WriteSchema) -> Result<Self, DbError> {
        let directory = files.directory.clone();
        // A file that an earlier open left and this one could not delete keeps
        // its name.
        let number = loop {
            let number = files.next.fetch_add(1, Ordering::SeqCst);
            if !directory.staging_database_taken(number)? {
                break number;
            }
        };
        let open = || {
            let mut db = StoreSql::open(
                &directory.staging_database_path(number),
                false,
                CovenPolicy::new(&files.tables).reading_host_tables(&files.host_tables),
                &files.settings,
                &coven_database_domains::sql::connection_setup::setup(&files.functions, None),
            )?;
            // No open reads the file of an earlier one, so nothing waits for the
            // disk. A batch that fails rolls back, by a journal in memory.
            db.query_row("PRAGMA journal_mode=MEMORY", [], |_| Ok(()))?;
            db.batch("PRAGMA synchronous=OFF")?;
            coven_database_base::write_schema::prepare_evaluators(&db, schema)?;
            db.transaction(|db| {
                coven_database_domains::staging::staged_tables::create_file(db, schema)
            })?;
            Ok::<_, DbError>(db)
        };
        match open() {
            Ok(db) => Ok(Self {
                number,
                directory,
                connection: Mutex::new(Some(db)),
                #[cfg(any(test, feature = "test-utils"))]
                faults: files.faults.clone(),
            }),
            Err(operation) => Err(match directory.remove_staging_database(number) {
                Ok(()) => operation,
                Err(cleanup) => DbError::StagingCleanup {
                    operation: Box::new(operation),
                    cleanup: Box::new(cleanup.into()),
                },
            }),
        }
    }

    /// Run `run` on the connection that staged the records.
    pub(super) fn with<R>(
        &self,
        run: impl FnOnce(&mut StoreSql) -> Result<R, DbError>,
    ) -> Result<R, DbError> {
        let mut connection = lock_unpoisoned(&self.connection);
        run(connection.as_mut().ok_or(DbError::Invariant {
            what: "a staging file's connection is open until its load ends",
        })?)
    }

    /// Close the connection and delete the file. The first failure is the one
    /// reported; the log has the other.
    fn remove(&self) -> Result<(), DbError> {
        let connection = lock_unpoisoned(&self.connection).take();
        let closed = connection.map_or(Ok(()), |connection| Ok(connection.close()?));
        #[cfg(any(test, feature = "test-utils"))]
        if self.faults.removal.swap(false, Ordering::SeqCst) {
            return Err(super::damage::removal_failure());
        }
        let removed = self.directory.remove_staging_database(self.number).map_err(DbError::from);
        match (closed, removed) {
            (Err(closing), Err(error)) => {
                tracing::error!(%error, "deleting a staging file failed");
                Err(closing)
            }
            (closed, removed) => closed.and(removed),
        }
    }

    /// The name that the writer attaches the file under.
    fn name(&self) -> String {
        format!("coven_snapshots_{}", self.number)
    }
}

/// How a load on `writer` reads the records in `file`: the writer has the file
/// attached if the library still has no rows and the device opens the file, and
/// otherwise the load reads them by the connection that staged them. No
/// statement is running there. The writer has no transaction open, and the
/// caller has it until the load ends, so no row arrives in between.
pub(super) fn attach(
    file: &StagingFile,
    writer: &StoreSql,
    schema: &WriteSchema,
) -> Result<Attachment, DbError> {
    if !library_is_empty(writer, schema)? {
        tracing::info!("a row arrived since staging began: the load copies the staged rows");
        return Ok(Attachment { name: None });
    }
    let name = file.name();
    let path = file.directory.staging_database_path(file.number);
    #[cfg(any(test, feature = "test-utils"))]
    let refusal = lock_unpoisoned(&file.faults.attach).take();
    #[cfg(any(test, feature = "test-utils"))]
    let attached = match refusal {
        None => writer.attach(&path, &name).map_err(DbError::from),
        Some(_) => Err(refused_open()),
    };
    #[cfg(not(any(test, feature = "test-utils")))]
    let attached = writer.attach(&path, &name).map_err(DbError::from);
    let Err(error) = attached else {
        return Ok(Attachment { name: Some(name) });
    };
    // No connection has a lock on the file: the one that staged the records is
    // between transactions, and the writer has not opened it.
    let locked = file.directory.staging_database_locked(file.number);
    #[cfg(any(test, feature = "test-utils"))]
    let locked = locked || refusal == Some(AttachRefusal::DeviceLocked);
    if !locked {
        return Err(error);
    }
    tracing::info!(%error, "the locked device opens no staging file: the load copies the staged rows");
    Ok(Attachment { name: None })
}

/// Whether the writer has a load's staging file attached, which
/// [`Self::detach`] ends.
pub(super) struct Attachment {
    /// The name that the writer has the file under.
    name: Option<String>,
}

impl Attachment {
    pub(super) fn staged(&self) -> StagedIn<'_> {
        self.name.as_deref().map_or(StagedIn::File, StagedIn::Attached)
    }
}

/// Detach what `attachment` attached to `writer`, whose transaction has ended.
pub(super) fn detach(writer: &StoreSql, attachment: Attachment) -> Result<(), DbError> {
    attachment.name.map_or(Ok(()), |name| Ok(writer.detach(&name)?))
}

/// What SQLite gives when the system refuses to open a file.
#[cfg(any(test, feature = "test-utils"))]
fn refused_open() -> DbError {
    DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(
        sqlive::rusqlite::ffi::Error::new(sqlive::rusqlite::ffi::SQLITE_CANTOPEN),
        Some("injected refusal to attach a staging file".into()),
    ))
}

#[cfg(test)]
#[path = "staging_file_tests.rs"]
mod tests;
