//! Transaction-scoped app SQL. The connection remains inside its owner.

use coven_database_domains::SqlRead;
use sqlive::rusqlite::{Params, Row};
use sqlive::CompiledStatement;

/// App SQL inside one local write, and coven's steps beside it (§4).
/// Returning an error rolls back every statement and step. This borrowed
/// context cannot change the transaction or access coven's tables.
pub struct SqlContext<'connection, 'write> {
    files: &'write coven_database_transactions::local::file_write::FileWrite<'connection>,
}

impl<'connection, 'write> SqlContext<'connection, 'write> {
    pub(crate) fn new(
        files: &'write coven_database_transactions::local::file_write::FileWrite<'connection>,
    ) -> Self {
        Self { files }
    }

    /// Record a move of these files of this device, on it only, to the
    /// cloud (§17.3). It survives restarts; once every file is stored, one
    /// write switches them all to the cloud, changing no app row.
    pub fn move_to_cloud(
        &self,
        files: Vec<coven_database_transactions::MoveFile>,
    ) -> Result<coven_database_base::MoveId, coven_database_base::DbError> {
        self.files.step(|| self.files.move_to_cloud(files))
    }

    /// Cancel a recorded move: every file stays on this device only, and
    /// the move's record ends (§17.3).
    pub fn cancel_move(
        &self,
        id: coven_database_base::MoveId,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.cancel_move(id))
    }

    /// Remove these files' copies from this device in this write: every
    /// cache entry of their stored bytes, pinned or not, the partial
    /// download a pin left, and the pin requests coven keeps for them
    /// (§17.8). Nothing else is evicted. A file this device has no record
    /// of, or one on one device only, has nothing to remove. The bytes go
    /// once the write has committed.
    pub fn unpin(
        &self,
        files: &[coven_foundation::id_source::FileId],
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.unpin(files))
    }

    /// Remove a stored file's cached copies, pinned or not, in this write,
    /// with no storage operation (§17.8). A file this device has no record
    /// of, or one on one device only, has none. The bytes go once the write
    /// has committed.
    pub fn evict_file(
        &self,
        file: coven_foundation::id_source::FileId,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.evict(file))
    }

    /// Clear a declared namespace's cache in this write (§17.8): every
    /// unpinned file and chunk goes. Pinned copies, the partial downloads
    /// pins left and other namespaces stay. An undeclared namespace fails
    /// with `UndeclaredNamespace`. The bytes go once the write has
    /// committed.
    pub fn clear_cache(&self, namespace: &str) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.clear_cache(namespace))
    }

    /// Set a declared namespace's cache budget and evict its unpinned
    /// entries until they are within it, in this write (§17.8). Pinned
    /// bytes don't count toward the budget. An undeclared namespace
    /// fails with `UndeclaredNamespace`. The evicted bytes go once the write
    /// has committed.
    pub fn set_cache_budget(
        &self,
        namespace: &str,
        bytes: u64,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.set_cache_budget(namespace, bytes))
    }

    /// Dismiss lost values the app has dealt with, in this write (§8.4): its
    /// record carries the acknowledgements and the removed rows' deletes,
    /// with their cascades, after the app's own changes, so every device
    /// drops them. A removed row is deleted for good. A value no longer lost
    /// as it was, such as a row restored since, is left alone. The write
    /// fails with `DismissedRowChanged` if it also changes a row its
    /// dismissals delete.
    pub fn dismiss_lost_values(
        &self,
        values: &[coven_database_base::LostValue],
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| {
            self.files.dismiss(values);
            Ok(())
        })
    }

    /// Pause trailing uploads, or resume them, in this write (§17.9). A
    /// paused upload keeps its place and its provider session.
    pub fn set_uploads_paused(&self, paused: bool) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.set_uploads_paused(paused))
    }

    /// Move files only on unmetered networks, or on any, in this write
    /// (§17.9).
    pub fn set_unmetered_only(
        &self,
        unmetered_only: bool,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.set_unmetered_only(unmetered_only))
    }

    /// Run `effect` once this write has committed, as the in-memory side of
    /// one of coven's steps: nothing runs for a write that rolls back. The
    /// write returns only once every effect has run.
    pub fn after_commit(&self, effect: impl FnOnce() + 'static) {
        self.files.after_commit(Box::new(effect));
    }

    /// Put files `stage_files` staged into this write, and return what its
    /// batch returned, such as their ids, for this write's rows to name
    /// (§17.2). Files staged by another open store, or by this one before it
    /// closed, fail with `PreparedElsewhere`. A file no row names fails the
    /// write with `FileUnreferenced`. Files staged before this computer came
    /// to keep the store fail with `StagedBeforeSetup` (§20.3).
    pub fn put_staged<T>(
        &self,
        staged: coven_database_transactions::StagedFiles<T>,
    ) -> Result<T, coven_database_base::DbError> {
        self.files.step(|| self.files.put_staged(staged))
    }

    /// Stage a new file over an existing file's bytes, for a row in any
    /// audience, and return its id (§17.2). The write fails with
    /// `FileAbsent` if this device has no record of `from`, with
    /// `NotThisDevice` if `from` is on another device only. A stored `from`
    /// of a circle this member left fails it with `NotInCircle`, and one of
    /// an audience being reloaded with `AudienceReloading`.
    pub fn existing_file(
        &self,
        from: coven_foundation::id_source::FileId,
    ) -> coven_foundation::id_source::FileId {
        self.files.existing_file(from)
    }

    /// Ask in this write for the download `name`, which pins files or brings
    /// them back to this device (§17.3, §17.8). The app names it, and one
    /// name has one download: asking again changes that one at its place. A
    /// queued download asked to do what it does already, or a queued move
    /// asked to pin, stays as it is.
    pub fn ask_download(
        &self,
        name: &str,
        work: &coven_database_domains::DownloadWork,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.ask_download(name, work))
    }

    /// Cancel the download `name` in this write, and return whether there was
    /// one. The bytes it downloaded go once the write has committed.
    pub fn cancel_download(&self, name: &str) -> Result<bool, coven_database_base::DbError> {
        self.files.step(|| self.files.cancel_download(name))
    }

    /// Try the download `name` again in this write, now and not when its
    /// wait ends, and return its id when it waited or had failed.
    pub fn retry_download(
        &self,
        name: &str,
    ) -> Result<Option<coven_database_base::DownloadId>, coven_database_base::DbError> {
        self.files.step(|| self.files.retry_download(name))
    }

    /// Try every download that failed again in this write, and return their
    /// ids.
    pub fn retry_failed_downloads(
        &self,
    ) -> Result<Vec<coven_database_base::DownloadId>, coven_database_base::DbError> {
        self.files.step(|| self.files.retry_failed_downloads())
    }

    /// Pause downloads, or resume them, in this write (§17.8). A paused
    /// download keeps its place and its bytes.
    pub fn set_downloads_paused(&self, paused: bool) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.set_downloads_paused(paused))
    }

    /// Finish `download` in this write (`FileWrite::finish_download`).
    pub(crate) fn finish_download(
        &self,
        download: &coven_database_domains::Download,
        prepared: Option<coven_database_domains::PreparedPin>,
    ) -> Result<bool, coven_database_base::DbError> {
        self.files.step(|| self.files.finish_download(download, prepared))
    }

    /// Pin the files coven keeps itself from `prepared` in this write
    /// (§17.8): each whole copy becomes the file's pinned cache entry, and
    /// each copy already kept stays.
    pub(crate) fn pin(
        &self,
        prepared: coven_database_domains::PreparedPin,
    ) -> Result<(), coven_database_base::DbError> {
        self.files.step(|| self.files.pin(prepared))
    }

    /// End the pin request `id`, in this write, returning whether it still
    /// waited (§17.8).
    pub(crate) fn end_pin_request(&self, id: i64) -> Result<bool, coven_database_base::DbError> {
        self.files.step(|| self.files.end_pin_request(id))
    }

    /// Acknowledge a finished operation the app's writes journaled, in this
    /// write: it leaves `coven_operations` (§11.4). One still running fails
    /// with `OperationRunning`; one not listed there with
    /// `OperationUnknown`.
    pub fn acknowledge_operation(
        &self,
        operation: coven_database_base::OperationId,
    ) -> Result<(), coven_database_base::DbError> {
        self.journal_step(|journal| journal.acknowledge(operation))
    }

    /// Run one of sync's steps on the journal in this write (§4, §11). A
    /// failed step fails the write, even if the closure goes on and returns
    /// success, since it may have made only part of its change.
    pub fn journal_step<T, E>(
        &self,
        step: impl FnOnce(&coven_database_transactions::Journal<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.files.step(|| step(&coven_database_transactions::Journal::new(self.files)))
    }

    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> sqlive::rusqlite::Result<usize> {
        self.files.execute(sql, params)
    }

    /// Execute app statements within this write's transaction.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.files.execute_batch(sql)
    }

    /// Map one app row, including changes already made by this write.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query_row(sql, params, map)
    }

    /// Map all app rows produced by a query within this write.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query(sql, params, map)
    }

    /// Map all rows of a compiled read within this write
    /// (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.files.query_compiled(statement, params, map)
    }
}

/// App SQL inside one bulk write (§4): it changes device-local tables
/// alone, and may read any table app SQL reads. Returning an error rolls back
/// every statement. This borrowed context cannot change the transaction,
/// access coven's tables or write a synced one.
pub struct BulkSqlContext<'connection> {
    database: &'connection coven_database_base::sqlite::StoreSql,
}

impl<'connection> BulkSqlContext<'connection> {
    pub(crate) fn new(database: &'connection coven_database_base::sqlite::StoreSql) -> Self {
        Self { database }
    }

    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> sqlive::rusqlite::Result<usize> {
        self.database.app_execute(sql, params)
    }

    /// Execute app statements within this write's transaction.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.database.app_batch(sql)
    }

    /// Map one app row, including changes already made by this write.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.database.app_query_row(sqlive::Recorded::No, sql, params, map)
    }

    /// Map all app rows produced by a query within this write.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.database.app_query(sqlive::Recorded::No, sql, params, map)
    }

    /// Map all rows of a compiled read within this write
    /// (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        self.database.app_query_compiled(sqlive::Recorded::No, statement, params, map)
    }
}

impl SqlRead for SqlContext<'_, '_> {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        SqlContext::query_row(self, sql, params, map)
    }

    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        SqlContext::query(self, sql, params, map)
    }

    fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        SqlContext::query_compiled(self, statement, params, map)
    }
}

impl SqlRead for BulkSqlContext<'_> {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        BulkSqlContext::query_row(self, sql, params, map)
    }

    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        BulkSqlContext::query(self, sql, params, map)
    }

    fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> sqlive::rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> sqlive::rusqlite::Result<T>,
    {
        BulkSqlContext::query_compiled(self, statement, params, map)
    }
}

#[cfg(test)]
#[path = "write_tests.rs"]
pub(crate) mod tests;
