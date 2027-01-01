//! Application file calls delegate to the composed sync file owner.
use crate::*;

impl CovenHandle {
    /// The file's status as its record now stands (§17.6): one this device
    /// uploads from local facts, one only on another device from its record,
    /// and a stored one by a single-object status call. Network failures and
    /// denied access are errors, not Missing.
    pub async fn file_status(&self, file: &FileRef) -> Result<FileStatus, FileReadError> {
        self.files.file_status(file).await
    }
    /// The person's originals that this computer, which keeps the store, can't
    /// serve, by path (§20.3): what opening, requests and reads found since
    /// the store opened. Empty on another device. Checks nothing now.
    pub async fn original_problems(&self) -> Result<Vec<UnavailableOriginal>, DbError> {
        self.files.original_problems().await
    }
    /// Checks each original on that list again, its size and modification time
    /// and the chunks that failed, and returns the list as it then stands.
    /// Takes places of the app's `FileBudget` (E1), one at a time.
    pub async fn check_originals(&self) -> Result<Vec<UnavailableOriginal>, DbError> {
        self.files.check_originals().await
    }
    /// A watch on that list: `changed` returns once the list differs from when
    /// the watch was made or last returned, and `false` once the store closes.
    pub fn watch_original_problems(&self) -> OriginalProblemWatch {
        self.files.watch_original_problems()
    }
    /// Prepares keeping stored files whole on this device regardless of the
    /// cache budget, which pinned bytes don't count toward (§17.8): downloads what each lacks into a whole copy,
    /// checked against its content hash, and pins nothing; a write commits
    /// the result with `CovenWrite::pin`. A file only on one device, this
    /// one included while it uploads, is refused with
    /// `FileReadError::DeviceOnly`, and one whose record goes, or leaves its
    /// stored bytes, while they download keeps nothing and fails with
    /// `DbError::NoLongerStored`. A prepare that stops, dropped or ended by
    /// a crash, keeps the bytes it downloaded of each file, apart from the
    /// cache, and the next prepare of the file continues from them; the
    /// app's unpin of the file ends them, and a prepare it ends fails with
    /// `DbError::PinChanged`. While a storage connection is coming, the call
    /// waits for it before it asks storage for bytes, and fails with
    /// `FileReadError::NoStorage` when the attempt ends without one; dropping
    /// the call cancels it. Which files are downloading is in
    /// `coven_downloading`, how far each has got on the download watch.
    pub async fn prepare_pin(&self, files: &[FileRef]) -> Result<PreparedPin, FileReadError> {
        self.files.prepare_pin(files).await
    }
    /// Prepares a pin and commits it in a write of its own.
    pub async fn pin(&self, files: &[FileRef]) -> Result<(), FileReadError> {
        let prepared = self.prepare_pin(files).await?;
        self.write(move |write| write.pin(prepared)).await.map_err(FileReadError::from)
    }
    /// Verified cache coverage for these fixed references, in one snapshot.
    pub async fn pin_progress(&self, files: Vec<FileRef>) -> CovenResult<PinProgress> {
        self.database.pin_progress(files).await.map_err(CovenError::from)
    }
    /// The same pre-built cache query with the same fixed references.
    pub fn subscribe_pin_progress(
        &self,
        files: Vec<FileRef>,
    ) -> LiveQuery<PinProgress, CovenError> {
        self.database.subscribe_pin_progress(files)
    }
    /// Remove the files' copies from this device, in a write of its own
    /// (`CovenWrite::unpin`).
    pub async fn unpin(&self, files: &[FileId]) -> CovenResult<()> {
        let files = files.to_vec();
        self.write(move |write| Ok(write.unpin(&files)?)).await
    }
    /// Whether each file is pinned, one answer per file in order, or `None`
    /// for a file this device has no record of. The answer is whether
    /// `coven_pins` lists it.
    pub async fn files_pinned(&self, files: &[FileId]) -> CovenResult<Vec<Option<bool>>> {
        self.database.files_pinned(files.to_vec()).await.map_err(CovenError::from)
    }
    /// The same internal query, live. To watch different files, drop this
    /// query and subscribe with the new files.
    pub fn subscribe_files_pinned(
        &self,
        files: &[FileId],
    ) -> LiveQuery<Vec<Option<bool>>, CovenError> {
        self.database.subscribe_files_pinned(files.to_vec())
    }
    /// Remove cache copies only, in a write of its own
    /// (`CovenWrite::evict_file`).
    pub async fn evict_file(&self, file: FileId) -> CovenResult<()> {
        self.write(move |write| Ok(write.evict_file(file)?)).await
    }
    /// Clear a namespace's cache, in a write of its own
    /// (`CovenWrite::clear_cache`).
    pub async fn clear_cache(&self, namespace: &str) -> CovenResult<()> {
        let namespace = namespace.to_owned();
        self.write(move |write| Ok(write.clear_cache(&namespace)?)).await
    }
    /// Set and enforce a namespace's independent byte budget, in a write of
    /// its own (`CovenWrite::set_cache_budget`).
    pub async fn set_cache_budget(&self, namespace: &str, max_bytes: u64) -> CovenResult<()> {
        let namespace = namespace.to_owned();
        self.write(move |write| Ok(write.set_cache_budget(&namespace, max_bytes)?)).await
    }
    /// The namespace's budget, declared or since set.
    pub async fn get_cache_budget(&self, namespace: &str) -> Result<u64, DbError> {
        self.files.get_cache_budget(namespace).await
    }
}
