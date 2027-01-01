//! Authenticated, bounded ranged reads with cached ciphertext and read-ahead.

use super::{FilesMode, StorageState};
use crate::{
    files::file_failure::stored,
    files::file_status::Uploading,
    files::{Files, FilesInner},
    FileReadError,
};
use coven_crypto::{ContentHash, ContentHasher, FileKey};
use coven_database::{
    CacheReservation, DbError, FileLocation, FilePlace, FileRef, LocalFileStream, Located,
    TransferEnd, TransferMeter,
};
use coven_database::{FileLocationKey, Writer};
use coven_format::{
    chunks::CHUNK_SIZE,
    file::{FileHeader, FILE_HEADER_LEN},
};
use coven_foundation::files::StoreDirAccess;
use coven_foundation::files::{FileLease, FileName, LeasePlace, StoreReadLock};
use coven_storage::{ByteProgress, ByteRange, ObjectPath};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::file_error::TransferError;

#[path = "file_read_kept.rs"]
mod kept;
#[path = "file_read_partial.rs"]
mod partial;
#[path = "file_read_parts.rs"]
mod parts;
#[path = "file_read_range.rs"]
mod range;
#[path = "file_read_whole.rs"]
mod whole;
pub use range::FileRangeStream;
use range::{check_range, range_length};

const REQUEST_BYTES: u64 = 1024 * 1024;
/// An open file. A file never changes its bytes, so nothing later changes
/// what it reads. Its shared store lock prevents deletion until the stream
/// and its I/O finish, including reads still running after the store closes
/// or the caller cancels.
pub struct FileStream<M: FilesMode = Writer> {
    id: String,
    source: OpenFile<M>,
    state: tokio::sync::Mutex<FileStreamState>,
}
enum OpenFile<M: FilesMode> {
    Local {
        stream: LocalFileStream,
        owner: Arc<FilesInner<M>>,
        file: FileRef,
        /// Its upload, while one is queued: reads settle or record its
        /// source's failure there, or on its move. A file with no upload
        /// records nothing; its reads' errors go to the caller.
        uploading: Option<Arc<Uploading>>,
    },
    Uploaded(Arc<UploadedFile<M>>),
    /// A stored file on the computer that keeps the store (§20.3).
    Kept(kept::KeptStream<M>),
}
struct FileStreamState {
    end: Option<u64>,
    hash: Option<ContentHasher>,
    ahead: Option<coven_foundation::task::OwnedTask>,
}
impl FileStreamState {
    /// `bytes` were read from `offset`: a read from the file's start begins its
    /// content hash, and one that follows on from the last goes on with it.
    fn passed(&mut self, offset: u64, bytes: &[u8]) {
        if offset == 0 {
            self.hash = Some(ContentHasher::new());
        } else if self.end != Some(offset) {
            self.hash = None;
        }
        if let Some(hash) = &mut self.hash {
            hash.update(bytes);
        }
        self.end = Some(offset + bytes.len() as u64);
    }

    /// The content hash, once reads in order from the start reached `size`, the
    /// file's end.
    fn read_whole(&mut self, size: u64) -> Option<ContentHash> {
        (self.end == Some(size)).then(|| self.hash.take())?.map(ContentHasher::finish)
    }
}
impl Drop for FileStreamState {
    fn drop(&mut self) {
        if let Some(task) = &self.ahead {
            task.abort();
        }
    }
}
pub(crate) struct UploadedFile<M: FilesMode = Writer> {
    owner: Arc<FilesInner<M>>,
    file: FileRef,
    /// Where its bytes are stored.
    location: FileLocation,
    /// The SHA-256 of its bytes, which a whole read checks.
    hash: ContentHash,
    /// The layout the file's size fixes; the stored header must equal it
    /// before any of its chunks is trusted.
    header: FileHeader,
    /// Whether this open has checked the stored header, from the cache or
    /// from storage. Set under the file's fetch lock.
    header_checked: std::sync::atomic::AtomicBool,
    key: FileKey,
    path: ObjectPath,
    /// The parts of its object it holds, on a provider whose ranged read
    /// moves whole parts; `None` on one whose range moves only its bytes.
    /// Settled at its first fetch, from the provider's part size (§17.7).
    parts: std::sync::OnceLock<Option<parts::HeldParts>>,
    /// The stream's place of the app's budget, which a pin's download
    /// (coven's own work on its cache) holds none of. It goes back after the
    /// stream's reads end.
    _place: Option<LeasePlace>,
    _lock: StoreReadLock,
}
/// Where a read that fetches from storage tells how much of its range is
/// here: the count of the range's bytes in hand, cached or received, each
/// time it grows while the read fetches. A read this device serves alone,
/// from its own copy or the cache, tells it nothing (§17.7).
#[derive(Clone)]
pub struct ReadProgress {
    report: Arc<dyn Fn(u64) + Send + Sync>,
}
impl std::fmt::Debug for ReadProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadProgress").finish_non_exhaustive()
    }
}
impl ReadProgress {
    /// Tell `report` each new count of the range's bytes in hand.
    pub fn new(report: impl Fn(u64) + Send + Sync + 'static) -> Self {
        Self { report: Arc::new(report) }
    }
    fn tell(&self, here: u64) {
        (self.report)(here);
    }
}
/// A read's range and how much of it the steps before this one put in hand,
/// for the fetch that follows to count on from.
struct RangeHere<'a> {
    progress: &'a ReadProgress,
    offset: u64,
    len: u64,
    here: u64,
}
enum ChunkDestination<'a> {
    /// The cache, for a read; `None` for one whose progress nothing shows.
    Cache(Option<RangeHere<'a>>),
    /// A pin's whole file, whose download `progress` hears as its bytes
    /// arrive; `fetched` counts the bytes this step's range received.
    WholeFile { progress: &'a Arc<whole::WholeProgress>, fetched: &'a Arc<AtomicU64> },
}
impl<M: FilesMode> Files<M> {
    /// Open the file as its record now stands: its bytes here while it is on
    /// this device only, uploading or not, or else its cached or stored
    /// bytes, which the computer that keeps the store reads in its own folder
    /// or from the person's original, with no connection (§20.3). A file only on another device can't be read here (§17.7), and
    /// only such a file fails with `DeviceOnly`: a file that leaves this
    /// device only as it opens goes on as the record the open found says,
    /// which never keeps it here. The stream holds one place of `lease`
    /// until it drops.
    pub async fn open_file_stream(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<FileStream<M>, FileReadError> {
        self.inner.check_open()?;
        let mut file = self.inner.current(file).await?;
        if let FilePlace::DeviceOnly { .. } = file.place() {
            let uploading = self.inner.local(&file).await?.map(Arc::new);
            let local = self
                .inner
                .database
                .open_local(&file, lease.place().await)
                .await
                .map_err(FileReadError::from);
            match local {
                Ok(Located::Here(stream)) => {
                    return Ok(FileStream::new(
                        &file,
                        OpenFile::Local {
                            stream,
                            owner: self.inner.clone(),
                            file: file.clone(),
                            uploading,
                        },
                    ))
                }
                // Its upload completed meanwhile, even as it opened, and its
                // bytes are stored; or its record says another device has
                // it.
                Ok(Located::Elsewhere(record)) => file = record,
                Ok(Located::Gone) => return Err(DbError::FileAbsent { file: file.id() }.into()),
                Err(error) => {
                    return match &uploading {
                        Some(uploading) => {
                            self.inner.complete_local_read(file.id(), uploading, Err(error)).await
                        }
                        None => Err(error),
                    }
                }
            }
        }
        if let FilePlace::DeviceOnly { device } = file.place() {
            return Err(FileReadError::DeviceOnly { file: file.id(), device });
        }
        if self.inner.database.keeps_store().await? {
            let opened =
                kept::KeptStream::open(self.inner.clone(), &file, lease.place().await).await?;
            return Ok(FileStream::new(&file, OpenFile::Kept(opened)));
        }
        let place = Some(lease.place().await);
        let opened = match UploadedFile::open(self.inner.clone(), file.clone(), true, place).await {
            Ok(opened) => opened,
            Err(error) => return self.inner.complete_read(&file, Err(error.into()), false).await,
        };
        Ok(FileStream::new(&file, OpenFile::Uploaded(Arc::new(opened))))
    }
    /// Read the whole file, in one place of `lease`. A stored file is checked
    /// against its content hash; a file this device uploads reads as it is on
    /// disk (§17.7).
    pub async fn read_file(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<Vec<u8>, FileReadError> {
        self.open_file_stream(file, lease).await?.read_at(0, file.size()).await
    }
}
impl<M: FilesMode> FileStream<M> {
    fn new(file: &FileRef, source: OpenFile<M>) -> Self {
        Self {
            id: file.id().to_string(),
            source,
            state: tokio::sync::Mutex::new(FileStreamState {
                end: Some(0),
                hash: Some(ContentHasher::new()),
                ahead: None,
            }),
        }
    }

    /// Complete plaintext size.
    pub fn plaintext_size(&self) -> u64 {
        match &self.source {
            OpenFile::Local { stream, .. } => stream.plaintext_size(),
            OpenFile::Uploaded(file) => file.header.size(),
            OpenFile::Kept(file) => file.plaintext_size(),
        }
    }
    /// Read exactly the requested range. Network requests cover only missing
    /// chunks, batching adjacent chunks within 1 MiB. Use `read_range` to keep
    /// returned plaintext bounded independently of the requested range length.
    pub async fn read_at(&self, offset: u64, len: u64) -> Result<Vec<u8>, FileReadError> {
        self.read(offset, len, None).await
    }
    /// [`Self::read_at`], telling `progress` how many of the range's bytes are
    /// here each time that grows while the read fetches from storage. A read
    /// served from this device's copy or the cache tells it nothing.
    pub async fn read_at_reporting(
        &self,
        offset: u64,
        len: u64,
        progress: &ReadProgress,
    ) -> Result<Vec<u8>, FileReadError> {
        self.read(offset, len, Some(progress)).await
    }
    async fn read(
        &self,
        offset: u64,
        len: u64,
        progress: Option<&ReadProgress>,
    ) -> Result<Vec<u8>, FileReadError> {
        match &self.source {
            OpenFile::Local { stream, owner, file, uploading } => {
                let read = stream.read_at(offset, len).await.map_err(FileReadError::from);
                match uploading {
                    Some(uploading) => owner.complete_local_read(file.id(), uploading, read).await,
                    None => read,
                }
            }
            OpenFile::Kept(file) => {
                let mut state = self.state.lock().await;
                let bytes = file.read_at(offset, len).await?;
                state.passed(offset, &bytes);
                if state.read_whole(file.plaintext_size()).is_some_and(|hash| hash != file.hash()) {
                    return Err(file.integrity());
                }
                Ok(bytes)
            }
            OpenFile::Uploaded(file) => {
                check_range(&file.file, offset, len)?;
                let mut state = self.state.lock().await;
                let sequential = state.end == Some(offset);
                if !sequential {
                    if let Some(task) = state.ahead.take() {
                        task.abort();
                    }
                }
                let read = file.range(offset, len, progress).await;
                let bytes = match read {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return file.owner.complete_read(&file.file, Err(error.into()), false).await
                    }
                };
                state.passed(offset, &bytes);
                let whole = state.read_whole(file.header.size());
                if whole.is_some_and(|hash| hash != file.hash) {
                    let refused = TransferError::Refused(coven_sync_base::Refusal::ContentHash);
                    return file.owner.complete_read(&file.file, Err(refused), false).await;
                }
                if sequential && offset > 0 && offset + len < file.header.size() {
                    if let Some(task) = state.ahead.take() {
                        task.abort();
                    }
                    let ahead = file.clone();
                    let start = offset + len;
                    // Nobody waits for it: a panic in it goes to the store's
                    // bug sink, and the next read fetches what it would have.
                    state.ahead = Some(coven_foundation::task::spawn_owned(
                        "a read-ahead",
                        file.owner.database.bugs().clone(),
                        async move {
                            let length = (ahead.header.size() - start).min(REQUEST_BYTES);
                            let result =
                                ahead.range(start, length, None).await.map_err(TransferError::from);
                            ahead.owner.finish_read_ahead(&ahead.file, result).await;
                        },
                        |_| async {},
                    ));
                }
                file.owner.complete_read(&file.file, Ok(bytes), whole.is_some()).await
            }
        }
    }
    /// Stream a byte range in bounded plaintext buffers, authenticating each
    /// fetched chunk before yielding its bytes. For a stored file, the final
    /// buffer checks the whole-file hash when reading sequentially from zero
    /// through the end.
    pub fn read_range(
        &self,
        offset: u64,
        len: u64,
    ) -> Result<FileRangeStream<'_, M>, FileReadError> {
        if offset.checked_add(len).is_none_or(|end| end > self.plaintext_size()) {
            return Err(FileReadError::RangeOutOfBounds {
                id: self.id.clone(),
                offset,
                end: offset.saturating_add(len),
                size: self.plaintext_size(),
            });
        }
        Ok(FileRangeStream::new(self, offset, len))
    }
}
impl FilesInner {
    /// A pin's whole copy of the stored file, downloaded as `keep_whole`
    /// assembles it (§17.8), or `None` when a metered network the app keeps
    /// files off stopped it before a request to storage: nothing failed.
    pub(crate) async fn download_whole(
        self: &Arc<Self>,
        file: FileRef,
    ) -> Result<Option<CacheReservation>, TransferError> {
        // An empty file's header is its whole object, which opening reads.
        if file.size() == 0 && self.downloads_held() {
            return Ok(None);
        }
        UploadedFile::open(self.clone(), file, false, None).await?.keep_whole().await
    }
}
impl<M: FilesMode> FilesInner<M> {
    /// The lock an open file holds, which keeps the store from being deleted.
    async fn lock_store(&self) -> Result<StoreReadLock, FileReadError> {
        let directory = self.directory.clone();
        Ok(coven_foundation::task::blocking_completing(
            "lock the store for reading",
            self.database.bugs().clone(),
            move || directory.lock_read_only(),
        )
        .await
        .map_err(coven_foundation::files::FileError::from)??)
    }
}
/// Bytes that are not `file`'s.
fn integrity(file: &FileRef) -> FileReadError {
    FileReadError::Integrity { id: file.id().to_string(), cause: None }
}
/// The header stored for `file` doesn't decode: a newer format needs an update,
/// and anything else is damage.
fn header_refused(file: &FileRef, error: coven_format::Error) -> FileReadError {
    match error {
        coven_format::Error::UnsupportedVersion(version)
            if version > coven_format::FORMAT_VERSION =>
        {
            FileReadError::UpdateRequired(coven_sync_base::RequiredUpdate::CovenFormat { version })
        }
        _ => integrity(file),
    }
}
impl<M: FilesMode> UploadedFile<M> {
    /// Open an uploaded file without a request when its header is cached.
    /// Otherwise the first fetch checks the header: one starting at chunk
    /// zero carries it in the same request, and any other first fetch reads
    /// it alone (§17.7). An empty file's header is the whole object, so it
    /// is checked here, waiting for a connection that is coming when
    /// `wait_for_connection`, which a pin's download, holding the pins' lock,
    /// leaves off. The open file holds `place` until it drops.
    pub(crate) async fn open(
        owner: Arc<FilesInner<M>>,
        file: FileRef,
        wait_for_connection: bool,
        place: Option<LeasePlace>,
    ) -> Result<Self, FileReadError> {
        let (location, hash) = stored(&file)?;
        let location = location.clone();
        let lock = owner.lock_store().await?;
        let coven_format::file_reference::FileReference { device, object, key } =
            location.reference()?;
        let path = ObjectPath::file(owner.directory.id(), device, object);
        let opened = Self {
            header: FileHeader::new(file.size()),
            header_checked: std::sync::atomic::AtomicBool::new(false),
            owner,
            file,
            location,
            hash,
            key,
            path,
            parts: std::sync::OnceLock::new(),
            _place: place,
            _lock: lock,
        };
        if opened.header.chunk_count() == 0 {
            opened.open_header(wait_for_connection).await?;
        }
        Ok(opened)
    }
    /// Check an empty file's header, fetching it when the cache lacks it. A
    /// fetch while a connection is coming waits for it holding none of the
    /// cache's locks.
    async fn open_header(&self, wait_for_connection: bool) -> Result<(), FileReadError> {
        loop {
            {
                let _file = self.owner.lock_file(&self.file, &self.location).await;
                let _guard = self.owner.cache.read().await;
                let cached = self.cached_header().await?;
                if cached == CachedHeader::Checked {
                    return Ok(());
                }
                if !(wait_for_connection
                    && matches!(self.owner.storage_state(), StorageState::Connecting))
                {
                    return self.fetch_header(cached).await;
                }
            }
            self.owner.settled().await?;
        }
    }
    /// Check the header cached for this file, if one is.
    async fn cached_header(&self) -> Result<CachedHeader, FileReadError> {
        if self.header_checked.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(CachedHeader::Checked);
        }
        let Some(bytes) = self.owner.database.cached(&self.file, -1).await? else {
            return Ok(CachedHeader::Missing);
        };
        // The cache keeps only a header that checked, so one that fails now
        // changed on this device.
        Ok(match self.accept_header(&bytes) {
            Ok(()) => CachedHeader::Checked,
            Err(_) => CachedHeader::Damaged,
        })
    }
    /// Read the header alone and check it, then cache it, or write it back
    /// over the cached copy that failed its check.
    async fn fetch_header(&self, cached: CachedHeader) -> Result<(), FileReadError> {
        let bytes = self.fetch(0, FILE_HEADER_LEN as u64, &ByteProgress::unread()).await?;
        if let Err(refused) = self.accept_header(&bytes) {
            return Err(self.confirm(0, &bytes, refused).await);
        }
        match cached {
            CachedHeader::Damaged => {
                Ok(self.owner.database.repair_cached(&self.file, -1, bytes).await?)
            }
            CachedHeader::Checked | CachedHeader::Missing => self.publish_header(bytes).await,
        }
    }
    /// A refusal judges the stored file, not one fetch of it, and nothing
    /// checks a fetch's transfer: bytes from `start` that a check refused are
    /// fetched again, and the refusal stands only when the second fetch
    /// returns the same bytes. Different bytes mean a fault on the way
    /// changed a fetch, which fails as a read with `Corrupted` (§19.1).
    async fn confirm(&self, start: u64, first: &[u8], refused: FileReadError) -> FileReadError {
        if !matches!(refused, FileReadError::Integrity { .. }) {
            return refused;
        }
        let end = start + first.len() as u64;
        // The second fetch asks storage, never the parts this open file
        // holds, which would hand back the same bytes (§17.7).
        if let Some(Some(parts)) = self.parts.get() {
            parts.forget(start, end);
        }
        match self.fetch(start, end, &ByteProgress::unread()).await {
            Ok(again) if again == first => refused,
            Ok(_) => coven_storage::StorageFailure::Corrupted
                .with_source("a second fetch of the file returned other bytes")
                .into(),
            Err(error) => error,
        }
    }
    /// Check fetched header bytes, then cache them before any chunk.
    async fn publish_header(&self, bytes: Vec<u8>) -> Result<(), FileReadError> {
        self.accept_header(&bytes)?;
        cache(&self.owner, &self.file, -1, 1, bytes).await?;
        self.owner.trim(self.file.namespace()).await;
        Ok(())
    }
    /// The stored header must be the one the row's size fixes; a newer format
    /// needs an update, anything else is damage at the fixed path.
    fn accept_header(&self, bytes: &[u8]) -> Result<(), FileReadError> {
        let header =
            FileHeader::decode(bytes).map_err(|error| header_refused(&self.file, error))?;
        if header != self.header {
            return Err(self.integrity());
        }
        self.header_checked.store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    fn integrity(&self) -> FileReadError {
        integrity(&self.file)
    }
    #[expect(
        clippy::map_err_ignore,
        reason = "a size past the target integer is TooLarge, which names the field and size"
    )]
    pub(crate) async fn range(
        &self,
        offset: u64,
        len: u64,
        progress: Option<&ReadProgress>,
    ) -> Result<Vec<u8>, FileReadError> {
        self.owner.check_open()?;
        check_range(&self.file, offset, len)?;
        let length = range_length(len)?;
        let mut result = Vec::new();
        result.try_reserve_exact(length).map_err(|_| DbError::TooLarge {
            field: "file range",
            actual: len,
            maximum: usize::MAX as u64,
        })?;
        if len == 0 {
            return Ok(result);
        }
        let size = CHUNK_SIZE as u64;
        let mut index = offset / size;
        let last = (offset + len - 1) / size;
        while index <= last {
            let here = result.len() as u64;
            let destination = ChunkDestination::Cache(progress.map(|progress| RangeHere {
                progress,
                offset,
                len,
                here,
            }));
            let ChunkStep::Read(end, chunks) = self.chunks(index, last, destination).await? else {
                unreachable!("only a pin's download waits for the network")
            };
            for (number, chunk) in chunks.into_iter().enumerate() {
                let plain = chunk.plaintext;
                let position = (index + number as u64) * size;
                let start = offset.saturating_sub(position) as usize;
                let end = (offset + len - position).min(plain.len() as u64) as usize;
                result.extend_from_slice(&plain[start..end]);
            }
            index = end + 1;
        }
        Ok(result)
    }
    // Reads of one file coalesce; independent files can fetch concurrently,
    // and so can a pin's ranges of one file, which put nothing in the cache.
    // The shared cache guard excludes eviction and store close during a fetch.
    async fn chunks(
        &self,
        first: u64,
        last: u64,
        destination: ChunkDestination<'_>,
    ) -> Result<ChunkStep, FileReadError> {
        loop {
            match self.chunks_once(first, last, &destination).await? {
                ChunkStep::Connecting => {
                    // The read needs storage and a connection is coming:
                    // wait for it holding none of the cache's locks, then
                    // read again, as the cache may serve it by then.
                    self.owner.settled().await?;
                }
                step => return Ok(step),
            }
        }
    }
    #[expect(
        clippy::map_err_ignore,
        reason = "a chunk the file size's layout lacks is the disagreement Integrity names"
    )]
    async fn chunks_once(
        &self,
        first: u64,
        last: u64,
        destination: &ChunkDestination<'_>,
    ) -> Result<ChunkStep, FileReadError> {
        self.owner.check_open()?;
        let file_lock = self.owner.lock_file(&self.file, &self.location).await;
        let _guard = self.owner.cache.read().await;
        // A cached copy that fails its check changed on this device, which
        // says nothing about the stored file (§17.8): its bytes are fetched.
        let cached = self
            .owner
            .database
            .cached(&self.file, first as i64)
            .await?
            .map(|bytes| self.open_chunk(first, bytes));
        let header = self.cached_header().await?;
        // A pin's download asks storage for nothing while a metered network
        // holds it; what is here already it still takes (§17.8).
        if matches!(destination, ChunkDestination::WholeFile { .. })
            && (!matches!(cached, Some(Ok(_))) || header != CachedHeader::Checked)
            && self.owner.downloads_held()
        {
            return Ok(ChunkStep::Held);
        }
        // Only a fetch needs storage: a read the cache serves goes on, and
        // one that must fetch waits while a connection is coming. A pin's
        // download holds the pins' lock and fails instead: its failure waits
        // for a new connection.
        if matches!(destination, ChunkDestination::Cache(_))
            && !(matches!(cached, Some(Ok(_))) && header == CachedHeader::Checked)
            && matches!(self.owner.storage_state(), StorageState::Connecting)
        {
            return Ok(ChunkStep::Connecting);
        }
        // An unchecked header comes with an uncached chunk zero; any other
        // first read checks it alone (§17.7).
        let mut with_header = false;
        if header == CachedHeader::Missing && first == 0 && cached.is_none() {
            with_header = true;
        } else if header != CachedHeader::Checked {
            self.fetch_header(header).await?;
        }
        match cached {
            Some(Ok(chunk)) => return Ok(ChunkStep::Read(first, vec![chunk])),
            Some(Err(_)) => {
                return Ok(ChunkStep::Read(first, vec![self.write_back(first, destination).await?]))
            }
            None => {}
        }
        let first_chunk = self.header.chunk(first).map_err(|_| self.integrity())?;
        let start = first_chunk.offset;
        let mut end_index = first;
        // The fetch stops at the first cached chunk after the ones it needs.
        // That chunk's bytes, read here, finish this step, so it is read once
        // and counts as read before the trim that follows caching the fetched
        // range.
        let mut stop = None;
        let mut end = first_chunk.end();
        while end_index < last {
            let next = self.header.chunk(end_index + 1).map_err(|_| self.integrity())?;
            let next_end = next.end();
            let request_start = if with_header { 0 } else { start };
            if next_end - request_start > REQUEST_BYTES {
                break;
            }
            if let Some(bytes) =
                self.owner.database.cached(&self.file, (end_index + 1) as i64).await?
            {
                stop = Some(bytes);
                break;
            }
            end_index += 1;
            end = next_end;
        }
        let received = self.received(destination, first, end_index, start)?;
        let request_start = if with_header { 0 } else { start };
        // A pin's fetch puts nothing in the cache, so its file's other reads
        // need not wait for it: the lock covered reading the cache and
        // checking the header. A header that comes with chunk zero is
        // published under it, and the reads after wait to find it checked.
        if matches!(destination, ChunkDestination::WholeFile { .. }) && !with_header {
            drop(file_lock);
        }
        let fetched = self.fetch(request_start, end, &received).await?;
        // The header precedes chunk zero: one request carries both, and the
        // header is cached once it checks, whatever the chunks turn out.
        let chunks_start = if with_header {
            let header = fetched.get(..FILE_HEADER_LEN).ok_or_else(|| self.integrity())?;
            if let Err(refused) = self.accept_header(header) {
                return Err(self.confirm(request_start, &fetched, refused).await);
            }
            self.publish_header(header.to_vec()).await?;
            FILE_HEADER_LEN
        } else {
            0
        };
        let (bytes, mut plain) = match self.open_fetched(&fetched[chunks_start..], first, end_index)
        {
            Ok(opened) => opened,
            Err(refused) => return Err(self.confirm(request_start, &fetched, refused).await),
        };
        // Every chunk of the range authenticated: it is published as one
        // file and one row. A failed chunk publishes none of it. A pin writes
        // these bytes to its reserved whole file instead; adding them to the
        // cache too could evict a cached tail before pinning reaches it.
        if matches!(destination, ChunkDestination::Cache(_)) {
            cache(&self.owner, &self.file, first as i64, (end_index - first + 1) as i64, bytes)
                .await?;
            self.owner.trim(self.file.namespace()).await;
        }
        // A cached chunk that fails its check is left for the next step,
        // which fetches it as its first.
        if let Some(Ok(chunk)) = stop.map(|bytes| self.open_chunk(end_index + 1, bytes)) {
            end_index += 1;
            plain.push(chunk);
        }
        Ok(ChunkStep::Read(end_index, plain))
    }
    /// Chunk `index`'s cached copy failed its check: damage on this device,
    /// which says nothing about the stored file (§17.8). Its stored bytes are
    /// fetched, judged as any fetch's are, and written back over the copy.
    #[expect(
        clippy::map_err_ignore,
        reason = "a chunk the file size's layout lacks is the disagreement Integrity names"
    )]
    async fn write_back(
        &self,
        index: u64,
        destination: &ChunkDestination<'_>,
    ) -> Result<OpenedChunk, FileReadError> {
        let chunk = self.header.chunk(index).map_err(|_| self.integrity())?;
        let received = self.received(destination, index, index, chunk.offset)?;
        let fetched = self.fetch(chunk.offset, chunk.end(), &received).await?;
        let opened = match self.open_chunk(index, fetched.clone()) {
            Ok(opened) => opened,
            Err(refused) => return Err(self.confirm(chunk.offset, &fetched, refused).await),
        };
        self.owner.database.repair_cached(&self.file, index as i64, fetched).await?;
        Ok(opened)
    }
    /// What hears a fetch of chunks `first..=last`, which starts `start`
    /// bytes into the object. A pin's meter hears the furthest through the
    /// object the bytes received reach. A read that shows its progress hears,
    /// from the fetch's start, its range's bytes in hand: those the steps
    /// before had, and the received part of each fetched chunk that falls in
    /// the range.
    #[expect(
        clippy::map_err_ignore,
        reason = "a chunk the file size's layout lacks is the disagreement Integrity names"
    )]
    fn received(
        &self,
        destination: &ChunkDestination<'_>,
        first: u64,
        last: u64,
        start: u64,
    ) -> Result<ByteProgress, FileReadError> {
        match destination {
            ChunkDestination::WholeFile { progress, fetched } => {
                let (progress, fetched) = ((*progress).clone(), (*fetched).clone());
                let furthest = AtomicU64::new(start);
                Ok(ByteProgress::new(move |reached| {
                    let before = furthest.fetch_max(reached, Ordering::Relaxed);
                    if reached > before {
                        fetched.fetch_add(reached - before, Ordering::Relaxed);
                        progress.arrived(reached - before);
                    }
                }))
            }
            ChunkDestination::Cache(None) => Ok(ByteProgress::unread()),
            ChunkDestination::Cache(Some(range)) => {
                // Each fetched chunk's place in the object, its plaintext
                // length, and the part of the range it holds.
                let mut chunks = Vec::new();
                for index in first..=last {
                    let chunk = self.header.chunk(index).map_err(|_| self.integrity())?;
                    let plain_start = chunk.plaintext_start();
                    let from = range.offset.max(plain_start) - plain_start;
                    let to = (range.offset + range.len)
                        .min(plain_start + chunk.plaintext_length as u64)
                        - plain_start;
                    chunks.push((chunk.offset, chunk.plaintext_length as u64, from, to));
                }
                let progress = range.progress.clone();
                let here = range.here;
                progress.tell(here);
                Ok(ByteProgress::new(move |reached| {
                    let fetched: u64 = chunks
                        .iter()
                        .map(|&(offset, length, from, to)| {
                            let received = reached.saturating_sub(offset).min(length);
                            received.clamp(from, to) - from
                        })
                        .sum();
                    progress.tell(here + fetched);
                }))
            }
        }
    }
    /// Open fetched chunks `first..=last`, every one of which must
    /// authenticate: their sealed bytes, and each one opened.
    #[expect(
        clippy::map_err_ignore,
        reason = "a chunk the file size's layout lacks is the disagreement Integrity names"
    )]
    fn open_fetched(
        &self,
        fetched: &[u8],
        first: u64,
        last: u64,
    ) -> Result<(Vec<u8>, Vec<OpenedChunk>), FileReadError> {
        let bytes = fetched.to_vec();
        let mut plain = Vec::new();
        let mut cursor = 0;
        for index in first..=last {
            let length = self.header.chunk(index).map_err(|_| self.integrity())?.stored_length();
            let sealed = bytes.get(cursor..cursor + length).ok_or_else(|| self.integrity())?;
            let opened = self
                .header
                .open_chunk(&self.key, self.path.as_str(), index, sealed)
                .map_err(|error| FileReadError::chunk(self.file.id().to_string(), error))?;
            plain.push(OpenedChunk { plaintext: opened, ciphertext: sealed.to_vec() });
            cursor += length;
        }
        Ok((bytes, plain))
    }
    /// Authenticate chunk `index`'s sealed bytes.
    fn open_chunk(&self, index: u64, bytes: Vec<u8>) -> Result<OpenedChunk, FileReadError> {
        let plaintext = self
            .header
            .open_chunk(&self.key, self.path.as_str(), index, &bytes)
            .map_err(|error| FileReadError::chunk(self.file.id().to_string(), error))?;
        Ok(OpenedChunk { plaintext, ciphertext: bytes })
    }
}

struct OpenedChunk {
    plaintext: Vec<u8>,
    ciphertext: Vec<u8>,
}

/// What the cache holds of a file's header.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CachedHeader {
    /// A header this open checked, from the cache or from storage.
    Checked,
    /// No header.
    Missing,
    /// A copy that fails its check, which changed on this device (§17.8).
    Damaged,
}

/// What one step of reading chunks found.
enum ChunkStep {
    /// The chunks from the first asked for through this one.
    Read(u64, Vec<OpenedChunk>),
    /// A pin's download needs storage, and a metered network holds it.
    Held,
    /// A read needs storage and a connection is coming: it waits for the
    /// connection outside the cache's lock, which the connection's change
    /// takes, and goes again.
    Connecting,
}

async fn cache<M: FilesMode>(
    owner: &FilesInner<M>,
    file: &FileRef,
    first: i64,
    chunks: i64,
    bytes: Vec<u8>,
) -> Result<(), FileReadError> {
    let name = FileName::new(owner.ids.new_id().to_string()).expect("UUID cache name");
    owner.database.cache_range(file, first, chunks, name, bytes).await?;
    Ok(())
}
impl<M: FilesMode> UploadedFile<M> {
    /// Fetch `start..end` of the file's object, telling `received` how far
    /// through the object the bytes received reach. On a provider whose
    /// ranged read moves whole parts, the bytes come from the parts this open
    /// file holds, each fetched once (§17.7).
    #[expect(
        clippy::map_err_ignore,
        reason = "a size whose encrypted layout overflows is the disagreement Integrity names"
    )]
    async fn fetch(
        &self,
        start: u64,
        end: u64,
        received: &ByteProgress,
    ) -> Result<Vec<u8>, FileReadError> {
        // Every request a read or a pin makes goes through here, so closing
        // the store ends each, releasing the locks it holds.
        let fetching = async {
            let storage = super::file_storage::connected(self.owner.storage_state())?;
            let size = self.header.encrypted_size().map_err(|_| self.integrity())?;
            let parts = self.parts.get_or_init(|| {
                storage.read_part_size().map(|part| parts::HeldParts::new(part, size))
            });
            let (owner, file, path) = (&self.owner, &self.file, &self.path);
            match parts {
                None => fetch(owner, file, path, storage.as_ref(), start, end, received).await,
                Some(parts) => {
                    parts
                        .read(start, end, received, |from, to, heard| {
                            let storage = storage.clone();
                            async move {
                                fetch(owner, file, path, storage.as_ref(), from, to, &heard).await
                            }
                        })
                        .await
                }
            }
        };
        self.owner.database.until_closing(fetching).await?
    }
}

/// Fetch `start..end` of the file's object from `storage`, telling
/// `received` how far through the object the bytes received reach: storage
/// tells it as the stream is read, and CloudKit also as each part's fetch
/// goes, ahead of the read.
async fn fetch<M: FilesMode>(
    owner: &FilesInner<M>,
    file: &FileRef,
    path: &ObjectPath,
    storage: &dyn coven_storage::Storage,
    start: u64,
    end: u64,
    received: &ByteProgress,
) -> Result<Vec<u8>, FileReadError> {
    let (location, _) = stored(file)?;
    let failed = |error| FileReadError::of_stored(file, location, error);
    // A stored file's record names it only once it is stored (§17.2):
    // confirmed absence means storage lost it, never a provider failure or
    // an upload to wait for.
    let mut stream = match storage
        .stream_object_reporting(path, Some(ByteRange::new(start, end)?), received)
        .await
    {
        Ok(stream) => stream,
        Err(error) if error.failure() == coven_storage::StorageFailure::NotFound => {
            return Err(owner.absence_error(file, location));
        }
        // Every requested range lies within the file's encrypted size; an
        // object too short to hold it is damage at the fixed path.
        Err(error) if error.failure() == coven_storage::StorageFailure::InvalidRange => {
            return Err(FileReadError::Integrity { id: file.id().to_string(), cause: None })
        }
        Err(error) => return Err(failed(error)),
    };
    // The reply describes the complete object (§20.5). Any size but the file's is
    // damage, as file status says, even when the requested range is there.
    crate::files::file_status::complete(file, stream.metadata().size)?;
    let mut bytes = Vec::with_capacity((end - start) as usize);
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let length = stream.read(&mut buffer).await.map_err(failed)?;
        if length == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..length]);
    }
    if bytes.len() as u64 != end - start {
        return Err(FileReadError::Integrity { id: file.id().to_string(), cause: None });
    }
    Ok(bytes)
}
