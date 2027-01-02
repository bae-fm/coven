//! Moving stored files to this device (§17.3): one run of a move downloads
//! each file to the path the app named below the folder the person picked, and
//! switches them all to this device in one write. Its copies are recorded
//! before any of them exists, so a run that stops, a quit among them, leaves
//! them for the next run, which goes on from their bytes, and a move that
//! fails or is cancelled leaves none.

use super::file_downloads::{told, Ran};
use super::file_error::{DownloadError, FileFault, TransferError};
use super::file_failure::stored;
use super::file_read::FileStream;
use crate::files::FilesInner;
use coven_database::{
    CopiesWriting, DbError, Download, FileHasher, FileHashes, FileRef, FolderCopy, MadeCopy,
    TransferEnd, TransferMeter, TransferProgress,
};
use coven_format::file::FileHeader;
use coven_foundation::files::{
    CopyFolder, CopyPathError, CopyWriter, FileError, FileLease, FlushBatch, PlacedFile,
    RelativePath,
};
use coven_foundation::id_source::FileId;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;

/// How much of a copy that an earlier run wrote is read at once.
const PIECE: usize = 1024 * 1024;

/// What a run of a move has open while it writes its copies.
struct MoveRun<'a> {
    owner: &'a Arc<FilesInner>,
    folder: Arc<CopyFolder>,
    /// Whether an earlier run recorded the copies, and so may have placed one
    /// without recording it.
    earlier: bool,
    /// The place of the app's budget that each file's stream takes in turn. A
    /// copy's writer is outside the budget.
    lease: FileLease,
    /// Holds the copies, which no removal takes while the run lasts. Dropped
    /// last, after the copy's writer that the run had open.
    writing: CopiesWriting,
}

/// A copy's bytes so far, read or written from its first one on.
struct CopyBytes {
    writer: CopyWriter,
    hashes: FileHasher,
    done: u64,
}

impl FilesInner {
    /// One run of a move (§17.3). It makes the folders the copies need,
    /// writes each copy under a temporary name in its final folder, checks it
    /// against the file's content hash and renames it once synced, and then
    /// switches each file to its copy and ends the download in one write. A
    /// stop is heard while it waits for bytes and between steps. A step that
    /// makes a name, or writes under one, runs to its end with its record once
    /// started, though the store closes meanwhile, so each name made is in
    /// its record.
    pub(super) async fn run_move(
        self: &Arc<Self>,
        download: &Download,
        folder: &Path,
        files: &[(FileId, RelativePath)],
        stopped: &mut watch::Receiver<bool>,
    ) -> Result<Ran, FileFault> {
        let whole = |error: DownloadError| FileFault::of(None, error);
        // One wait for the place, before the run holds anything else of the
        // budget's.
        let lease = tokio::select! {
            biased;
            () = told(stopped) => return Ok(Ran::Stopped),
            lease = self.files.lease(1) => lease.expect("a budget has at least one place"),
        };
        let ids = files.iter().map(|(file, _)| *file).collect();
        // Refused before any byte is downloaded; the last write checks again.
        let refs =
            self.database.device_only_files(ids).await.map_err(|error| whole(error.into()))?;
        let folder = CopyFolder::open(folder.to_owned(), self.database.bugs().clone())
            .await
            .map_err(|error| whole(error.into()))?;
        let found = copies_of(self, download, &folder, files, &refs).await.map_err(whole)?;
        let Some((writing, earlier, copies)) = found else {
            return Ok(Ran::Stopped);
        };
        let run = MoveRun { owner: self, folder: Arc::new(folder), earlier, lease, writing };
        run.make_folders(&copies).await.map_err(whole)?;
        let mut batch = FlushBatch::new(self.database.bugs().clone());
        for file in &refs {
            if *stopped.borrow() {
                return Ok(Ran::Stopped);
            }
            let fault = |error: DownloadError| FileFault::of(Some(file.id()), error);
            let copy = copies.iter().find(|copy| copy.copy.file == file.id()).ok_or_else(|| {
                whole(DbError::Invariant { what: "a move records a copy of each file" }.into())
            })?;
            match run.copy(file, copy, batch, stopped).await.map_err(fault)? {
                Some(joined) => batch = joined,
                None => return Ok(Ran::Stopped),
            }
        }
        // Once for the move: each copy is on the drive before the write
        // records it (Appendix C.3).
        let flushed = batch.flush().await.map_err(|error| whole(error.into()))?;
        if *stopped.borrow() {
            return Ok(Ran::Stopped);
        }
        let moved = self.database.finish_move(download.clone(), flushed).await;
        Ok(if moved.map_err(|error| whole(error.into()))? { Ran::Finished } else { Ran::Stopped })
    }
}

impl MoveRun<'_> {
    /// Make each folder that the copies need and that isn't there, each
    /// before the folders inside it. A folder someone else made is theirs, and
    /// stays.
    async fn make_folders(&self, copies: &[MadeCopy]) -> Result<(), DownloadError> {
        let mut folders: Vec<_> =
            copies.iter().flat_map(|copy| copy.copy.folders.iter().cloned()).collect();
        folders.sort_by_key(|folder| folder.components().count());
        folders.dedup();
        for made in folders {
            let (owner, folder) = (self.owner.clone(), self.folder.clone());
            self.step("make a folder for copies", async move {
                if folder.create_folder(made.clone()).await? {
                    owner.database.made_folder(made).await?;
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    /// Put the copy of `file` at its path, whole, and count it in `batch`:
    /// one that an earlier run placed stays as it is. `None` when told to
    /// stop.
    async fn copy(
        &self,
        file: &FileRef,
        made: &MadeCopy,
        batch: FlushBatch,
        stopped: &mut watch::Receiver<bool>,
    ) -> Result<Option<FlushBatch>, DownloadError> {
        let copy = &made.copy;
        if let Some(placed) = &made.placed {
            let (size, modified_at) = (placed.size, placed.modified_at);
            match self.folder.placed(copy.path.clone(), size, modified_at).await? {
                PlacedFile::AsPlaced => {
                    return Ok(Some(self.folder.join(copy.path.clone(), batch).await?));
                }
                PlacedFile::Changed => return Err(CopyPathError::Exists(copy.path.clone()).into()),
                PlacedFile::Absent => {
                    self.owner.database.write_copy_again(copy.path.clone()).await?
                }
            }
        }
        let (location, content) = stored(file).map_err(TransferError::from)?;
        if let Some(found) = self.folder.open_copy(copy.temporary.clone()).await? {
            let Some(bytes) = self.written(found, file, stopped).await? else {
                return Ok(None);
            };
            return self.download(file, copy, bytes, batch, stopped).await;
        }
        // A quit between the rename and its record leaves the whole copy at
        // its path. On the first run, whatever is there is someone else's.
        if self.earlier {
            if let Some(found) = self.folder.open_copy(copy.path.clone()).await? {
                let Some(CopyBytes { writer, hashes, .. }) =
                    self.written(found, file, stopped).await?
                else {
                    return Ok(None);
                };
                drop(writer);
                let hashes = hashes.finish();
                if hashes.content != content {
                    return Err(CopyPathError::Exists(copy.path.clone()).into());
                }
                tracing::debug!(file = %file.id(), object = ?location.object(),
                    "a move found its copy placed");
                self.record_placed(copy, hashes).await?;
                return Ok(Some(self.folder.join(copy.path.clone(), batch).await?));
            }
        }
        let (folder, temporary) = (self.folder.clone(), copy.temporary.clone());
        let writer = self
            .step("create a copy", async move { Ok(folder.create_copy(temporary).await?) })
            .await?;
        let bytes = CopyBytes { writer, hashes: FileHasher::new(), done: 0 };
        self.download(file, copy, bytes, batch, stopped).await
    }

    /// Read the bytes that an earlier run wrote to a copy of `file`, hashing
    /// them, for the download to go on after them. `None` when told to stop.
    async fn written(
        &self,
        mut writer: CopyWriter,
        file: &FileRef,
        stopped: &watch::Receiver<bool>,
    ) -> Result<Option<CopyBytes>, DownloadError> {
        let mut hashes = FileHasher::new();
        let mut done = 0;
        while done <= file.size() {
            if *stopped.borrow() {
                return Ok(None);
            }
            let bytes = writer.read(PIECE).await?;
            if bytes.is_empty() {
                break;
            }
            hashes.update(&bytes);
            done += bytes.len() as u64;
        }
        Ok(Some(CopyBytes { writer, hashes, done }))
    }

    /// Download the bytes of `file` that `bytes` lacks, and place the copy.
    async fn download(
        &self,
        file: &FileRef,
        copy: &FolderCopy,
        bytes: CopyBytes,
        batch: FlushBatch,
        stopped: &mut watch::Receiver<bool>,
    ) -> Result<Option<FlushBatch>, DownloadError> {
        let (location, _) = stored(file).map_err(TransferError::from)?;
        let header = FileHeader::new(file.size());
        let downloading = self.owner.database.downloads_in_flight().start(
            location.uploader(),
            location.object(),
            vec![file.id()],
            TransferProgress {
                bytes_transferred: encrypted(&header, bytes.done)?,
                bytes_total: encrypted(&header, file.size())?,
            },
        );
        let placed = async {
            let meter = downloading.meter();
            let Some((writer, hashes)) = self.fetch(file, &header, bytes, &meter, stopped).await?
            else {
                return Ok(None);
            };
            self.place(copy, writer, hashes, batch).await.map(Some)
        }
        .await;
        downloading.end(match &placed {
            Ok(Some(_)) => TransferEnd::Finished,
            Ok(None) => TransferEnd::Held,
            Err(_) => TransferEnd::Failed,
        });
        placed
    }

    /// Append to the copy the bytes of `file` it lacks, and check the whole
    /// against the file's content hash. A stream read from the file's first
    /// byte checks the hash itself, so only a copy that goes on after an
    /// earlier run's bytes can fail the check here: those bytes were damaged on
    /// this device, and the copy starts over. `None` when told to stop.
    async fn fetch(
        &self,
        file: &FileRef,
        header: &FileHeader,
        bytes: CopyBytes,
        meter: &TransferMeter,
        stopped: &mut watch::Receiver<bool>,
    ) -> Result<Option<(CopyWriter, FileHashes)>, DownloadError> {
        let (_, content) = stored(file).map_err(TransferError::from)?;
        let CopyBytes { mut writer, mut hashes, mut done } = bytes;
        loop {
            if done <= file.size() {
                let place = self.lease.place().await;
                let stream = tokio::select! {
                    biased;
                    () = told(stopped) => return Ok(None),
                    stream = FileStream::stored(self.owner.clone(), file, place) => stream?,
                };
                let mut range = stream.read_range(done, file.size() - done)?;
                loop {
                    let bytes = tokio::select! {
                        biased;
                        () = told(stopped) => return Ok(None),
                        bytes = range.next() => bytes?,
                    };
                    let Some(bytes) = bytes else { break };
                    hashes.update(&bytes);
                    done += bytes.len() as u64;
                    #[cfg(test)]
                    let owner = self.owner.clone();
                    writer = self
                        .step("append to a copy", async move {
                            writer.append(&bytes).await?;
                            #[cfg(test)]
                            owner.pass_move_gate(MovePoint::Appended).await;
                            Ok(writer)
                        })
                        .await?;
                    meter.reached(encrypted(header, done)?);
                }
                let whole = hashes.finish();
                if whole.content == content {
                    return Ok(Some((writer, whole)));
                }
            }
            writer = self
                .step("start a copy over", async move {
                    writer.restart().await?;
                    Ok(writer)
                })
                .await?;
            hashes = FileHasher::new();
            done = 0;
            meter.reached(0);
        }
    }

    /// Sync the whole copy, rename it to its path and record it there.
    async fn place(
        &self,
        copy: &FolderCopy,
        writer: CopyWriter,
        hashes: FileHashes,
        mut batch: FlushBatch,
    ) -> Result<FlushBatch, DownloadError> {
        let (owner, folder, path) = (self.owner.clone(), self.folder.clone(), copy.path.clone());
        self.step("place a copy", async move {
            writer.publish(&path, &mut batch).await?;
            #[cfg(test)]
            owner.pass_move_gate(MovePoint::Renamed).await;
            let observed = folder.observe(&path).await.map_err(DbError::from)?;
            owner.database.place_copy(observed, hashes).await?;
            Ok(batch)
        })
        .await
    }

    /// Record the whole copy that is at its path already.
    async fn record_placed(
        &self,
        copy: &FolderCopy,
        hashes: FileHashes,
    ) -> Result<(), DownloadError> {
        let observed = self.folder.observe(&copy.path).await.map_err(DbError::from)?;
        Ok(self.owner.database.place_copy(observed, hashes).await?)
    }

    /// Run `work`, a step of the move named `operation`, to its end with its
    /// record once started, holding the move's copies (`run_step`).
    async fn step<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl std::future::Future<Output = Result<T, DownloadError>> + Send + 'static,
    ) -> Result<T, DownloadError> {
        let bugs = self.owner.database.bugs().clone();
        self.writing.run_step(operation, bugs, work).await.map_err(FileError::from)?
    }
}

/// How far through a file's encrypted object its first `done` bytes reach,
/// as the download watch counts a transfer.
#[expect(
    clippy::map_err_ignore,
    reason = "a size whose encrypted layout overflows breaks the named invariant"
)]
fn encrypted(header: &FileHeader, done: u64) -> Result<u64, DownloadError> {
    let outside = || DbError::Invariant { what: "a stored file's size has an encrypted layout" };
    if done >= header.size() {
        return Ok(header.encrypted_size().map_err(|_| outside())?);
    }
    let chunk =
        header.chunk(done / coven_format::chunks::CHUNK_SIZE as u64).map_err(|_| outside())?;
    Ok(chunk.offset + (done - chunk.plaintext_start()))
}

/// Where a test holds a move's run (`FilesInner::move_gate`).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MovePoint {
    /// A copy's bytes were just appended.
    Appended,
    /// A copy was renamed to its path and is not yet recorded placed.
    Renamed,
}

/// A test's hold on a move's run: where, the signal that it got there, and
/// the resume it waits for.
#[cfg(test)]
pub(crate) type MoveGate =
    (MovePoint, tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>);

impl FilesInner {
    /// Wait at the gate a test set for `point`, if any, once there.
    #[cfg(test)]
    async fn pass_move_gate(&self, point: MovePoint) {
        let gate = {
            let mut gate = coven_foundation::locks::lock_unpoisoned(&self.move_gate);
            if gate.as_ref().is_some_and(|(at, _, _)| *at == point) {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, reached, resume)) = gate {
            reached.send(()).ok();
            resume.await.ok();
        }
    }
}

/// The copies of the move, held for this run, and whether an earlier run
/// recorded them. The first run plans and records them, which refuses a
/// path through a symbolic link, one where something is already, and two
/// that are one path. `None` when the app no longer asks for the move.
async fn copies_of(
    owner: &FilesInner,
    download: &Download,
    folder: &CopyFolder,
    files: &[(FileId, RelativePath)],
    refs: &[FileRef],
) -> Result<Option<(CopiesWriting, bool, Vec<MadeCopy>)>, DownloadError> {
    if let Some((writing, copies)) = owner.database.made_copies(download.id).await? {
        return Ok(Some((writing, true, copies)));
    }
    let plan = folder.plan(files.iter().map(|(_, path)| path.clone()).collect()).await?;
    let copies: Vec<FolderCopy> = plan
        .files
        .iter()
        .zip(refs)
        .map(|(path, file)| FolderCopy {
            file: file.id(),
            path: path.clone(),
            temporary: path.with_file_name(format!(".coven-{}.download", owner.ids.new_id())),
            folders: plan
                .folders
                .iter()
                .filter(|folder| path.starts_with(folder))
                .cloned()
                .collect(),
        })
        .collect();
    let recorded = owner.database.record_copies(download.id, copies.clone()).await?;
    Ok(recorded.map(|writing| {
        let copies = copies.into_iter().map(|copy| MadeCopy { copy, placed: None }).collect();
        (writing, false, copies)
    }))
}
