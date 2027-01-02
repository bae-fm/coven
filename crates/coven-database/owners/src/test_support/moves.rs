//! Moves of stored files to this device (§17.3), as the download worker runs
//! them: asked for, their copies written and placed, and their switch.

use crate::{FileDatabase, StoreDatabase};
use coven_database_base::{DbError, FileHasher, FileHashes};
use coven_database_domains::{Download, DownloadWork, FolderCopy};
use coven_foundation::files::{CopyFolder, FlushBatch, Flushed, ObservedFile, RelativePath};
use coven_foundation::id_source::FileId;
use coven_foundation::task::HeardBugs;
use std::path::Path;

/// Ask to move each of `files` to its name in `folder`, as the download
/// `name`, and read that download back.
pub async fn ask_move(
    db: &StoreDatabase,
    name: &'static str,
    folder: &Path,
    files: &[(FileId, &str)],
) -> Download {
    let work = DownloadWork::Move {
        folder: folder.to_owned(),
        files: files
            .iter()
            .map(|(file, path)| {
                (*file, RelativePath::new(path.split('/').map(str::to_owned)).unwrap())
            })
            .collect(),
    };
    db.write(move |sql| sql.ask_download(name, &work)).await.unwrap();
    asked(db, name).await.unwrap()
}

/// The download `name`, if the app still asks for it.
pub async fn asked(db: &StoreDatabase, name: &str) -> Option<Download> {
    let (queue, _) = FileDatabase::new(db.clone())
        .download_queue::<super::sync_facts::Record>(super::sync_facts::Record::Download)
        .await
        .unwrap();
    queue.into_iter().map(|(download, _)| download).find(|download| download.name == name)
}

/// The copy of `file` at `path`, in the folders of `folders` that the move
/// makes.
pub fn copy(file: FileId, path: &Path, folders: &[&Path]) -> FolderCopy {
    let name = path.file_name().unwrap().to_str().unwrap();
    FolderCopy {
        file,
        path: path.to_owned(),
        temporary: path.with_file_name(format!(".coven-{name}.download")),
        folders: folders.iter().map(|folder| folder.to_path_buf()).collect(),
    }
}

/// The hashes of `bytes`.
pub fn hashes(bytes: &[u8]) -> FileHashes {
    let mut hashes = FileHasher::new();
    hashes.update(bytes);
    hashes.finish()
}

/// What the file at `path`, below `folder`, is now.
pub async fn observe(folder: &Path, path: &Path) -> ObservedFile {
    let folder = CopyFolder::open(folder.to_owned(), HeardBugs::shared()).await.unwrap();
    folder.observe(path).await.unwrap()
}

/// Write `bytes` to the copy at `path` below `folder` and record it placed.
pub async fn place(db: &StoreDatabase, folder: &Path, path: &Path, bytes: &[u8]) {
    std::fs::write(path, bytes).unwrap();
    FileDatabase::new(db.clone())
        .place_copy(path.to_owned(), observe(folder, path).await, hashes(bytes))
        .await
        .unwrap();
}

/// The flush of a batch that nothing was written in: the test wrote the
/// copies itself.
pub async fn flushed() -> Flushed {
    FlushBatch::new(HeardBugs::shared()).flush().await.unwrap()
}

/// Move `file`, whose bytes are `bytes`, to `folder` as the download `name`:
/// its copy placed, and its switch written.
pub async fn move_here(
    db: &StoreDatabase,
    name: &'static str,
    file: FileId,
    bytes: &[u8],
    folder: &Path,
) -> Result<bool, DbError> {
    let download = ask_move(db, name, folder, &[(file, "track.flac")]).await;
    let owner = FileDatabase::new(db.clone());
    let path = folder.join("track.flac");
    let writing = owner.record_copies(download.id, vec![copy(file, &path, &[])]).await?.unwrap();
    place(db, folder, &path, bytes).await;
    let finished = owner.finish_move(download, flushed().await).await;
    drop(writing);
    finished
}
