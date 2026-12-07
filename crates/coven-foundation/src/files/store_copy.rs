//! A closed store's files read whole, and written as a store of another
//! installation: tests copy a store their process prepared once.

use super::{FileError, StoreDir, StoreDirectories};
use crate::id_source::StoreId;
use std::path::{Path, PathBuf};

/// A closed store's folders and files, read whole: each folder's path and
/// each file's path and bytes, relative to the store's directory, every
/// folder before the folders and files inside it.
#[derive(Clone)]
pub struct StoreFiles {
    folders: Vec<PathBuf>,
    files: Vec<(PathBuf, Vec<u8>)>,
}

/// Why a store's files could not be written as another installation's
/// store.
#[derive(Debug, thiserror::Error)]
pub enum StoreCopyError {
    /// The installation already has a directory for the store.
    #[error("this installation already has the store {0}")]
    Exists(StoreId),
    /// Reading or writing a file failed.
    #[error(transparent)]
    File(#[from] FileError),
}

impl StoreDir {
    /// This closed store's folders and files, read whole.
    pub fn read_files(&self) -> Result<StoreFiles, FileError> {
        let mut read = StoreFiles { folders: Vec::new(), files: Vec::new() };
        read_folder(&self.path, Path::new(""), &mut read)?;
        Ok(read)
    }
}

impl StoreDirectories {
    /// Write `files` as the directory of the store `id`, which this
    /// installation then opens as its own. Refuse with
    /// [`StoreCopyError::Exists`], writing nothing, when it already has a
    /// directory for `id`.
    pub fn write_store_files(
        &self,
        id: StoreId,
        files: &StoreFiles,
    ) -> Result<StoreDir, StoreCopyError> {
        let directory = self.store_dir(&id);
        let root = &directory.path;
        let stores = root.parent().expect("a store's directory is in the stores folder");
        std::fs::create_dir_all(stores).map_err(io("make the stores folder", stores))?;
        match std::fs::create_dir(root) {
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(StoreCopyError::Exists(id))
            }
            made => made.map_err(io("make a store's directory", root))?,
        }
        for folder in &files.folders {
            let path = root.join(folder);
            std::fs::create_dir(&path).map_err(io("make a store's folder", &path))?;
        }
        for (file, bytes) in &files.files {
            let path = root.join(file);
            std::fs::write(&path, bytes).map_err(io("write a store's file", &path))?;
        }
        Ok(directory)
    }
}

/// Read the folder `below` of the store at `root` into `read`.
fn read_folder(root: &Path, below: &Path, read: &mut StoreFiles) -> Result<(), FileError> {
    let folder = root.join(below);
    let mut entries = std::fs::read_dir(&folder)
        .map_err(io("list a store's folder", &folder))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io("list a store's folder", &folder))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let relative = below.join(entry.file_name());
        let path = entry.path();
        if entry.file_type().map_err(io("read a store's file type", &path))?.is_dir() {
            read.folders.push(relative.clone());
            read_folder(root, &relative, read)?;
        } else {
            let bytes = std::fs::read(&path).map_err(io("read a store's file", &path))?;
            read.files.push((relative, bytes));
        }
    }
    Ok(())
}

/// The file error of `operation` on `path`.
fn io<'p>(
    operation: &'static str,
    path: &'p Path,
) -> impl FnOnce(std::io::Error) -> FileError + 'p {
    move |source| FileError::Io { operation, path: path.to_owned(), source: Box::new(source) }
}
