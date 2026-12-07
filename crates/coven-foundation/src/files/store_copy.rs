//! A closed store's files read whole, and published as a store of another
//! installation: tests copy a store their process prepared once.

use super::{FileError, StoreDir};
use std::path::{Path, PathBuf};

/// A closed store's folders and files, read whole: each folder's path and
/// each file's path and bytes, relative to the store's directory, every
/// folder before the folders and files inside it.
#[derive(Clone)]
pub struct StoreFiles {
    folders: Vec<PathBuf>,
    files: Vec<(PathBuf, Vec<u8>)>,
}

impl StoreDir {
    /// This closed store's folders and files, read whole.
    pub fn read_files(&self) -> Result<StoreFiles, FileError> {
        let mut read = StoreFiles { folders: Vec::new(), files: Vec::new() };
        read_folder(&self.path, Path::new(""), &mut read)?;
        Ok(read)
    }
}

impl StoreFiles {
    /// Write these folders and files into the empty folder `stage`.
    pub(super) fn write(&self, stage: &Path) -> Result<(), FileError> {
        for folder in &self.folders {
            let path = stage.join(folder);
            std::fs::create_dir(&path)
                .map_err(|source| FileError::at("make a store's folder", &path, source))?;
        }
        for (file, bytes) in &self.files {
            let path = stage.join(file);
            std::fs::write(&path, bytes)
                .map_err(|source| FileError::at("write a store's file", &path, source))?;
        }
        Ok(())
    }
}

/// Read the folder `below` of the store at `root` into `read`.
fn read_folder(root: &Path, below: &Path, read: &mut StoreFiles) -> Result<(), FileError> {
    let folder = root.join(below);
    let listing = |source| FileError::at("list a store's folder", &folder, source);
    let mut entries = std::fs::read_dir(&folder)
        .map_err(listing)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(listing)?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let relative = below.join(entry.file_name());
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|source| FileError::at("read a store's file type", &path, source))?;
        if kind.is_dir() {
            read.folders.push(relative.clone());
            read_folder(root, &relative, read)?;
        } else {
            let bytes = std::fs::read(&path)
                .map_err(|source| FileError::at("read a store's file", &path, source))?;
            read.files.push((relative, bytes));
        }
    }
    Ok(())
}
