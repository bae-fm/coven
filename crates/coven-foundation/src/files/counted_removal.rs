//! Deleting a folder while a host hears how many of its files are gone, so
//! it can draw how far the deletion has come (api.md E1).

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::progress::ProgressReport;

/// The step of a deletion that a host hears about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeletionStep {
    /// Deleting the files. Counted in files.
    DeletingFiles,
}

/// Delete `root` and everything in it, as `fs::remove_dir_all` does, an
/// absent `root` failing with `NotFound` as it does there. A `report` hears
/// how many files are in `root` before the first one goes, then each file as
/// it goes; with no files it hears nothing. Folders and links aren't counted.
/// A file or folder under `root` that is already gone counts as deleted. A
/// failure partway leaves the rest where it is.
pub(super) fn remove_counted(
    root: &Path,
    report: Option<&mut ProgressReport<DeletionStep>>,
) -> io::Result<()> {
    let Some(report) = report else {
        return fs::remove_dir_all(root);
    };
    let mut files = Vec::new();
    collect_files(root, &mut files)?;
    if !files.is_empty() {
        report.begin(DeletionStep::DeletingFiles, files.len() as u64);
        for file in files {
            already_gone(fs::remove_file(file))?;
            report.advance();
        }
    }
    // The folders, and what isn't counted.
    fs::remove_dir_all(root)
}

/// Add each file under `folder` to `files`, without following links.
fn collect_files(folder: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            already_gone(collect_files(&entry.path(), files))?;
        } else if kind.is_file() {
            files.push(entry.path());
        }
    }
    Ok(())
}

/// `removed`, where what was already absent counts as removed.
fn already_gone(removed: io::Result<()>) -> io::Result<()> {
    match removed {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

#[cfg(test)]
#[path = "counted_removal_tests.rs"]
mod tests;
