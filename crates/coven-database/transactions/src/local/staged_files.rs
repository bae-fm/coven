//! App bytes staged before the write that puts them in rows (§17.2).

use crate::local::file_write::StagedFile;
use coven_database_domains::files::file_removals::OwnedFile;
use std::sync::Arc;

/// App bytes `stage_files` wrote to coven's copies of them, under names
/// reserved in this store, with what its batch returned, until a write puts
/// them in rows (§17.2). It holds nothing close waits for. Dropped
/// uncommitted, or after the store closes, its names go free, and the next
/// write or open removes the bytes.
pub struct StagedFiles<T> {
    /// The names the store that staged these files reserves.
    reserved: Arc<coven_database_domains::files::reserved_names::ReservedNames>,
    names: Vec<OwnedFile>,
    files: Vec<StagedFile>,
    /// The value the batch returned.
    value: Option<T>,
}

impl<T> StagedFiles<T> {
    /// `files` staged under `names`, which `reserved` holds, with what their
    /// batch returned.
    pub fn new(
        reserved: Arc<coven_database_domains::files::reserved_names::ReservedNames>,
        names: Vec<OwnedFile>,
        files: Vec<StagedFile>,
        value: T,
    ) -> Self {
        Self { reserved, names, files, value: Some(value) }
    }

    /// The names reserved for these files' copies.
    pub fn names(&self) -> &[OwnedFile] {
        &self.names
    }

    /// The files, their reserved names and the batch's value, for the write
    /// taking them; dropping what is left releases nothing.
    pub fn take(mut self) -> (Vec<StagedFile>, Vec<OwnedFile>, T) {
        let value = self.value.take().expect("staged files are taken once");
        (std::mem::take(&mut self.files), std::mem::take(&mut self.names), value)
    }
}

impl<T> std::fmt::Debug for StagedFiles<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedFiles").field("files", &self.files.len()).finish_non_exhaustive()
    }
}

impl<T> Drop for StagedFiles<T> {
    fn drop(&mut self) {
        self.reserved.release(&self.names);
    }
}
