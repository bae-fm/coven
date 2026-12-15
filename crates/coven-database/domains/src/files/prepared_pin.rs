//! A pin prepared before the write that commits it (§17.8).

use crate::files::file_removals::OwnedFile;
use crate::FileRef;
use coven_foundation::files::FileName;
use std::sync::Arc;

/// Files ready to pin in one write (§17.8). It holds nothing close waits
/// for. Dropped uncommitted, or after the store closes, its copies' names go
/// free, and the next write or open removes their bytes.
pub struct PreparedPin {
    /// The names the store that prepared the pin reserves.
    reserved: Arc<crate::files::reserved_names::ReservedNames>,
    /// Each file's whole copy, under the name reserved for it.
    copies: Vec<(FileRef, FileName)>,
    /// Files a checked whole copy of which was already kept when prepared.
    kept: Vec<FileRef>,
}

impl PreparedPin {
    /// A pin of `copies`, each under a name `reserved` holds, and of `kept`.
    pub fn new(
        reserved: Arc<crate::files::reserved_names::ReservedNames>,
        copies: Vec<(FileRef, FileName)>,
        kept: Vec<FileRef>,
    ) -> Self {
        Self { reserved, copies, kept }
    }

    /// The names reserved for its copies.
    pub(crate) fn names(&self) -> impl Iterator<Item = OwnedFile> + '_ {
        self.copies.iter().map(|(_, name)| OwnedFile::Cached(name.clone()))
    }

    /// Its copies and kept files, for the write committing them; dropping
    /// what is left releases nothing.
    pub fn take(mut self) -> (Vec<(FileRef, FileName)>, Vec<FileRef>) {
        (std::mem::take(&mut self.copies), std::mem::take(&mut self.kept))
    }
}

impl std::fmt::Debug for PreparedPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedPin")
            .field("copies", &self.copies.len())
            .field("kept", &self.kept.len())
            .finish_non_exhaustive()
    }
}

impl Drop for PreparedPin {
    fn drop(&mut self) {
        self.reserved.release(self.names());
    }
}
