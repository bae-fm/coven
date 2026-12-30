//! Which slots a device's next snapshot file covers, and which files its
//! announcement names beside it (coven.md §16.2).

use crate::sequence::SnapshotFile;
use coven_foundation::id_source::DeviceId;
use std::collections::BTreeSet;

/// A file that the next one could replace stays named once the two together
/// list more than one in this many of the audience's records.
const JOINED_SHARE: u64 = 100;
/// The files of a snapshot list at most this many rows for each record of the
/// audience. A new device reads them all.
const ROWS_FOR_EACH_RECORD: u64 = 2;

/// The newest snapshot of an audience, which a device adds a file to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EarlierSnapshot {
    /// The last slot that it covers.
    pub covers: u64,
    /// Its files, in an announcement's order.
    pub files: Vec<SnapshotFile>,
    /// Which of its files the device may not name again, by their devices and
    /// numbers: one whose key is another than it has to be, and one that storage
    /// lost.
    pub barred: BTreeSet<(DeviceId, u64)>,
}

impl EarlierSnapshot {
    /// Its whole file, the newest when it has several.
    pub fn whole(&self) -> &SnapshotFile {
        let whole = self.files.iter().filter(|file| file.after == 0);
        whole.max_by_key(|file| file.through).expect("a snapshot has a whole file")
    }

    /// The slot that the device's next file starts after: 0 for a whole file.
    ///
    /// `changed` is how many rows changed since the snapshot, and `made` how many
    /// were made since its whole file. The audience's records are those rows and
    /// the ones that the whole file lists. The file takes the place of the newest files that
    /// list no more rows than it does. It is whole when the files would list too
    /// many rows together, or when the device may not name one of them.
    pub fn next_after(&self, changed: u64, made: u64) -> u64 {
        let records = self.whole().rows.saturating_add(made);
        let mut rows = changed;
        let mut stay = self.files.as_slice();
        while let [before @ .., last] = stay {
            let joined = rows.saturating_add(last.rows);
            if last.after == 0 || last.rows > rows || joined.saturating_mul(JOINED_SHARE) > records
            {
                break;
            }
            rows = joined;
            stay = before;
        }
        let after = stay.last().map_or(0, |last| last.through);
        // The files that aren't inside the new one stay named beside it.
        let named = || self.files.iter().filter(|file| file.after < after);
        let listed = named().fold(rows, |sum, file| sum.saturating_add(file.rows));
        let whole = listed > records.saturating_mul(ROWS_FOR_EACH_RECORD)
            || named().any(|file| self.barred.contains(&(file.device, file.number)));
        if whole {
            0
        } else {
            after
        }
    }
}

/// The files that a device announces with its own, `file`, in an announcement's
/// order: `file` and those of the newest snapshot's, `earlier`, that aren't
/// inside it (`SnapshotChoice.choose`).
pub fn beside(earlier: &[SnapshotFile], file: SnapshotFile) -> Vec<SnapshotFile> {
    let mut files: Vec<_> =
        earlier.iter().filter(|earlier| !earlier.inside(&file)).cloned().collect();
    files.push(file);
    files.sort_by_key(SnapshotFile::place);
    files
}

impl SnapshotFile {
    /// Whether each of its slots is among those of `other`.
    pub fn inside(&self, other: &Self) -> bool {
        other.after <= self.after && self.through <= other.through
    }
}

#[cfg(test)]
#[path = "next_file_tests.rs"]
mod tests;
