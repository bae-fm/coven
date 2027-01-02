//! The app's downloads as steps of its write (§17.8): asking for one,
//! cancelling or retrying it, the pause, and the write that finishes one,
//! whose files it pins or switches to this device together (§17.3).

use super::{device_only::permitted, DeviceOnlyCopy, FileWrite};
use coven_database_base::file_location::Place;
use coven_database_base::file_table::Record;
use coven_database_base::{DbError, DownloadId};
use coven_database_domains::files::{file_downloads, folder_copies};
use coven_database_domains::DownloadWork;
use coven_foundation::id_source::FileId;

impl FileWrite<'_> {
    /// Ask for the download `name` of these files (§17.8). Each must be in
    /// the cloud (`NotInCloud`) and named once (`RepeatedFile`), and for a
    /// move one that this device may switch to itself (`permitted`). The
    /// computer that keeps the store has them already (`StoredHere`, §20.3).
    pub fn ask_download(&self, name: &str, work: &DownloadWork) -> Result<(), DbError> {
        let db = self.database;
        let mut records: Vec<Record> = Vec::new();
        for file in work.files() {
            if records.iter().any(|record| record.id == file) {
                return Err(DbError::RepeatedFile { file });
            }
            records.push(match work {
                DownloadWork::Pin(_) => self.pinnable(file)?,
                DownloadWork::Move { .. } => {
                    permitted(db, self.call, self.files.schema, self.files.device, file)?
                }
            });
        }
        match work {
            DownloadWork::Pin(_) => file_downloads::ask_pin(db, name, &records),
            DownloadWork::Move { .. } => file_downloads::ask_move(db, name, work, &records),
        }
    }

    /// The record of `file`, which a pin keeps whole: one in the cloud.
    fn pinnable(&self, file: FileId) -> Result<Record, DbError> {
        let record = Record::read(self.database, file)?.ok_or(DbError::FileAbsent { file })?;
        coven_database_base::keeping::refuse(self.database, file)?;
        if !matches!(record.place, Place::Cloud(_)) {
            return Err(DbError::NotInCloud { file });
        }
        Ok(record)
    }

    /// Cancel the download `name`, and return whether there was one.
    pub fn cancel_download(&self, name: &str) -> Result<bool, DbError> {
        file_downloads::cancel(self.database, name)
    }

    /// End the wait or the failure of the download `name`, and return its id
    /// when it had one.
    pub fn retry_download(&self, name: &str) -> Result<Option<DownloadId>, DbError> {
        let waiting = file_downloads::find(self.database, name)?
            .filter(|download| download.state != coven_database_domains::DownloadState::Queued);
        let Some(download) = waiting else {
            return Ok(None);
        };
        file_downloads::retry(self.database, &download)?;
        Ok(Some(download.id))
    }

    /// End the failure of each download that failed, and return their ids.
    pub fn retry_failed_downloads(&self) -> Result<Vec<DownloadId>, DbError> {
        let mut retried = Vec::new();
        for download in file_downloads::read(self.database)? {
            if download.state == coven_database_domains::DownloadState::Failed {
                file_downloads::retry(self.database, &download)?;
                retried.push(download.id);
            }
        }
        Ok(retried)
    }

    /// Persist whether the app paused downloads.
    pub fn set_downloads_paused(&self, paused: bool) -> Result<(), DbError> {
        file_downloads::set_paused(self.database, paused)
    }

    /// Finish the download `download` in this write, if the app still asks
    /// for it, and return whether it does: pin the files of a pin from
    /// `prepared`, or switch the files of a move, which has none, to the
    /// copies it placed.
    pub fn finish_download(
        &self,
        download: &coven_database_domains::Download,
        prepared: Option<coven_database_domains::PreparedPin>,
    ) -> Result<bool, DbError> {
        let db = self.database;
        if !file_downloads::asked(db, download.id)? {
            return Ok(false);
        }
        match prepared {
            Some(prepared) => self.pin(prepared)?,
            None => self.switch_to_copies(download)?,
        }
        file_downloads::finish(db, download)?;
        Ok(true)
    }

    /// Switch each file of the move `download` to this device only, off its
    /// stored bytes, in this write (§17.3). Each must still be permitted, and
    /// its record must still name the bytes its copy holds: a file another
    /// device's switch took off them meanwhile is `NotInCloud`.
    fn switch_to_copies(&self, download: &coven_database_domains::Download) -> Result<(), DbError> {
        let db = self.database;
        let mut copies = folder_copies::made(db, download.id)?;
        for file in download.work.files() {
            let index = copies
                .iter()
                .position(|copy| copy.copy.file == file && copy.placed.is_some())
                .ok_or(DbError::Invariant { what: "a move places each copy before its switch" })?;
            let copy = copies.swap_remove(index);
            let placed =
                copy.placed.ok_or(DbError::Invariant { what: "the copy found is a placed one" })?;
            let record = permitted(db, self.call, self.files.schema, self.files.device, file)?;
            if record.hash != Some(placed.hashes.content) {
                return Err(DbError::NotInCloud { file });
            }
            coven_database_base::file_table::device_only(db, file, self.files.device)?;
            self.files.local.borrow_mut().push(DeviceOnlyCopy {
                file,
                path: copy.copy.path,
                hashes: placed.hashes,
            });
        }
        Ok(())
    }
}
