//! How far the transfers and the sync pass of this process have got (E5,
//! E7, E8): progress this process holds in memory, beside the views that say
//! which files are in flight and what the pass moved.
use crate::*;

impl CovenHandle {
    /// How far each file this process is sending has got, by file: every
    /// one being sent first, then each change as its bytes go, until the
    /// store closes (E7). The files are the ones `coven_sending` lists.
    pub fn subscribe_upload_transfers(&self) -> TransferWatch {
        self.database.uploads_in_flight().subscribe()
    }

    /// How far each file this process is downloading whole has got, by file,
    /// for a pin or a move to this device: every one being downloaded first,
    /// then each change as its bytes arrive, until the store closes (E8).
    /// The files are the ones `coven_downloading` lists.
    pub fn subscribe_download_transfers(&self) -> TransferWatch {
        self.database.downloads_in_flight().subscribe()
    }

    /// How far the running sync pass has got with what it moved last: the
    /// bytes sent of the slot it claimed, or the slots read and applied once
    /// it knows where they end. As it stands first, then each change, until
    /// the store closes (E5). `coven_sync_status.moved` says what the pass
    /// moved.
    pub fn subscribe_pass_progress(&self) -> PassProgressWatch {
        self.database.pass_progress().subscribe()
    }
}
