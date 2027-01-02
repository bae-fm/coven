//! The downloads the app asked for (§17.8, api.md E4), kept as a table that
//! the app's local triggers can follow (§9.4), as they follow
//! `coven_upload_queue`.
//!
//! One download is a group of files that the app names: a pin, which keeps
//! its files whole on this device, or a move, which brings them back to this
//! device into a folder that the person picked (§17.3). Its row lasts from
//! the write that asks for it to the one that finishes or cancels it, and
//! its `position` is its place in the queue, in the order asked. `state` says
//! what the last try left: `queued` with nothing recorded, `retrying` while
//! it waits for its next try, `original_unavailable` while the computer that
//! keeps the store can't read an original, and `failed`. `file` is the file
//! that the last try failed on. A try that gets no answer says nothing of the
//! original that a download waits for, so its state and its file stay, and
//! `unanswered` says that nothing answered the last try. Whether a download
//! runs is not here: that is this process's (`_coven_running_download`), and
//! `coven_download_phases` says it.
//!
//! An id is never reused, so a wait, a record and a copy that name a download
//! are never a later one's.

/// The table of downloads, which the app's triggers may follow.
pub const DOWNLOADS: &str = "coven_downloads";

/// The table and its index, as every store holds them.
pub(crate) const TABLE: &str = "CREATE TABLE coven_downloads (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL CHECK(kind IN ('pin','move')),
        position INTEGER NOT NULL UNIQUE,
        state TEXT NOT NULL CHECK(state IN ('queued','retrying','original_unavailable','failed')),
        file TEXT,
        folder BLOB,
        unanswered INTEGER NOT NULL DEFAULT 0 CHECK(unanswered IN (0,1)),
        CHECK((kind='move')=(folder IS NOT NULL)),
        CHECK(state!='queued' OR file IS NULL),
        CHECK(unanswered=0 OR state='original_unavailable')
    ) STRICT;
    CREATE INDEX _coven_downloads_kind ON coven_downloads(kind,state);";
