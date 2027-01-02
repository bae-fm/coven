//! The downloads the app asked for (§17.8): each a group of files that the
//! app names, to pin or to move to this device, in the order asked, until it
//! finishes or the app cancels it. What a try left is the download's state,
//! its pending record and its wait, which change together here. Which one
//! runs is this process's alone (`memory_facts.rs`).

use crate::FileRef;
use coven_database_base::file_table::Record;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::{DbError, DownloadId, PendingValue, RetrySubject, RetryWait};
use coven_foundation::files::RelativePath;
use coven_foundation::id_source::FileId;
use sqlive::rusqlite::params;
use std::path::{Path, PathBuf};

/// What a download does with its files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownloadKind {
    /// Keeps them whole on this device (§17.8).
    Pin,
    /// Brings them back to this device, into a folder that the person picked
    /// (§17.3).
    Move,
}

coven_foundation::column_names!(DownloadKind, "download kind", {
    Pin => "pin",
    Move => "move",
});

/// What a download's last try left, as `coven_downloads.state` holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownloadState {
    /// Nothing: it waits for its turn, or runs.
    Queued,
    /// A failure that clears by itself: it waits for its next try.
    Retrying,
    /// The computer that keeps the store can't read one of its originals
    /// (§20.3): it waits for that one, and the downloads behind it go on.
    OriginalUnavailable,
    /// A failure that trying again can't clear: it waits for the app.
    Failed,
}

coven_foundation::column_names!(DownloadState, "download state", {
    Queued => "queued",
    Retrying => "retrying",
    OriginalUnavailable => "original_unavailable",
    Failed => "failed",
});

/// One download, as the worker that runs it reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct Download {
    /// Its identity, never another download's.
    pub id: DownloadId,
    /// The app's name for its group of files.
    pub name: String,
    /// What its last try left.
    pub state: DownloadState,
    /// Whether nothing answered the last try of a download that waits for an
    /// original.
    pub unanswered: bool,
    /// The persisted wait after that try, if it armed one (§6.7).
    pub retry: Option<RetryWait>,
    /// What it does, with its files in the order the app named them.
    pub work: DownloadWork,
}

/// What a download does, with its files.
#[derive(Clone, Debug, PartialEq)]
pub enum DownloadWork {
    /// Pins these files.
    Pin(Vec<FileId>),
    /// Brings files back to this device.
    Move {
        /// The folder that the person picked.
        folder: PathBuf,
        /// Each file, with its path below the folder.
        files: Vec<(FileId, RelativePath)>,
    },
}

impl DownloadWork {
    /// What kind of download it is.
    pub fn kind(&self) -> DownloadKind {
        match self {
            Self::Pin(_) => DownloadKind::Pin,
            Self::Move { .. } => DownloadKind::Move,
        }
    }

    /// Its files, in the order the app named them.
    pub fn files(&self) -> Vec<FileId> {
        match self {
            Self::Pin(files) => files.clone(),
            Self::Move { files, .. } => files.iter().map(|(file, _)| *file).collect(),
        }
    }

    fn folder(&self) -> Option<&Path> {
        match self {
            Self::Pin(_) => None,
            Self::Move { folder, .. } => Some(folder),
        }
    }
}

/// Every download, in queue order.
pub fn read(db: &StoreSql) -> Result<Vec<Download>, DbError> {
    db.query(
        "SELECT id,name,kind,state,unanswered,folder FROM coven_downloads ORDER BY position",
        [],
        read_row,
    )?
    .into_iter()
    .map(|row| decode(db, row))
    .collect()
}

/// The download `name`, if the app asked for one that hasn't ended.
pub fn find(db: &StoreSql, name: &str) -> Result<Option<Download>, DbError> {
    db.query(
        "SELECT id,name,kind,state,unanswered,folder FROM coven_downloads WHERE name=?1",
        [name],
        read_row,
    )?
    .pop()
    .map(|row| decode(db, row))
    .transpose()
}

/// Whether the download `id` is still asked for.
pub fn asked(db: &StoreSql, id: DownloadId) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM coven_downloads WHERE id=?1)", [id], |r| {
        r.get(0)
    })?)
}

/// Whether `download` waits for its turn or runs, and so needs nothing from
/// an app that asks for it again. A run keeps the state that the last try left.
fn on_its_way(db: &StoreSql, download: &Download) -> Result<bool, DbError> {
    Ok(match download.state {
        DownloadState::Queued => true,
        DownloadState::Failed => false,
        DownloadState::Retrying | DownloadState::OriginalUnavailable => db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_running_download WHERE download=?1)",
            [download.id],
            |r| r.get(0),
        )?,
    })
}

type Row = (DownloadId, String, DownloadKind, DownloadState, bool, Option<Vec<u8>>);

fn read_row(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<Row> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
}

fn decode(
    db: &StoreSql,
    (id, name, kind, state, unanswered, folder): Row,
) -> Result<Download, DbError> {
    let files = db.query(
        "SELECT file,path FROM _coven_download_files WHERE download=?1 ORDER BY number",
        [id],
        |r| Ok((r.get::<_, FileId>(0)?, r.get::<_, Option<String>>(1)?)),
    )?;
    let work = match (kind, folder) {
        (DownloadKind::Pin, None) => {
            DownloadWork::Pin(files.into_iter().map(|(file, _)| file).collect())
        }
        (DownloadKind::Move, Some(folder)) => DownloadWork::Move {
            folder: coven_database_base::user_file::decode_path(folder)?,
            files: files
                .into_iter()
                .map(|(file, path)| {
                    Ok((file, decode_names(&path.ok_or(DbError::DamagedDatabase)?)?))
                })
                .collect::<Result<_, DbError>>()?,
        },
        _ => return Err(DbError::DamagedDatabase),
    };
    let retry = coven_database_base::retry::find(db, RetrySubject::Download(id))?;
    Ok(Download { id, name, state, unanswered, retry, work })
}

/// A path below the picked folder, from the JSON array of names
/// `_coven_download_files.path` holds.
fn decode_names(path: &str) -> Result<RelativePath, DbError> {
    let names: Vec<String> =
        serde_json::from_str(path).map_err(|_damaged| DbError::DamagedDatabase)?;
    RelativePath::new(names).map_err(|_empty| DbError::DamagedDatabase)
}

/// Ask to pin the files `records` under `name`. A download of that name that
/// is queued or runs stays as it is; one that waits or failed becomes this pin at its
/// place: a pin's partial downloads go for the files that this one doesn't
/// name, and a move loses the copies it made with its link to them
/// (`folder_copies.rs`).
pub fn ask_pin(db: &StoreSql, name: &str, records: &[Record]) -> Result<(), DbError> {
    let busy = busy(db, DownloadKind::Pin)?;
    let (position, pinned) = match find(db, name)? {
        None => (None, Vec::new()),
        Some(download) if on_its_way(db, &download)? => return Ok(()),
        Some(download) => (
            Some(take_out(db, &download)?),
            match download.work {
                DownloadWork::Pin(files) => files,
                DownloadWork::Move { .. } => Vec::new(),
            },
        ),
    };
    let work = DownloadWork::Pin(records.iter().map(|record| record.id).collect());
    add(db, name, position, &work, records, busy)?;
    drop_partials(db, &pinned)
}

/// Ask to bring the files `records`, each to its path below the folder of
/// `work`, back to this device under `name`. A move of that name that is
/// queued or runs stays as it is. A pin, or a move that waits or failed, becomes this
/// move at its place; a pin's partial downloads go.
pub fn ask_move(
    db: &StoreSql,
    name: &str,
    work: &DownloadWork,
    records: &[Record],
) -> Result<(), DbError> {
    let busy = busy(db, DownloadKind::Move)?;
    let position = match find(db, name)? {
        None => None,
        Some(download) => match &download.work {
            DownloadWork::Move { .. } if on_its_way(db, &download)? => return Ok(()),
            // The same move goes on from the bytes it has.
            had @ DownloadWork::Move { .. } if had == work => return retry(db, &download),
            DownloadWork::Move { .. } => Some(take_out(db, &download)?),
            DownloadWork::Pin(files) => {
                let files = files.clone();
                let position = take_out(db, &download)?;
                drop_partials(db, &files)?;
                Some(position)
            }
        },
    };
    add(db, name, position, work, records, busy)
}

/// Delete `download`'s row, and with it its files, record and wait, and return
/// its position. Its row among the transfers stays, unfinished, as a cancelled
/// download's does.
fn take_out(db: &StoreSql, download: &Download) -> Result<i64, DbError> {
    db.query("DELETE FROM coven_downloads WHERE id=?1 RETURNING position", [download.id], |r| {
        r.get(0)
    })?
    .pop()
    .ok_or(DbError::Invariant { what: "a download taken out is in the queue" })
}

/// Queue the download `name`, at `position` or behind the rest. `busy` says
/// whether a download of its kind was queued or retrying before the app asked.
fn add(
    db: &StoreSql,
    name: &str,
    position: Option<i64>,
    work: &DownloadWork,
    records: &[Record],
    busy: bool,
) -> Result<(), DbError> {
    begin_transfer(db, work.kind(), name, busy)?;
    let id: DownloadId = db.query_row(
        "INSERT INTO coven_downloads(name,kind,position,state,folder)
         VALUES(?1,?2,coalesce(?3,(SELECT coalesce(max(position),0)+1 FROM coven_downloads)),
             'queued',?4)
         RETURNING id",
        params![
            name,
            work.kind(),
            position,
            work.folder().map(coven_foundation::files::path_bytes),
        ],
        |r| r.get(0),
    )?;
    let paths: Vec<Option<String>> = match work {
        DownloadWork::Pin(files) => vec![None; files.len()],
        DownloadWork::Move { files, .. } => files
            .iter()
            .map(|(_, path)| {
                serde_json::to_string(&path.names().collect::<Vec<_>>())
                    .map(Some)
                    .map_err(DbError::StateEncoding)
            })
            .collect::<Result<_, _>>()?,
    };
    for (number, (record, path)) in records.iter().zip(paths).enumerate() {
        db.execute(
            "INSERT INTO _coven_download_files(download,number,file,path,size)
             VALUES(?1,?2,?3,?4,?5)",
            params![
                id,
                number as i64,
                record.id,
                path,
                coven_database_base::sqlite::integer("file size", record.size)?,
            ],
        )?;
    }
    Ok(())
}

/// Cancel the download `name`: a pin's partial downloads go, and so do the
/// copies of a move, which no longer name it. Returns whether the app had
/// asked for one.
pub fn cancel(db: &StoreSql, name: &str) -> Result<bool, DbError> {
    let Some(download) = find(db, name)? else {
        return Ok(false);
    };
    db.execute("DELETE FROM coven_downloads WHERE id=?1", [download.id])?;
    if let DownloadWork::Pin(files) = &download.work {
        drop_partials(db, files)?;
    }
    Ok(true)
}

/// End `download`'s wait and failure: it takes its turn again, with the
/// bytes it has.
pub fn retry(db: &StoreSql, download: &Download) -> Result<(), DbError> {
    let kind = download.work.kind();
    begin_transfer(db, kind, &download.name, busy(db, kind)?)?;
    coven_database_base::retry::clear(db, RetrySubject::Download(download.id))?;
    coven_database_base::pending::clear_download(db, download.id)?;
    db.execute(
        "UPDATE coven_downloads SET state='queued',file=NULL,unanswered=0 WHERE id=?1",
        [download.id],
    )?;
    Ok(())
}

/// Record what a failed try of the download `id` left: its state, the file it
/// failed on, its record, and its next wait when it has one. Nothing when the
/// app no longer asks for it. Returns whether it does. A failed move's copies
/// lose their link to it, and the removals take them.
///
/// A try that nothing answered says nothing of the original that a download
/// waits for: such a one keeps its state, its file and its record, and only
/// its wait changes.
pub fn fail<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    id: DownloadId,
    failure: &DownloadFailure<P>,
) -> Result<bool, DbError> {
    if let DownloadLeft::Unanswered(wait) = &failure.left {
        let waits_for_original = db.execute(
            "UPDATE coven_downloads SET unanswered=1
             WHERE id=?1 AND state='original_unavailable'",
            [id],
        )?;
        if waits_for_original > 0 {
            coven_database_base::retry::save(db, RetrySubject::Download(id), wait)?;
            return Ok(true);
        }
    }
    let updated = db.execute(
        "UPDATE coven_downloads SET state=?2,file=?3,unanswered=0 WHERE id=?1",
        (id, failure.left.state(), failure.file),
    )?;
    if updated == 0 {
        return Ok(false);
    }
    if matches!(failure.left, DownloadLeft::Failed) {
        crate::files::folder_copies::unlink(db, id)?;
    }
    coven_database_base::retry::save_failure(
        db,
        call,
        &failure.record,
        RetrySubject::Download(id),
        failure.left.retry(),
    )?;
    Ok(true)
}

/// What a failed try of a download leaves.
#[derive(Clone, Debug)]
pub struct DownloadFailure<P> {
    /// Whether and when the download is tried again.
    pub left: DownloadLeft,
    /// The file it failed on, when one file's download failed.
    pub file: Option<FileId>,
    /// Why, as sync records it.
    pub record: P,
}

/// What a failed try leaves of a download.
#[derive(Clone, Copy, Debug)]
pub enum DownloadLeft {
    /// The failure can clear by itself: the next try comes after this wait.
    Retrying(RetryWait),
    /// Nothing answered the try, which can clear by itself too: the next try
    /// comes after this wait.
    Unanswered(RetryWait),
    /// The computer that keeps the store can't read an original (§20.3): the
    /// next try for it comes after this wait.
    OriginalUnavailable(RetryWait),
    /// Trying again can't help: it waits for the app.
    Failed,
}

impl DownloadLeft {
    /// The state that says so in `coven_downloads`, of a download that waits
    /// for no original.
    fn state(&self) -> DownloadState {
        match self {
            Self::Retrying(_) | Self::Unanswered(_) => DownloadState::Retrying,
            Self::OriginalUnavailable(_) => DownloadState::OriginalUnavailable,
            Self::Failed => DownloadState::Failed,
        }
    }

    /// The wait for the next try, unless the app must ask for it.
    fn retry(&self) -> Option<&RetryWait> {
        match self {
            Self::Retrying(wait) | Self::Unanswered(wait) | Self::OriginalUnavailable(wait) => {
                Some(wait)
            }
            Self::Failed => None,
        }
    }
}

/// The download `download` is done, in the write that pins its files or
/// switches them to this device: it leaves the queue, finished.
pub fn finish(db: &StoreSql, download: &Download) -> Result<(), DbError> {
    transfer_finished(db, download.work.kind().name(), &download.name)?;
    db.execute("DELETE FROM coven_downloads WHERE id=?1", [download.id])?;
    Ok(())
}

/// End every download: this computer keeps the store from here on, and has
/// each file already (§20.3).
pub fn end_all(db: &StoreSql) -> Result<(), DbError> {
    db.execute("DELETE FROM coven_downloads", [])?;
    Ok(())
}

/// Record the partial downloads of `files` for removal, but not one that
/// another pin, the app's or one coven keeps itself, still goes on from.
pub fn drop_partials(db: &StoreSql, files: &[FileId]) -> Result<(), DbError> {
    for &file in files {
        if pin_asked(db, file)? {
            continue;
        }
        let Some(record) = Record::read(db, file)? else {
            // Its record took the partial with it.
            continue;
        };
        let file = FileRef::of(record)?;
        if let crate::FilePlace::Cloud { .. } = file.place() {
            let object = crate::files::cache_records::object_path_of(&file)?;
            crate::files::cache_records::remove_partial(db, file.namespace(), &object)?;
        }
    }
    Ok(())
}

/// Whether a pin of `file` is still asked for, by the app or by coven itself
/// for a file kept here.
pub fn pin_asked(db: &StoreSql, file: FileId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_download_files AS f
             JOIN coven_downloads AS d ON d.id=f.download
             WHERE f.file=?1 AND d.kind='pin')
         OR EXISTS(SELECT 1 FROM _coven_pin_requests WHERE file=?1)",
        [file],
        |r| r.get(0),
    )?)
}

/// Whether the app has paused downloads.
pub fn paused(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_download_pause)", [], |r| r.get(0))?)
}

/// Set whether downloads are paused.
pub fn set_paused(db: &StoreSql, paused: bool) -> Result<(), DbError> {
    if paused {
        db.execute(
            "INSERT INTO _coven_download_pause(paused) VALUES(1) ON CONFLICT DO NOTHING",
            [],
        )?;
    } else {
        db.execute("DELETE FROM _coven_download_pause", [])?;
    }
    Ok(())
}

/// Whether a download of `kind` is queued, runs or waits for its next try. One
/// that failed or waits for an original leaves its kind idle.
fn busy(db: &StoreSql, kind: DownloadKind) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM coven_downloads
             WHERE kind=?1 AND state IN ('queued','retrying'))
         OR EXISTS(SELECT 1 FROM _coven_running_download AS r
             CROSS JOIN coven_downloads AS d ON d.id=r.download
             WHERE d.kind=?1)",
        [kind],
        |r| r.get(0),
    )?)
}

/// The download `name` of `kind` begins. When its kind wasn't `busy`, the
/// kind was idle, and its earlier transfers go.
fn begin_transfer(
    db: &StoreSql,
    kind: DownloadKind,
    name: &str,
    busy: bool,
) -> Result<(), DbError> {
    if !busy {
        db.execute("DELETE FROM _coven_transfers WHERE kind=?1", [kind])?;
    }
    db.execute(
        "INSERT INTO _coven_transfers(kind,name) VALUES(?1,?2)
         ON CONFLICT(kind,name) DO UPDATE SET finished=0",
        (kind, name),
    )?;
    Ok(())
}

/// The transfer `name` of `kind` finished, as `_coven_transfers` names both.
pub fn transfer_finished(db: &StoreSql, kind: &str, name: &str) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_transfers(kind,name,finished) VALUES(?1,?2,1)
         ON CONFLICT(kind,name) DO UPDATE SET finished=1",
        (kind, name),
    )?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO coven_downloads(name,kind,position,state,folder)
             SELECT 'download_' || i,CASE WHEN i%2=0 THEN 'pin' ELSE 'move' END,i,
                 CASE WHEN i%4<2 THEN 'queued' ELSE 'retrying' END,
                 CASE WHEN i%2=1 THEN x'2F' END FROM fixture;
         INSERT INTO _coven_download_files(download,number,file,size)
             SELECT i,0,'file_' || i,1 FROM fixture;
         INSERT INTO _coven_transfers(kind,name) SELECT 'pin','download_' || i FROM fixture;
         INSERT INTO _coven_download_pause(paused) VALUES(1);",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement
/// as written.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "domains/src/files/file_downloads.rs",
            "SELECT EXISTS(SELECT 1 FROM _coven_download_pause)",
            "_coven_download_pause",
        ) => Some("the pause table holds at most one row"),
        (
            "domains/src/files/file_downloads.rs",
            "SELECT id,name,kind,state,unanswered,folder FROM coven_downloads ORDER BY position",
            "coven_downloads",
        ) => Some("the worker reads its whole queue in order"),
        (
            "domains/src/files/file_downloads.rs",
            "DELETE FROM coven_downloads",
            "coven_downloads",
        ) => Some("this computer keeping the store ends every download"),
        (
            "domains/src/files/file_downloads.rs",
            "SELECT EXISTS(SELECT 1 FROM coven_downloads WHERE kind=?1 AND state IN ('queued','retrying')) OR EXISTS(SELECT 1 FROM _coven_running_download AS r CROSS JOIN coven_downloads AS d ON d.id=r.download WHERE d.kind=?1)",
            "r",
        ) => Some("the process runs at most one download"),
        (
            "app_triggers.rs",
            "UPDATE coven_downloads SET state=state,file=file,unanswered=unanswered"
            | "DELETE FROM coven_downloads",
            "coven_downloads",
        ) => Some("coven only prepares it, to check the app's triggers on the table"),
        _ => None,
    }
}
