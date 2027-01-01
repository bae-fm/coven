//! Pending deletion remains durable until both the bytes and their record are gone.
//!
//! The transaction that ends a file's last reference records it in
//! `_coven_file_removals`. Its bytes go only after that writer is released,
//! so a stalled disk holds back no app write; then its record goes, under the
//! writer (§21.2, Appendix C.3). A crash between them leaves the record, and the next
//! open removes the bytes the same way, from that list rather than a scan.
//! A staged copy's staging folder goes with its last copy, also before the
//! record, so the next removal finds an empty one again.
//! On the computer that keeps the store, an object's path in the store's
//! folder is recorded before the object is made, and the write that names the
//! object in a file's record clears it (§20.3).
//! A cache range being written is recorded in `_coven_cache_writes` instead,
//! which no removal here reads until opening finds it abandoned.
//!
//! Copies coven writes into a folder the person picked follow the same
//! steps from `_coven_copies`: one whose switch lost goes after the write
//! that found it lost, and one a call left unswitched goes as that call
//! fails, or at the next open after a crash (§17.3). A copy goes only while
//! it is as coven left it, and a folder coven made only while it is empty.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_foundation::files::StoreDirAccess;
use std::collections::BTreeSet;

use coven_database_base::internal_schema::FILE_NAMED_SQL;
use coven_database_base::DbError;
use coven_format::path::ObjectPath;
use coven_foundation::files::{
    FileArea, FileName, KeptStorage, KeptStorageError, MadeFolder, RecordedCopy, StagedName,
    StoreDir,
};
use coven_foundation::id_source::{canonical_uuid, DeviceId, ObjectId};
use std::borrow::Cow;

/// The removals to perform, or the failure choosing them.
pub type Chosen = Result<Vec<Released>, DbError>;

/// Choose, under the writer that just committed, every recorded removal
/// outside `active`, each copy whose switch lost, and each unswitched
/// copy that no reservation protects. Its read sees only committed records:
/// after a failed rollback the writer still holds a transaction and the read
/// is refused, so uncommitted records never name bytes to remove.
pub fn choose(
    writer: &StoreSql,
    call: &StoreCall<'_>,
    active: &BTreeSet<OwnedFile>,
    copy_is_protected: &dyn Fn(&str) -> bool,
) -> Chosen {
    coven_database_base::transaction_constants::read_with_constants(writer, call, || {
        let mut released = pending(writer, active)?;
        released.extend(copies(writer, &Copies::Settled(copy_is_protected))?);
        Ok(released)
    })
}

/// The copies at `paths` a call that is failing left unswitched, with the
/// folders it made for them, for that call to remove (§17.3).
pub fn choose_copies(writer: &StoreSql, call: &StoreCall<'_>, paths: &[String]) -> Chosen {
    coven_database_base::transaction_constants::read_with_constants(writer, call, || {
        copies(writer, &Copies::Of(paths))
    })
}

/// Which copies a removal takes.
pub enum Copies<'a> {
    /// Each copy whose switch lost, and each one a call left unswitched,
    /// failing or dropped, except those of the calls still running.
    Settled(&'a dyn Fn(&str) -> bool),
    /// These copies, which their failing call left unswitched.
    Of(&'a [String]),
}

/// The copies `which` names, then the folders coven made for them that no
/// other copy needs, innermost first, so each is emptied before its parent.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn copies(db: &StoreSql, which: &Copies<'_>) -> Chosen {
    type Row = (String, String, String, Option<i64>, Option<Vec<u8>>);
    let read = |r: &sqlive::rusqlite::Row<'_>| -> sqlive::rusqlite::Result<Row> {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
    };
    let rows: Vec<Row> = match which {
        Copies::Settled(copy_is_protected) => db
            .query(
                "SELECT path,temporary,state,size,modified_at FROM _coven_copies
                 WHERE state IN ('writing','placed','lost') ORDER BY path",
                [],
                read,
            )?
            .into_iter()
            .filter(|row| row.2 == "lost" || !copy_is_protected(&row.0))
            .collect(),
        Copies::Of(paths) => {
            let mut rows = Vec::new();
            for path in *paths {
                rows.extend(db.query(
                    "SELECT path,temporary,state,size,modified_at FROM _coven_copies
                     WHERE path=?1 AND state IN ('writing','placed')",
                    [path],
                    read,
                )?);
            }
            rows
        }
    };
    let chosen: BTreeSet<&str> = rows.iter().map(|row| row.0.as_str()).collect();
    let mut folders = BTreeSet::new();
    let mut released = Vec::new();
    for (path, temporary, state, size, modified_at) in &rows {
        let bytes = match (state.as_str(), size, modified_at) {
            ("writing", None, None) => CopyBytes::Temporary(temporary.into()),
            ("placed" | "lost", Some(size), Some(modified_at)) => CopyBytes::Placed {
                size: u64::try_from(*size).map_err(|_| DbError::DamagedDatabase)?,
                modified_at: coven_database_base::user_file::decode_time(modified_at)?,
            },
            _ => return Err(DbError::DamagedDatabase),
        };
        released.push(Released::Copy { path: path.clone(), state: state.clone(), bytes });
        for folder in db.query(
            "SELECT folder FROM _coven_copy_folders WHERE copy=?1 AND made=1",
            [path],
            |r| r.get::<_, String>(0),
        )? {
            let others =
                db.query("SELECT copy FROM _coven_copy_folders WHERE folder=?1", [&folder], |r| {
                    r.get::<_, String>(0)
                })?;
            if others.iter().all(|copy| chosen.contains(copy.as_str())) {
                folders.insert(folder);
            }
        }
    }
    let mut folders: Vec<String> = folders.into_iter().collect();
    folders.sort_by_key(|folder| std::cmp::Reverse(folder.len()));
    released.extend(folders.into_iter().map(Released::Folder));
    Ok(released)
}

/// The cache names among `paths` that a cache operation's committed
/// transaction just recorded for removal.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn choose_cache(paths: &[String]) -> Chosen {
    paths
        .iter()
        .map(|path| {
            Ok(Released::Owned(OwnedFile::Cached(
                FileName::new(path.clone()).map_err(|_| DbError::DamagedDatabase)?,
            )))
        })
        .collect()
}

/// A file coven keeps in the store's directory: what a removal record
/// names, and what a reservation holds back from removals.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OwnedFile {
    /// A staged copy of app bytes, in its staging's folder in `files`.
    Staged(StagedName),
    /// A cache file, or a range or pin being written, in `cache`.
    Cached(FileName),
    /// An object made for a file in the folder of a store that this computer
    /// keeps, in `storage` (§20.3).
    Stored {
        /// The device that stores it, which is this one as it made the object.
        uploader: DeviceId,
        /// The object's id.
        object: ObjectId,
    },
}

impl OwnedFile {
    /// The file a removal record names by `area` and `path`; anything else
    /// is damage.
    pub fn recorded(area: &str, path: &str) -> Result<Self, DbError> {
        match area {
            "files" => StagedName::parse(path).map(Self::Staged),
            "cache" => FileName::new(path).ok().map(Self::Cached),
            "storage" => path.split_once('/').and_then(|(uploader, object)| {
                let uploader = DeviceId(uploader.parse().ok()?);
                let object = ObjectId(canonical_uuid(object).ok()?);
                Some(Self::Stored { uploader, object })
            }),
            _ => None,
        }
        .ok_or(DbError::DamagedDatabase)
    }

    /// The area and path its removal record holds.
    pub fn record(&self) -> (&'static str, Cow<'_, str>) {
        match self {
            Self::Staged(name) => ("files", name.as_str().into()),
            Self::Cached(name) => ("cache", name.as_str().into()),
            Self::Stored { uploader, object } => {
                ("storage", super::cache_records::object_path(*uploader, *object).into())
            }
        }
    }
}

/// A committed removal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Released {
    /// Bytes in the store's directory. No row names them: the schema
    /// refuses to record a named path, or to name a recorded one.
    Owned(OwnedFile),
    /// A copy coven wrote at `path` in a folder the person picked, in the
    /// state its record was chosen in.
    /// A recorded copy to remove.
    /// A recorded copy to remove.
    Copy {
        /// The path.
        path: String,
        /// The state its record has.
        state: String,
        /// What the copy must hold to be removed.
        bytes: CopyBytes,
    },
    /// A folder coven made for copies that are all going.
    Folder(String),
}

/// A copy's bytes as its record says they are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyBytes {
    /// Still being written, at its temporary name.
    Temporary(std::path::PathBuf),
    /// At its path, with the size and modification time it had there.
    /// A copy placed with this size and modification time.
    /// A copy placed with this size and modification time.
    Placed {
        /// The size it was placed with.
        size: u64,
        /// The modification time recorded for it.
        modified_at: std::time::SystemTime,
    },
}

/// Every recorded removal outside `active`, the names a staging write or a
/// cache assembly still holds; the caller holds the writer and the set
/// `active` came from, so a reservation still holds its name or its
/// publication has committed and removed the record.
pub fn pending(db: &StoreSql, active: &BTreeSet<OwnedFile>) -> Chosen {
    let rows =
        db.query("SELECT path,area FROM _coven_file_removals ORDER BY area,path", [], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
    let mut released = Vec::new();
    for (path, area) in rows {
        let file = OwnedFile::recorded(&area, &path)?;
        if !active.contains(&file) {
            released.push(Released::Owned(file));
        }
    }
    Ok(released)
}

/// Remove released bytes while no database lock is held. Returns the files
/// whose bytes are gone, including ones already absent, and the failures,
/// whose records stay for the next attempt.
pub fn remove_bytes(
    directory: &StoreDir,
    storage: &KeptStorage,
    released: Vec<Released>,
) -> (Vec<Released>, Vec<DbError>) {
    let mut removed = Vec::new();
    let mut failures = Vec::new();
    for file in released {
        let result = match &file {
            Released::Owned(OwnedFile::Staged(name)) => directory.remove_staged(name),
            Released::Owned(OwnedFile::Cached(name)) => {
                directory.file(FileArea::Cache, name).remove()
            }
            Released::Owned(OwnedFile::Stored { uploader, object }) => {
                let path = ObjectPath::file(directory.id(), *uploader, *object);
                match storage.with_files(|files| files.remove(path.as_str())) {
                    Ok(()) => Ok(()),
                    // The person moved the store's folder away. Whether the
                    // object is in it shows once the folder is back.
                    Err(error @ KeptStorageError::Missing(_)) => {
                        tracing::warn!(%error, path = path.as_str(), "an object waits for its removal");
                        continue;
                    }
                    Err(error) => {
                        failures.push(error.into());
                        continue;
                    }
                }
            }
            Released::Copy { bytes: CopyBytes::Temporary(temporary), .. } => {
                RecordedCopy::writing(temporary.clone()).remove()
            }
            Released::Copy { path, bytes: CopyBytes::Placed { size, modified_at }, .. } => {
                RecordedCopy::placed(path.into(), *size, *modified_at).remove()
            }
            Released::Folder(folder) => MadeFolder::at(folder.into()).remove(),
        };
        match result {
            Ok(()) => removed.push(file),
            Err(error) => failures.push(error.into()),
        }
    }
    (removed, failures)
}

/// Record the cache range or file at `path` in the cache for removal once
/// the writer is free.
pub fn record_cached(db: &StoreSql, path: &str) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_file_removals(area,path) VALUES('cache',?1)", [path])?;
    Ok(())
}

/// Record the new name `path` in the files area for removal, unless a row
/// names it, returning whether it was recorded: a staging write reserves
/// it so a crash before its commit leaves nothing behind.
pub fn record_unnamed(db: &StoreSql, path: &str) -> Result<bool, DbError> {
    let recorded = db.execute(
        &format!(
            "INSERT INTO _coven_file_removals(path) SELECT ?1
             WHERE NOT {FILE_NAMED_SQL}"
        ),
        [path],
    )?;
    Ok(recorded == 1)
}

/// Record the new object `object` of `uploader`, this device, for removal from
/// the folder of the store that this computer keeps, unless a file's record
/// names it, returning whether it was recorded: a staging makes the object
/// next, so a crash before the write that names it leaves nothing behind.
pub fn record_unnamed_object(
    db: &StoreSql,
    uploader: DeviceId,
    object: ObjectId,
) -> Result<bool, DbError> {
    let recorded = db.execute(
        "INSERT INTO _coven_file_removals(area,path) SELECT 'storage',?1
         WHERE NOT EXISTS(SELECT 1 FROM _coven_stored_files WHERE device=?2 AND object=?3)
         ON CONFLICT DO NOTHING",
        (super::cache_records::object_path(uploader, object), uploader, object),
    )?;
    Ok(recorded == 1)
}

/// The object `object` of `uploader` is named by a file's record: its removal
/// record goes.
pub fn keep_object(db: &StoreSql, uploader: DeviceId, object: ObjectId) -> Result<(), DbError> {
    let stored = OwnedFile::Stored { uploader, object };
    let (area, path) = stored.record();
    keep(db, area, &path)
}

/// Record coven's copy at `path`, which nothing names any more, for
/// removal; one already recorded stays so.
pub fn record_released(db: &StoreSql, path: &str) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_file_removals(path) VALUES(?1) ON CONFLICT DO NOTHING", [path])?;
    Ok(())
}

/// The reserved name `path` in `area`'s bytes are kept: their removal
/// record goes before a row names them.
pub fn keep(db: &StoreSql, area: &str, path: &str) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_file_removals WHERE path=?1 AND area=?2", (path, area))?;
    Ok(())
}

/// Delete the records of files whose bytes are gone, in the writer's
/// transaction. A record already gone needs nothing.
pub fn forget(
    db: &StoreSql,
    call: &coven_database_base::store_call::StoreCall<'_>,
    removed: &[Released],
) -> Result<(), DbError> {
    #[cfg(not(any(test, feature = "test-utils")))]
    let _ = call;
    for file in removed {
        #[cfg(any(test, feature = "test-utils"))]
        call.write_checkpoint(coven_database_base::store_call::WriteCheckpoint::FileRemoved);
        match file {
            Released::Owned(file) => {
                let (area, path) = file.record();
                keep(db, area, &path)?;
            }
            Released::Copy { path, state, .. } => {
                crate::files::folder_copies::forget(db, path, state)?;
            }
            Released::Folder(_) => {}
        }
        #[cfg(any(test, feature = "test-utils"))]
        call.write_checkpoint(
            coven_database_base::store_call::WriteCheckpoint::FileRemovalRecorded,
        );
    }
    Ok(())
}

/// Opening finishes every removal a crash or failure left recorded, before
/// any app write can run, by the same steps. First, cache ranges still
/// recorded as being written whose writer is gone become removals.
pub fn finish_at_open(
    writer: &mut StoreSql,
    call: &StoreCall<'_>,
    directory: &StoreDir,
    storage: &KeptStorage,
) -> Result<(), DbError> {
    abandon_cache_writes(writer, directory)?;
    // Nothing is staging or copying before the first write runs.
    let released = choose(writer, call, &BTreeSet::new(), &|_| false)?;
    let (removed, mut failures) = remove_bytes(directory, storage, released);
    if !removed.is_empty() {
        if let Err(error) = writer.transaction(|db| forget(db, call, &removed)) {
            failures.push(error);
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(DbError::FileCleanup { write: Ok(()), failures })
    }
}

/// A read-only handle in another process may be writing a recorded cache
/// range while this writer opens. Every range write holds the cache-write
/// lock shared, so once it is held exclusively, the ranges still recorded
/// as being written have no live writer: they become removals. No other
/// database lock is held while waiting, so a waited-for range can commit.
pub fn abandon_cache_writes(writer: &mut StoreSql, directory: &StoreDir) -> Result<(), DbError> {
    if !writer.query_row("SELECT EXISTS(SELECT 1 FROM _coven_cache_writes)", [], |r| {
        r.get::<_, bool>(0)
    })? {
        return Ok(());
    }
    let _excluded = directory.exclude_cache_writes()?;
    writer.transaction(|db| {
        db.execute(
            "INSERT INTO _coven_file_removals(area,path) SELECT 'cache',path FROM _coven_cache_writes",
            [],
        )?;
        crate::files::cache_records::forget_writes(db)?;
        Ok(())
    })
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_file_removals SELECT 'removed_' || i,'files' FROM fixture;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("file_removals.rs", "SELECT path,area FROM _coven_file_removals ORDER BY area,path", "_coven_file_removals") =>
    Some("file removal visits every queued filesystem deletion"),
("file_removals.rs", "SELECT path,temporary,state,size,modified_at FROM _coven_copies WHERE state IN ('writing','placed','lost') ORDER BY path", "_coven_copies") =>
    Some("the copies no call is writing that a lost switch or a failed, dropped or crashed call left; normally none"),
("file_removals.rs", "SELECT EXISTS(SELECT 1 FROM _coven_cache_writes)", "_coven_cache_writes") =>
    Some("opening stops at the first cache range recorded as being written"),
("file_removals.rs", "INSERT INTO _coven_file_removals(area,path) SELECT 'cache',path FROM _coven_cache_writes", "_coven_cache_writes") =>
    Some("opening makes every abandoned cache range write a removal"),
        _ => None,
    }
}

/// Record `path` for removal, whatever still names it.
#[cfg(any(test, feature = "test-utils"))]
pub fn record_path(db: &StoreSql, path: &str) -> Result<usize, coven_database_base::DbError> {
    Ok(db.execute("INSERT INTO _coven_file_removals(path) VALUES(?1)", [path])?)
}

/// Record the cached copy `released` for removal.
#[cfg(any(test, feature = "test-utils"))]
pub fn record_cached_path(db: &StoreSql) -> Result<usize, coven_database_base::DbError> {
    Ok(db.execute("INSERT INTO _coven_file_removals(area,path) VALUES('cache','released')", [])?)
}
