//! The copies coven writes into the folder that the person picked, for a move
//! of files to this device (§17.3): the paths that a run of the move is
//! writing, and the records of the copies.

use coven_database_base::file_hashes::FileHashes;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, DownloadId};
use coven_foundation::files::ObservedFile;
use coven_foundation::id_source::FileId;
use coven_foundation::locks::lock_unpoisoned;
use sqlive::rusqlite::params;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

/// One copy that a move to this device writes (§17.3): its path, the
/// temporary name in the same folder its bytes are written under, and the
/// folders the move makes on its path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FolderCopy {
    /// The file whose bytes the copy holds.
    pub file: FileId,
    /// Where the copy goes.
    pub path: PathBuf,
    /// The name its bytes are written under until they are whole and synced.
    pub temporary: PathBuf,
    /// The folders the move makes that hold it, outermost first.
    pub folders: Vec<PathBuf>,
}

/// A copy of a move that an earlier run recorded.
#[derive(Debug)]
pub struct MadeCopy {
    /// The copy.
    pub copy: FolderCopy,
    /// What the copy is at its path, recorded just before its rename there;
    /// `None` while its bytes are being written, or before any exist.
    pub placed: Option<PlacedCopy>,
}

/// A copy placed whole at its path.
#[derive(Debug)]
pub struct PlacedCopy {
    /// Its size when it was placed.
    pub size: u64,
    /// Its modification time when it was placed.
    pub modified_at: SystemTime,
    /// The hashes of the bytes written to it.
    pub hashes: FileHashes,
}

/// The paths of the copies that a run of a move holds, shared by the run and
/// the steps it started. No removal takes a copy at one of them: a step may
/// still have its file open, which Windows would refuse to delete.
#[derive(Clone)]
pub struct HeldCopies(Arc<Mutex<BTreeSet<String>>>);

impl HeldCopies {
    /// No copy held.
    pub fn new() -> Self {
        Self(Arc::default())
    }

    /// Hold `paths` until the returned guard drops. The caller is under the
    /// writer that recorded them, so no removal ran since.
    pub fn hold(&self, paths: Vec<String>) -> CopiesHeld {
        lock_unpoisoned(&self.0).extend(paths.iter().cloned());
        CopiesHeld { held: self.clone(), paths }
    }

    /// The held paths as they stand, which none changes while `read` runs.
    pub fn with<R>(&self, read: impl FnOnce(&BTreeSet<String>) -> R) -> R {
        read(&lock_unpoisoned(&self.0))
    }
}

/// A run's hold on its move's copies, until it drops.
pub struct CopiesHeld {
    held: HeldCopies,
    paths: Vec<String>,
}

impl Drop for CopiesHeld {
    fn drop(&mut self) {
        let mut held = lock_unpoisoned(&self.held.0);
        for path in &self.paths {
            held.remove(path);
        }
    }
}

/// Record `copies`, which the move `download` writes, before any of their
/// folders or bytes exist. A path that another copy is recorded at is
/// `CopyPathTaken`.
pub fn record(db: &StoreSql, download: DownloadId, copies: &[FolderCopy]) -> Result<(), DbError> {
    for copy in copies {
        let path = text(&copy.path)?;
        if db.execute(
            "INSERT INTO _coven_copies(path,file,temporary,state,download)
             VALUES(?1,?2,?3,'writing',?4)
             ON CONFLICT(path) DO NOTHING",
            params![path, copy.file, text(&copy.temporary)?, download],
        )? != 1
        {
            return Err(DbError::CopyPathTaken { path: copy.path.clone() });
        }
        for folder in &copy.folders {
            db.execute(
                "INSERT INTO _coven_copy_folders(folder,copy) VALUES(?1,?2)",
                params![text(folder)?, path],
            )?;
        }
    }
    Ok(())
}

/// The copies that earlier runs of the move `download` recorded, by path.
#[expect(clippy::map_err_ignore, reason = "a stored size that won't convert is DamagedDatabase")]
pub fn made(db: &StoreSql, download: DownloadId) -> Result<Vec<MadeCopy>, DbError> {
    type Row = (String, FileId, String, Option<i64>, Option<Vec<u8>>, Option<Vec<u8>>);
    db.query(
        "SELECT path,file,temporary,size,modified_at,hashes FROM _coven_copies
         WHERE download=?1 ORDER BY path",
        [download],
        |r| -> sqlive::rusqlite::Result<Row> {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
        },
    )?
    .into_iter()
    .map(|(path, file, temporary, size, modified_at, hashes)| {
        let placed = match (size, modified_at, hashes) {
            (Some(size), Some(modified_at), Some(hashes)) => Some(PlacedCopy {
                size: u64::try_from(size).map_err(|_| DbError::DamagedDatabase)?,
                modified_at: coven_database_base::user_file::decode_time(&modified_at)?,
                hashes: decode_hashes(&hashes)?,
            }),
            (None, None, None) => None,
            _ => return Err(DbError::DamagedDatabase),
        };
        let folders = db.query(
            "SELECT folder FROM _coven_copy_folders WHERE copy=?1 ORDER BY length(folder)",
            [&path],
            |r| r.get::<_, String>(0),
        )?;
        Ok(MadeCopy {
            copy: FolderCopy {
                file,
                path: path.into(),
                temporary: temporary.into(),
                folders: folders.into_iter().map(PathBuf::from).collect(),
            },
            placed,
        })
    })
    .collect()
}

/// The content hash, then each chunk's, as `_coven_copies.hashes` holds them.
fn encode_hashes(hashes: &FileHashes) -> Vec<u8> {
    std::iter::once(&hashes.content)
        .chain(hashes.chunks())
        .flat_map(|hash| hash.as_bytes().iter().copied())
        .collect()
}

fn decode_hashes(bytes: &[u8]) -> Result<FileHashes, DbError> {
    let mut hashes = bytes.chunks(32).map(<[u8]>::to_vec);
    let content = hashes.next().ok_or(DbError::DamagedDatabase)?;
    FileHashes::stored(content, hashes.collect())
}

/// The move's own mkdir made `folder`: it is the move's to remove, once
/// empty. A folder that was there already is never marked.
pub fn made_folder(db: &StoreSql, folder: &Path) -> Result<(), DbError> {
    db.execute("UPDATE _coven_copy_folders SET made=1 WHERE folder=?1", [text(folder)?])?;
    Ok(())
}

/// The copy for `path` is whole and synced under its temporary name, with the
/// size and modification time `observed` read, over the bytes `hashes` names:
/// its move renames it to `path` next. Recorded first, so a removal knows what
/// it finds at `path` for coven's.
pub fn place(
    db: &StoreSql,
    path: &Path,
    observed: &ObservedFile,
    hashes: &FileHashes,
) -> Result<(), DbError> {
    let placed = db.execute(
        "UPDATE _coven_copies SET state='placed',size=?2,modified_at=?3,hashes=?4
         WHERE path=?1 AND state='writing'",
        params![
            text(path)?,
            coven_database_base::sqlite::integer("file size", observed.size())?,
            coven_database_base::user_file::encode_time(observed.modified_at()),
            encode_hashes(hashes),
        ],
    )?;
    if placed != 1 {
        return Err(DbError::Invariant { what: "a copy placed is one its move is writing" });
    }
    Ok(())
}

/// The placed copy isn't at `path`, because a crash came before its rename or
/// the person took it away: the move writes it again, from what its temporary
/// name still has.
pub fn write_again(db: &StoreSql, path: &Path) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_copies SET state='writing',size=NULL,modified_at=NULL,hashes=NULL
         WHERE path=?1 AND state='placed'",
        [text(path)?],
    )?;
    Ok(())
}

/// The move `download` ended without its switch: its copies name it no more,
/// and the removals take them.
pub fn unlink(db: &StoreSql, download: DownloadId) -> Result<(), DbError> {
    db.execute("UPDATE _coven_copies SET download=NULL WHERE download=?1", [download])?;
    Ok(())
}

/// The move's copy at `path` is placed and its file switched to it: the
/// copy is an original this device records (§17.3).
pub fn keep(db: &StoreSql, path: &str) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_copies SET state='kept',hashes=NULL,download=NULL WHERE path=?1",
        [path],
    )?;
    Ok(())
}

/// The kept copy at the original's `path` lost its switch to another
/// device's, unless another of this device's files is recorded there: it is
/// recorded for removal (Appendix C.3).
pub fn lose(db: &StoreSql, path: &[u8], file: FileId) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_copies SET state='lost' WHERE path=CAST(?1 AS TEXT) AND state='kept'
         AND NOT EXISTS(SELECT 1 FROM _coven_user_files WHERE path=?1 AND file!=?2)",
        params![path, file],
    )?;
    Ok(())
}

/// The copy at `path`, recorded as `state`, is removed; its folder links go
/// with it.
pub fn forget(db: &StoreSql, path: &str, state: &str) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_copies WHERE path=?1 AND state=?2", (path, state))?;
    Ok(())
}

/// A path as coven records it: valid Unicode, as planning a copy checks.
pub fn text(path: &Path) -> Result<&str, DbError> {
    path.to_str().ok_or(DbError::Invariant { what: "a copy's path is valid Unicode" })
}
