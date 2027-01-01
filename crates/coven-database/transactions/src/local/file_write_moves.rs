//! The moves of this device's files to the cloud that a write records
//! (§17.3): which files each moves, checked when the app names them, and
//! the uploads queued for them once the write applied.

use super::{FileWrite, StagedSource};
use coven_database_base::file_hashes::FileHashes;
use coven_database_base::file_location::{FileLocation, Place};
use coven_database_base::file_moves::MoveState;
use coven_database_base::file_table::Record;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{file_moves, DbError, MoveId, Provenance};
use coven_foundation::{files::StagedName, id_source::FileId};
use std::collections::BTreeSet;

/// A file of this device, on it only, to move to the cloud (§17.3, E3).
#[derive(Clone, Copy, Debug)]
pub enum MoveFile {
    /// A user's original: its upload checks the bytes it sends against the
    /// size, modification time and chunk hashes its staging recorded.
    User(FileId),
    /// As `User`, and kept whole here too once stored: the write switching
    /// it to the cloud pins it on this device, which downloads it from
    /// storage. The original is never read for the cache (§17.8).
    UserKeptHere(FileId),
    /// An app file, uploaded from coven's copy.
    App(FileId),
    /// As `App`, and kept whole here too once stored: the cache copy is
    /// made from coven's copy (§17.8).
    AppKeptHere(FileId),
}

/// A move this write recorded, with the uploads it queues once applied.
pub struct Moving {
    /// The move's id.
    pub id: MoveId,
    /// The uploads it queues.
    pub uploads: Vec<MoveUpload>,
}

/// One upload of a move: the files over the same bytes it stores, each with
/// whether this device keeps it whole once stored.
pub struct MoveUpload {
    /// The files of the upload, each with whether a row is bound to it.
    pub files: Vec<(FileId, bool)>,
    /// The file's plaintext length.
    pub size: u64,
    /// Where its bytes are.
    pub source: StagedSource,
    /// The content hash and chunk hashes of its bytes.
    pub hashes: FileHashes,
}

impl FileWrite<'_> {
    /// Record a move of these files to the cloud (§17.3), which the computer
    /// that keeps the store refuses (`StoredHere`, §20.3). Each must be on
    /// this device only (`NotThisDevice`, `NotDeviceOnlyHere`) and in no
    /// move, whether one this write recorded or a moving or failed one
    /// (`FileInMove`). A user's original uploads with the facts and hashes
    /// its staging recorded, so its upload fails the move if the original
    /// changed since. The files switch to the cloud together, in one write
    /// once every one is stored.
    pub fn move_to_cloud(&self, files: Vec<MoveFile>) -> Result<MoveId, DbError> {
        let db = self.database;
        let mut uploads: Vec<MoveUpload> = Vec::new();
        let mut named = BTreeSet::new();
        for file in files {
            let (id, keep) = match file {
                MoveFile::User(id) | MoveFile::App(id) => (id, false),
                MoveFile::UserKeptHere(id) | MoveFile::AppKeptHere(id) => (id, true),
            };
            if !named.insert(id) {
                continue;
            }
            let record = Record::read(db, id)?.ok_or(DbError::FileAbsent { file: id })?;
            coven_database_base::keeping::refuse(db, id)?;
            match record.place {
                Place::DeviceOnly(device) if device == self.files.device => {}
                Place::DeviceOnly(_) => return Err(DbError::NotThisDevice { file: id }),
                Place::Cloud(_) => return Err(DbError::NotDeviceOnlyHere { file: id }),
            }
            // A file is in at most one move: one this write recorded, or a
            // moving or failed one, which the app cancels to free it.
            let recorded = self
                .files
                .moving
                .borrow()
                .iter()
                .find(|moving| {
                    moving.uploads.iter().any(|upload| upload.files.iter().any(|(f, _)| *f == id))
                })
                .map(|moving| moving.id);
            let holding = match recorded {
                Some(of) => Some(of),
                None => file_moves::of_file(db, id)?,
            };
            if let Some(of) = holding {
                return Err(DbError::FileInMove { file: id, id: of });
            }
            let upload = match file {
                MoveFile::User(_) | MoveFile::UserKeptHere(_) => {
                    let wrong_kind = || DbError::NamespaceKind {
                        namespace: record.namespace.clone(),
                        kind: Provenance::AppProvided,
                    };
                    let original =
                        coven_database_base::user_file::read(db, id)?.ok_or_else(wrong_kind)?;
                    let hashes =
                        coven_database_base::user_file::hashes(db, id)?.ok_or_else(wrong_kind)?;
                    MoveUpload {
                        files: vec![(id, keep)],
                        size: original.size,
                        source: StagedSource::Original(original),
                        hashes,
                    }
                }
                MoveFile::App(_) | MoveFile::AppKeptHere(_) => {
                    let (name, hashes) = copy(db, id)?.ok_or_else(|| DbError::NamespaceKind {
                        namespace: record.namespace.clone(),
                        kind: Provenance::UserProvided,
                    })?;
                    MoveUpload {
                        files: vec![(id, keep)],
                        size: record.size,
                        source: StagedSource::Copy(name),
                        hashes,
                    }
                }
            };
            // Files over the same bytes here share one upload.
            match uploads.iter_mut().find(|queued| same_bytes(queued, &upload)) {
                Some(queued) => queued.files.push((id, keep)),
                None => uploads.push(upload),
            }
        }
        let id = file_moves::create(db)?;
        self.files.moving.borrow_mut().push(Moving { id, uploads });
        Ok(id)
    }

    /// Cancel a move: every file stays on this device only, and its record
    /// ends (§17.3). Cancelling a cancelled move does nothing; a finished
    /// move, whose files are in the cloud, can't be cancelled, nor can a
    /// bound file's, whose held write would go out naming a file no other
    /// device can read (§17.4).
    pub fn cancel_move(&self, id: MoveId) -> Result<(), DbError> {
        let db = self.database;
        match file_moves::state(db, id)? {
            None => Err(DbError::MoveUnknown { id }),
            Some(MoveState::Finished) => Err(DbError::MoveFinished { id }),
            Some(MoveState::Cancelled) => Ok(()),
            Some(MoveState::Moving | MoveState::Failed) if file_moves::bound(db, id)? => {
                Err(DbError::MoveBound { id })
            }
            Some(MoveState::Moving | MoveState::Failed) => {
                self.files.moving.borrow_mut().retain(|moving| moving.id != id);
                coven_database_domains::files::file_queue::end_unswitched(
                    db,
                    id,
                    MoveState::Cancelled,
                )?;
                coven_database_base::pending::clear_move(db, id)
            }
        }
    }

    /// Queue the uploads of each move this write recorded, for the files
    /// still on this device only once it applied. A move left with none
    /// has nothing to switch, and ends.
    pub fn queue_moves(&self, now: std::time::SystemTime) -> Result<(), DbError> {
        let db = self.database;
        for moving in self.files.moving.take() {
            let mut queued = false;
            for upload in moving.uploads {
                let mut files = Vec::new();
                for (file, keep) in upload.files {
                    if Record::read(db, file)?
                        .is_some_and(|record| record.place == Place::DeviceOnly(self.files.device))
                    {
                        files.push((file, keep));
                    }
                }
                if files.is_empty() {
                    continue;
                }
                let location = FileLocation::new(self.files.device, self.files.ids)?;
                coven_database_domains::files::file_queue::enqueue(
                    db,
                    coven_database_domains::files::file_queue::Queued {
                        files: &files,
                        size: upload.size,
                        source: &upload.source,
                        hashes: &upload.hashes,
                        of: moving.id,
                        holds: None,
                    },
                    &location,
                    now,
                )?;
                queued = true;
            }
            if !queued {
                file_moves::finish(db, moving.id)?;
            }
        }
        Ok(())
    }
}

/// Whether two uploads would send the same bytes here: the same copy, or
/// the same original as one read recorded it. Two stagings of one path
/// recorded apart may have read different bytes, and at most one of them
/// still matches it.
pub fn same_bytes(a: &MoveUpload, b: &MoveUpload) -> bool {
    match (&a.source, &b.source) {
        (StagedSource::Original(original), StagedSource::Original(other)) => {
            original == other && a.hashes.content == b.hashes.content
        }
        (StagedSource::Copy(a), StagedSource::Copy(b)) => a == b,
        _ => false,
    }
}

/// Coven's copy of an app file, with the hashes its first read recorded.
pub fn copy(db: &StoreSql, file: FileId) -> Result<Option<(StagedName, FileHashes)>, DbError> {
    let Some((path, content)) = db
        .query("SELECT path,hash FROM _coven_device_files WHERE file=?1", [file], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?
        .pop()
    else {
        return Ok(None);
    };
    let chunks = db.query(
        "SELECT hash FROM _coven_copy_chunks WHERE path=?1 ORDER BY chunk",
        [&path],
        |r| r.get::<_, Vec<u8>>(0),
    )?;
    Ok(Some((
        StagedName::parse(&path).ok_or(DbError::DamagedDatabase)?,
        FileHashes::stored(content, chunks)?,
    )))
}
