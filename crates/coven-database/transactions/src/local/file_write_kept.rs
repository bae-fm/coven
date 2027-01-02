//! The files of the computer that keeps the store (§20.3): a staged file whose
//! object is in the store's folder is stored from its write on, and the setup
//! that makes this computer keep the store makes each file here stored.

use super::uploads::Completion;
use super::{moves, FileWrite, StagedSource};
use coven_database_base::file_hashes::{stored_hash, FileHashes};
use coven_database_base::file_location::{FileLocation, Place};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{file_moves, file_table, keeping, user_file, DbError, UserFile};
use coven_database_domains::files::{file_downloads, file_pins, file_queue, file_removals};
use coven_foundation::{
    files::StagedName,
    id_source::{DeviceId, FileId},
};
use std::collections::BTreeMap;

/// The bytes here of files on this device only. Files with equal ones are over
/// the same bytes, as one read found them, and share one object.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct BytesHere {
    /// Where they are.
    pub source: StagedSource,
    /// How many they are.
    pub size: u64,
    content: [u8; 32],
}

/// Each file on `device`, this one, only, by its bytes here.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn files_here(
    db: &StoreSql,
    device: DeviceId,
) -> Result<BTreeMap<BytesHere, Vec<FileId>>, DbError> {
    type Row = (FileId, i64, Option<String>, Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>, Vec<u8>)>);
    let rows: Vec<Row> = db.query(
        "SELECT f.id,f.size,c.path,c.hash,u.path,u.modified_at,u.hash
         FROM main.coven_files AS f
         LEFT JOIN _coven_device_files AS c ON c.file=f.id
         LEFT JOIN _coven_user_files AS u ON u.file=f.id
         WHERE f.coordinates=?1",
        [coven_database_base::write_encoding::sql_value(&Place::DeviceOnly(device).value())],
        |r| {
            let original = match r.get::<_, Option<Vec<u8>>>(4)? {
                Some(path) => Some((path, r.get(5)?, r.get(6)?)),
                None => None,
            };
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, original))
        },
    )?;
    let mut files = BTreeMap::<_, Vec<_>>::new();
    for (file, size, copy, copy_hash, original) in rows {
        let size = u64::try_from(size).map_err(|_| DbError::DamagedDatabase)?;
        let (source, hash) = match (original, copy, copy_hash) {
            (Some((path, modified_at, hash)), _, _) => {
                let path = user_file::decode_path(path)?;
                let modified_at = user_file::decode_time(&modified_at)?;
                (StagedSource::Original(UserFile { path, size, modified_at }), hash)
            }
            (None, Some(copy), Some(hash)) => {
                let copy = StagedName::parse(&copy).ok_or(DbError::DamagedDatabase)?;
                (StagedSource::Copy(copy), hash)
            }
            _ => {
                return Err(DbError::Invariant {
                    what: "a file on this device only has its bytes here",
                });
            }
        };
        let content = *stored_hash(hash)?.as_bytes();
        files.entry(BytesHere { source, size, content }).or_default().push(file);
    }
    Ok(files)
}

/// The hashes of `bytes`, the ones here of one of `files`. `None` once none of
/// the files has them here.
pub fn hashes_here(
    db: &StoreSql,
    bytes: &BytesHere,
    files: &[FileId],
) -> Result<Option<FileHashes>, DbError> {
    for file in files {
        let hashes = match &bytes.source {
            StagedSource::Original(_) => user_file::hashes(db, *file)?,
            StagedSource::Copy(name) => {
                moves::copy(db, *file)?.filter(|(copy, _)| copy == name).map(|(_, hashes)| hashes)
            }
        };
        if let Some(hashes) = hashes.filter(|hashes| *hashes.content.as_bytes() == bytes.content) {
            return Ok(Some(hashes));
        }
    }
    Ok(None)
}

/// Keep the object at `location` for `holders`, the files over its bytes that
/// a write leaves, and the person's `original` it describes for each of them.
/// With no holder, its removal record stays, and the object goes after the
/// write.
pub(super) fn keep_stored(
    db: &StoreSql,
    holders: &[FileId],
    location: &FileLocation,
    original: Option<&UserFile>,
    hashes: &FileHashes,
) -> Result<(), DbError> {
    if holders.is_empty() {
        return Ok(());
    }
    file_removals::keep_object(db, location.uploader(), location.object())?;
    if let Some(original) = original {
        for file in holders {
            user_file::record_stored(db, *file, original, &hashes.content)?;
        }
    }
    Ok(())
}

impl FileWrite<'_> {
    /// The app phase of the write that makes this computer keep the store
    /// (§20.3): each file on this device only is stored from it on, at its
    /// bytes' location in `objects`, and each queued upload, download, move and
    /// request to keep a file here ends, which frees the writes that bound uploads
    /// hold (§17.4). `subject` names an upload's pending record, which ends
    /// with it. Returns false, and changes nothing, while `objects` lacks the
    /// bytes of a file, such as one staged since they were made.
    pub fn keep_store<S: serde::Serialize>(
        &self,
        objects: &BTreeMap<BytesHere, FileLocation>,
        subject: impl Fn(&FileLocation) -> S,
    ) -> Result<bool, DbError> {
        let db = self.database;
        let files = files_here(db, self.files.device)?;
        if files.keys().any(|bytes| !objects.contains_key(bytes)) {
            return Ok(false);
        }
        for (bytes, files) in &files {
            let location = &objects[bytes];
            for file in files {
                let hash = stored_hash(bytes.content.to_vec())?;
                file_table::store(db, *file, location, hash)?;
            }
            file_removals::keep_object(db, location.uploader(), location.object())?;
        }
        let bound = !file_queue::bound(db)?.is_empty();
        let mut completion = self.files.completion.borrow_mut();
        let completion = completion.get_or_insert_with(Completion::default);
        completion.bound |= bound;
        for upload in file_queue::read_all(db)? {
            let subject = coven_database_base::pending::SubjectKey::of(&subject(&upload.location))?;
            completion
                .after
                .push(Box::new(move |db, _| coven_database_base::pending::clear_key(db, &subject)));
            completion.retired.push(upload.id);
        }
        for id in file_moves::unended(db)? {
            file_moves::finish(db, id)?;
        }
        for request in file_pins::read(db)? {
            file_pins::end_request(db, request.id)?;
        }
        file_downloads::end_all(db)?;
        keeping::begin(db)?;
        Ok(true)
    }
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "file_write_kept.rs",
            "SELECT f.id,f.size,c.path,c.hash,u.path,u.modified_at,u.hash FROM main.coven_files AS f LEFT JOIN _coven_device_files AS c ON c.file=f.id LEFT JOIN _coven_user_files AS u ON u.file=f.id WHERE f.coordinates=?1",
            "f",
        ) => Some("the setup of a computer that keeps its store stores every file once"),
        _ => None,
    }
}
