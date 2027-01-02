//! Durable file upload facts; provider session bytes remain opaque to SQLite.

use coven_crypto::{ContentHash, SecretBytes};
use coven_database_base::file_location::FileLocation;
use coven_database_base::insert_rows::{insert_rows, value};
use coven_database_base::internal_schema::FILE_NAMED_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_base::MoveId;
use coven_format::file::FileHeader;
use coven_foundation::files::StagedName;
use coven_foundation::id_source::{DeviceId, FileId, ObjectId};
use coven_schema::unsent_counts;
use std::time::SystemTime;

/// Where a staged file's bytes are until its upload: coven's copy of the
/// app's bytes, or the user's original as coven records it.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum StagedSource {
    /// A copy coven staged.
    Copy(StagedName),
    /// The user's original.
    Original(coven_database_base::UserFile),
}

/// One durable upload of one stored object; its plaintext chunk hashes are
/// owned child rows. The location carries the path and key its staging
/// fixed. Failures live in `_coven_pending` under the object's subject, not
/// here.
#[derive(Debug)]
pub struct FileUpload {
    /// Local queue identity, stable across retries.
    pub id: i64,
    /// Where the bytes go, with their key, fixed by the staging write.
    pub location: FileLocation,
    /// The plaintext size.
    pub size: u64,
    /// The content hash of the bytes, from their first read.
    pub content_hash: ContentHash,
    /// The files the upload's completion switches to the cloud: the one its
    /// write staged, and each a move gave its rows over the same bytes.
    pub files: Vec<FileId>,
    /// When this device queued the file.
    pub queued_at: SystemTime,
    /// The persisted automatic retry wait, if the last attempt armed one.
    pub retry: Option<coven_database_base::RetryWait>,
    /// The move it belongs to, whose files switch to the cloud together.
    pub of: coven_database_base::MoveId,
    /// Whether its bytes are stored: it waits for the rest of its move.
    pub stored: bool,
    /// For a bound upload, the first write it holds back: the write that
    /// staged its file, or the first write another bound upload queued then
    /// held. That write and every later one of this device wait while a file
    /// waits for the upload (§17.4). `None` for a trailing upload.
    pub holds: Option<u64>,
    /// Opaque provider session, interpreted only by storage. It records each
    /// provider-confirmed part before progress reports it.
    pub session: Option<SecretBytes>,
    /// The bytes the session records as confirmed, written with it; `None`
    /// while the upload has no session, as one sent in one request never does.
    pub progress: Option<UploadProgress>,
    /// The whole encrypted size the upload sends, in one request or in
    /// parts, which the file's size fixes: known before any attempt starts.
    pub bytes_total: u64,
}

/// Bytes the provider confirmed in a recorded upload session. Sending bytes
/// alone does not advance it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadProgress {
    /// Provider-confirmed ciphertext bytes.
    pub bytes_confirmed: u64,
    /// Whole ciphertext size.
    pub bytes_total: u64,
}
impl Clone for FileUpload {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            location: self.location.clone(),
            size: self.size,
            content_hash: self.content_hash,
            files: self.files.clone(),
            queued_at: self.queued_at,
            retry: self.retry,
            of: self.of,
            stored: self.stored,
            holds: self.holds,
            session: self
                .session
                .as_ref()
                .map(|session| SecretBytes::new(session.as_bytes().to_vec())),
            progress: self.progress,
            bytes_total: self.bytes_total,
        }
    }
}
impl PartialEq for FileUpload {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.location == other.location
            && self.size == other.size
            && self.content_hash == other.content_hash
            && self.files == other.files
            && self.queued_at == other.queued_at
            && self.retry == other.retry
            && self.of == other.of
            && self.stored == other.stored
            && self.holds == other.holds
            && self.session.as_ref().map(SecretBytes::as_bytes)
                == other.session.as_ref().map(SecretBytes::as_bytes)
            && self.progress == other.progress
            && self.bytes_total == other.bytes_total
    }
}

/// The queue as the app observes it: the pause setting and every queued file
/// with its recorded session, from one committed state, and the files this
/// process is sending as it was read (E7).
#[derive(Clone, Debug, PartialEq)]
pub struct UploadQueueState {
    /// Whether the app paused uploads; persisted across reopening.
    pub paused: bool,
    /// Queued uploads, oldest first.
    pub uploads: Vec<FileUpload>,
    /// The files being sent as the queue was read, as `coven_sending` lists
    /// them.
    pub sending: std::collections::BTreeSet<FileId>,
}

/// What an upload's completion did (§17.3, §17.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadCompletion {
    /// Its bytes are stored for the files waiting for them, which switch to
    /// the cloud with the rest of their move.
    Stored,
    /// No file waited for its bytes any more, its move having failed or
    /// been cancelled while it was sent: it retired, storing no file.
    Retired,
}

/// What this device committed and has not uploaded: writes and files (E1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UnsentWork {
    /// Committed writes waiting to upload.
    pub writes: u64,
    /// Staged files waiting to upload.
    pub files: u64,
}

impl UnsentWork {
    /// Whether anything waits to upload.
    pub fn is_empty(&self) -> bool {
        self.writes == 0 && self.files == 0
    }
}

/// The writes and files not yet uploaded.
pub fn unsent(db: &StoreSql) -> Result<UnsentWork, DbError> {
    coven_database_base::live_reads::once(&unsent_read(), db)
}

/// The writes and files waiting to upload.
pub fn unsent_read() -> coven_database_base::live_reads::CovenRead<UnsentWork, UnsentWork> {
    let sql = concat!("SELECT ", unsent_counts!());
    coven_database_base::live_reads::CovenRead::new(
        sql,
        coven_database_base::live_reads::unbound,
        |r| {
            Ok(UnsentWork { writes: r.get::<_, i64>(0)? as u64, files: r.get::<_, i64>(1)? as u64 })
        },
    )
    .then(|mut counts| {
        counts.pop().ok_or(DbError::Invariant { what: "a statement of counts returns its row" })
    })
}

/// The state of the upload queue.
pub fn state(db: &StoreSql) -> Result<UploadQueueState, DbError> {
    Ok(UploadQueueState {
        paused: paused(db)?,
        uploads: read(db)?,
        sending: db
            .query("SELECT file FROM coven_sending", [], |r| r.get::<_, FileId>(0))?
            .into_iter()
            .collect(),
    })
}

/// Whether the app paused uploads.
pub fn paused(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_upload_pause)", [], |r| r.get(0))?)
}

/// Whether the app moves files only on unmetered networks, as persisted.
pub fn unmetered_only(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_unmetered_only)", [], |r| r.get(0))?)
}

/// Set whether uploads wait for an unmetered network.
pub fn set_unmetered_only(db: &StoreSql, unmetered_only: bool) -> Result<(), DbError> {
    if unmetered_only {
        db.execute(
            "INSERT INTO _coven_unmetered_only(unmetered_only) VALUES(1) ON CONFLICT DO NOTHING",
            [],
        )?;
    } else {
        db.execute("DELETE FROM _coven_unmetered_only", [])?;
    }
    Ok(())
}

/// Set whether uploads are paused.
pub fn set_paused(db: &StoreSql, paused: bool) -> Result<(), DbError> {
    if paused {
        db.execute("INSERT INTO _coven_upload_pause(paused) VALUES(1) ON CONFLICT DO NOTHING", [])?;
    } else {
        db.execute("DELETE FROM _coven_upload_pause", [])?;
    }
    Ok(())
}

/// The uploads some file still waits for, oldest first: the queue the app
/// sees and the worker serves (§17.9). One whose files are all gone waits
/// only for retirement.
pub fn read(db: &StoreSql) -> Result<Vec<FileUpload>, DbError> {
    let rows = db.query(
        "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed,
                u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds
         FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id
         WHERE EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)
         ORDER BY u.id",
        [],
        upload_row,
    )?;
    decode_uploads(db, rows)
}

/// The uploads no file waits for any more that still record a provider
/// session, oldest first: each retires once its session is aborted, since
/// retiring the row alone would leave the session's parts at the provider
/// for good (§17.9).
pub fn abandoned(db: &StoreSql) -> Result<Vec<FileUpload>, DbError> {
    let rows = db.query(
        "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed,
                u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds
         FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id
         WHERE u.session IS NOT NULL
         AND NOT EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)
         ORDER BY u.id",
        [],
        upload_row,
    )?;
    decode_uploads(db, rows)
}

/// Every queued upload, those no file waits for included, oldest first.
pub fn read_all(db: &StoreSql) -> Result<Vec<FileUpload>, DbError> {
    let rows = db.query(
        "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed,
                u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds
         FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id ORDER BY u.id",
        [],
        upload_row,
    )?;
    decode_uploads(db, rows)
}

/// One upload's row as its table holds it.
pub type UploadRow = (
    (i64, String, i64, Vec<u8>, Vec<u8>),
    (Option<Vec<u8>>, Option<i64>, Option<i64>),
    (Option<i64>, Option<Vec<u8>>, Option<i64>),
    (coven_database_base::MoveId, bool, Option<Vec<u8>>),
);

/// The columns of an upload's row.
pub fn upload_row(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<UploadRow> {
    Ok((
        (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?),
        (r.get(5)?, r.get(6)?, r.get(7)?),
        (r.get(8)?, r.get(9)?, r.get(10)?),
        (r.get(11)?, r.get(12)?, r.get(13)?),
    ))
}

/// The uploads that `rows` hold.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn decode_uploads(db: &StoreSql, rows: Vec<UploadRow>) -> Result<Vec<FileUpload>, DbError> {
    rows.into_iter()
        .map(|((id, location, size, hash, queued), session, retry, (of, stored, holds))| {
            let retry = match retry {
                (None, None, None) => None,
                (Some(failures), Some(not_before), Some(wait)) => {
                    Some(coven_database_base::RetryWait::stored(failures, &not_before, wait)?)
                }
                _ => return Err(DbError::DamagedDatabase),
            };
            let (session, progress) = match session {
                (None, None, None) => (None, None),
                (Some(session), Some(confirmed), Some(total)) => (
                    Some(SecretBytes::new(session)),
                    Some(UploadProgress {
                        bytes_confirmed: u64::try_from(confirmed)
                            .map_err(|_| DbError::DamagedDatabase)?,
                        bytes_total: u64::try_from(total).map_err(|_| DbError::DamagedDatabase)?,
                    }),
                ),
                _ => return Err(DbError::DamagedDatabase),
            };
            let size = u64::try_from(size).map_err(|_| DbError::DamagedDatabase)?;
            // Queueing refused a file whose layout doesn't fit.
            let bytes_total =
                FileHeader::new(size).encrypted_size().map_err(|_| DbError::DamagedDatabase)?;
            Ok(FileUpload {
                id,
                location: FileLocation::decode(&location)?,
                size,
                content_hash: coven_database_base::file_hashes::stored_hash(hash)?,
                files: db.query(
                    "SELECT file FROM _coven_upload_files WHERE upload=?1 ORDER BY file",
                    [id],
                    |r| r.get::<_, FileId>(0),
                )?,
                queued_at: coven_database_base::user_file::decode_time(&queued)?,
                retry,
                of,
                stored,
                holds: holds.map(coven_database_base::write_encoding::counter).transpose()?,
                session,
                progress,
                bytes_total,
            })
        })
        .collect()
}

/// The first write this device's bound uploads hold, while a file waits
/// for one (§17.4): no write from it on may be sent. An upload no file waits
/// for holds nothing, since nothing a write names waits for its bytes.
pub fn first_held(db: &StoreSql) -> Result<Option<u64>, DbError> {
    let holds = db.query_row(
        "SELECT min(u.holds) FROM _coven_file_uploads AS u WHERE u.holds IS NOT NULL
         AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)",
        [],
        |r| r.get::<_, Option<Vec<u8>>>(0),
    )?;
    Ok(holds.map(coven_database_base::write_encoding::counter).transpose()?)
}

/// The queued upload of this stored object, by its unique identity index.
pub fn upload_id(
    db: &StoreSql,
    uploader: DeviceId,
    object: ObjectId,
) -> Result<Option<i64>, DbError> {
    Ok(db
        .query(
            "SELECT id FROM _coven_file_uploads WHERE device=?1 AND object=?2",
            (uploader, object),
            |row| row.get(0),
        )?
        .pop())
}

/// The upload a file waits for on this device, if it waits for one.
pub fn upload_of(db: &StoreSql, file: FileId) -> Result<Option<i64>, DbError> {
    Ok(db
        .query("SELECT upload FROM _coven_upload_files WHERE file=?1", [file], |row| row.get(0))?
        .pop())
}

/// The queue ids of the bound uploads (§17.4).
pub fn bound(db: &StoreSql) -> Result<std::collections::BTreeSet<i64>, DbError> {
    Ok(db
        .query("SELECT id FROM _coven_file_uploads WHERE holds IS NOT NULL", [], |r| r.get(0))?
        .into_iter()
        .collect())
}

/// Whether a bound upload stores `file`, holding this device's writes until
/// it is stored (§17.4).
pub fn held_upload_of(db: &StoreSql, file: FileId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_upload_files AS l
             JOIN _coven_file_uploads AS u ON u.id=l.upload
             WHERE l.file=?1 AND u.holds IS NOT NULL)",
        [file],
        |row| row.get(0),
    )?)
}

/// The first-read hash of one queued plaintext chunk. A missing hash is
/// damage, found before any byte of that chunk is encrypted.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert is damage, a computed one a broken invariant"
)]
pub fn chunk_hash(
    db: &StoreSql,
    location: &FileLocation,
    index: u64,
) -> Result<ContentHash, DbError> {
    let index = i64::try_from(index)
        .map_err(|_| DbError::Invariant { what: "a chunk index fits SQLite" })?;
    let hash = db
        .query_row(
            "SELECT hash FROM _coven_file_chunks WHERE device=?1 AND object=?2 AND chunk=?3",
            (location.uploader(), location.object(), index),
            |r| r.get::<_, Vec<u8>>(0),
        )
        .map_err(|error| match error {
            sqlive::Error::Sqlite(sqlive::rusqlite::Error::QueryReturnedNoRows) => {
                DbError::DamagedDatabase
            }
            error => DbError::from(error),
        })?;
    coven_database_base::file_hashes::stored_hash(hash)
}

/// Queued uploads no file waits for any more and no provider session
/// holds, with their locations: those that retire now (§17.9).
pub fn retirable(db: &StoreSql) -> Result<Vec<(i64, FileLocation)>, DbError> {
    db.query(
        "SELECT u.id,u.location FROM _coven_file_uploads AS u
         WHERE u.session IS NULL
         AND NOT EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)
         ORDER BY u.id",
        [],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
    )?
    .into_iter()
    .map(|(id, location)| Ok((id, FileLocation::decode(&location)?)))
    .collect()
}

/// Retire an upload whose move switched its files to the cloud (§17.3).
/// Their copies and their originals' chunk hashes, needed only while they
/// were on this device only, stay until no reset can switch them back
/// (§17.11), and a pin request keeps a copy for a file kept here.
pub fn switched(db: &StoreSql, id: i64) -> Result<(), DbError> {
    for file in db.query("SELECT file FROM _coven_upload_files WHERE upload=?1", [id], |r| {
        r.get::<_, String>(0)
    })? {
        crate::files::file_downloads::transfer_finished(db, "upload", &file)?;
    }
    // A file kept here is pinned by the write that switched it: its request
    // keeps coven's copy until the cache copy is made from it (§17.8).
    for file in
        db.query("SELECT file FROM _coven_upload_files WHERE upload=?1 AND keep=1", [id], |r| {
            r.get::<_, FileId>(0)
        })?
    {
        if coven_database_base::file_table::Record::read(db, file)?.is_some_and(|record| {
            matches!(record.place, coven_database_base::file_location::Place::Cloud(_))
        }) {
            crate::files::file_pins::request(db, file)?;
        }
    }
    retire(db, id)
}

/// Retire an upload in one transaction (§17.9): the queue row, its chunk
/// hashes, and its links to the files it would switch. Coven's copy it
/// names is recorded for removal after the caller commits once nothing else
/// names it; the stored path becomes a deletion candidate if nothing else
/// protects it (§17.10).
pub fn retire(db: &StoreSql, id: i64) -> Result<(), DbError> {
    let copy: Option<String> = db
        .query_row("SELECT copy FROM _coven_file_uploads WHERE id=?1", [id], |r| r.get(0))
        .map_err(|error| match error {
            sqlive::Error::Sqlite(sqlive::rusqlite::Error::QueryReturnedNoRows) => {
                DbError::Invariant { what: "a retired upload is queued" }
            }
            error => DbError::from(error),
        })?;
    db.execute("DELETE FROM _coven_upload_files WHERE upload=?1", [id])?;
    db.execute("DELETE FROM _coven_file_uploads WHERE id=?1", [id])?;
    if let Some(copy) = copy {
        release_copy(db, &copy)?;
    }
    Ok(())
}

/// Record coven's copy at `path` for removal once nothing names it: no file
/// on this device only, no queued upload and no pin waiting to be made from
/// it (Appendix C.3).
pub fn release_copy(db: &StoreSql, path: &str) -> Result<(), DbError> {
    let named: bool = db.query_row(&format!("SELECT {FILE_NAMED_SQL}"), [path], |r| r.get(0))?;
    if named {
        return Ok(());
    }
    db.execute("DELETE FROM _coven_copy_chunks WHERE path=?1", [path])?;
    db.execute("DELETE FROM _coven_copy_sizes WHERE path=?1", [path])?;
    crate::files::file_removals::record_released(db, path)?;
    Ok(())
}

/// One upload to queue: the files it stores, which share its bytes, each
/// with whether this device keeps it whole once stored, their size, source
/// and first-read hashes, the move it belongs to, and for a bound upload the
/// write it holds (§17.4).
pub struct Queued<'a> {
    /// The files the upload stores, each with whether this device keeps it whole.
    pub files: &'a [(FileId, bool)],
    /// The upload's size in bytes.
    pub size: u64,
    /// Where the upload's bytes come from.
    pub source: &'a StagedSource,
    /// The hashes of the first read.
    pub hashes: &'a coven_database_base::file_hashes::FileHashes,
    /// The move the upload belongs to.
    pub of: coven_database_base::MoveId,
    /// The write a bound upload holds.
    pub holds: Option<u64>,
}

/// Queue the upload to `location` of files for the cloud, with their source
/// and one hash per plaintext chunk, in their move, which lists each file
/// from this write on (§17.3, §17.9).
pub fn enqueue(
    db: &StoreSql,
    queued: Queued<'_>,
    location: &FileLocation,
    now: std::time::SystemTime,
) -> Result<(), DbError> {
    enqueue_all(db, &[(queued, location)], now)
}

/// `enqueue` for several uploads, each to its own location: their rows go in
/// as one statement for each table and chunk of rows. An upload's id is
/// matched to its row by its stored object, which is unique.
pub fn enqueue_all(
    db: &StoreSql,
    uploads: &[(Queued<'_>, &FileLocation)],
    now: std::time::SystemTime,
) -> Result<(), DbError> {
    let mut queue = Vec::new();
    let mut chunks = Vec::new();
    for (queued, location) in uploads {
        let Queued { size, source, hashes, of, holds, .. } = queued;
        let header = FileHeader::new(*size);
        if hashes.chunks().len() as u64 != header.chunk_count() {
            return Err(DbError::Invariant { what: "a staged file hashes every plaintext chunk" });
        }
        // So every queued file has a whole encrypted size to send.
        header.encrypted_size().map_err(|_overflow| DbError::Invariant {
            what: "a queued file's encrypted layout fits in its offsets",
        })?;
        let size = coven_database_base::sqlite::integer("file size", *size)?;
        let (original, modified_at, copy) = match source {
            StagedSource::Original(original) => (
                Some(coven_foundation::files::path_bytes(&original.path)),
                Some(coven_database_base::user_file::encode_time(original.modified_at)),
                None,
            ),
            StagedSource::Copy(name) => (None, None, Some(name.as_str())),
        };
        let (device, object) = (location.uploader(), location.object());
        queue.push(vec![
            value(&location.text())?,
            value(&device)?,
            value(&object)?,
            value(&size)?,
            value(&hashes.content.as_bytes().as_slice())?,
            value(&original)?,
            value(&modified_at)?,
            value(&copy)?,
            value(of)?,
            value(&coven_database_base::user_file::encode_time(now))?,
            value(&holds.map(u64::to_be_bytes))?,
        ]);
        for (index, hash) in hashes.chunks().iter().enumerate() {
            chunks.push(vec![
                value(&device)?,
                value(&object)?,
                value(&(index as i64))?,
                value(&hash.as_bytes().as_slice())?,
            ]);
        }
    }
    let mut ids = std::collections::BTreeMap::new();
    for (object, id) in insert_rows(
        db,
        11,
        &queue,
        |values| {
            format!("INSERT INTO _coven_file_uploads(location,device,object,size,hash,original,modified_at,copy,move,queued_at,holds) VALUES{values} RETURNING object,id")
        },
        |r| Ok((r.get::<_, ObjectId>(0)?, r.get::<_, i64>(1)?)),
    )? {
        ids.insert(object, id);
    }
    insert_rows(
        db,
        4,
        &chunks,
        |values| format!("INSERT INTO _coven_file_chunks(device,object,chunk,hash) VALUES{values}"),
        |_| Ok(()),
    )?;
    let mut linked = Vec::new();
    let mut listed = Vec::new();
    for (queued, location) in uploads {
        let upload = ids
            .get(&location.object())
            .ok_or(DbError::Invariant { what: "an enqueued upload returns its id" })?;
        for (file, keep) in queued.files {
            linked.push(vec![value(file)?, value(upload)?, value(keep)?]);
            listed.push((queued.of, *file));
        }
    }
    insert_rows(
        db,
        3,
        &linked,
        |values| format!("INSERT INTO _coven_upload_files(file,upload,keep) VALUES{values}"),
        |_| Ok(()),
    )?;
    coven_database_base::file_moves::list_all(db, &listed)?;
    Ok(())
}

/// Count coven's copy at `path`, of `size` bytes, among the store's own
/// files as a row comes to name it (§17.8). When the copy is already
/// counted, `count_copy` keeps the size it recorded first.
pub fn count_copy(db: &StoreSql, path: &str, size: u64) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_copy_sizes(path,size) VALUES(?1,?2) ON CONFLICT(path) DO NOTHING",
        (path, coven_database_base::sqlite::integer("copy size", size)?),
    )?;
    Ok(())
}

/// Keep coven's copy `name` of the app bytes of `file`, which is on this
/// device only, with the hashes its first read found, which an upload
/// checks if the file moves to the cloud (§17.3).
pub fn keep_copy(
    db: &StoreSql,
    file: FileId,
    name: &str,
    hashes: &coven_database_base::file_hashes::FileHashes,
) -> Result<(), DbError> {
    keep_copies(db, &[(file, name, hashes)])
}

/// `keep_copy` for several files, as one statement for each table and chunk
/// of rows.
pub fn keep_copies(
    db: &StoreSql,
    copies: &[(FileId, &str, &coven_database_base::file_hashes::FileHashes)],
) -> Result<(), DbError> {
    let mut files = Vec::new();
    let mut chunks = Vec::new();
    for (file, name, hashes) in copies {
        files.push(vec![value(file)?, value(name)?, value(&hashes.content.as_bytes().as_slice())?]);
        for (index, hash) in hashes.chunks().iter().enumerate() {
            chunks.push(vec![
                value(name)?,
                value(&(index as i64))?,
                value(&hash.as_bytes().as_slice())?,
            ]);
        }
    }
    insert_rows(
        db,
        3,
        &files,
        |values| format!("INSERT INTO _coven_device_files(file,path,hash) VALUES{values}"),
        |_| Ok(()),
    )?;
    insert_rows(
        db,
        3,
        &chunks,
        |values| format!("INSERT INTO _coven_copy_chunks(path,chunk,hash) VALUES{values}"),
        |_| Ok(()),
    )?;
    Ok(())
}

/// The new file `to` over `from`'s bytes shares coven's copy of them and
/// the upload queued for them, if any (§17.2).
pub fn share(db: &StoreSql, from: FileId, to: FileId) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_upload_files(file,upload,keep)
         SELECT ?2,upload,keep FROM _coven_upload_files WHERE file=?1",
        sqlive::rusqlite::params![from, to],
    )?;
    db.execute(
        "INSERT INTO _coven_device_files(file,path,hash)
         SELECT ?2,path,hash FROM _coven_device_files WHERE file=?1",
        sqlive::rusqlite::params![from, to],
    )?;
    Ok(())
}

/// `file`'s record is gone from this device: no upload switches it. An
/// upload no other file shares is left for the upload worker to retire
/// (§17.9).
pub fn forget(db: &StoreSql, file: FileId) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_upload_files WHERE file=?1", [file])?;
    Ok(())
}

/// No record needs coven's copy of `file`'s bytes any more, and no reset
/// can bring one back (§17.11): the copy goes once nothing else names it.
pub fn forget_copy(db: &StoreSql, file: FileId) -> Result<(), DbError> {
    for copy in
        db.query("DELETE FROM _coven_device_files WHERE file=?1 RETURNING path", [file], |r| {
            r.get::<_, String>(0)
        })?
    {
        release_copy(db, &copy)?;
    }
    Ok(())
}

/// Forget upload `id`'s session, once storage has aborted it, if no file
/// waits for the upload; one a file waits for again keeps it.
pub fn forget_session(db: &StoreSql, id: i64) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_file_uploads SET session=NULL,bytes_confirmed=NULL,bytes_total=NULL
         WHERE id=?1
         AND NOT EXISTS(SELECT 1 FROM _coven_upload_files WHERE upload=?1)",
        [id],
    )?;
    Ok(())
}

/// Record upload `id`'s session and how far storage has confirmed it,
/// returning how many uploads changed: none once it has gone.
pub fn record_session(
    db: &StoreSql,
    id: i64,
    session: &[u8],
    confirmed: i64,
    total: i64,
) -> Result<usize, DbError> {
    Ok(db.execute(
        "UPDATE _coven_file_uploads SET session=?2,bytes_confirmed=?3,bytes_total=?4
         WHERE id=?1",
        (id, session, confirmed, total),
    )?)
}

/// The files whose records here name the object `object` of `device`.
pub fn stored_at(
    db: &StoreSql,
    device: DeviceId,
    object: ObjectId,
) -> Result<Vec<FileId>, DbError> {
    Ok(db.query(
        "SELECT file FROM _coven_stored_files WHERE device=?1 AND object=?2 ORDER BY file",
        (device, object),
        |r| r.get(0),
    )?)
}

/// Mark an upload's bytes stored: its move switches it with the rest.
pub fn stored(db: &StoreSql, upload: i64) -> Result<(), DbError> {
    db.execute("UPDATE _coven_file_uploads SET stored=1 WHERE id=?1", [upload])?;
    Ok(())
}

/// The move `of` switches none of its files: no upload of it switches a
/// file any more, so the upload worker retires them (§17.10).
pub fn unswitch_move(db: &StoreSql, of: coven_database_base::MoveId) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_upload_files
         WHERE upload IN (SELECT id FROM _coven_file_uploads WHERE move=?1)",
        [of],
    )?;
    Ok(())
}

/// End a move switching none of its files: every file stays on this device
/// only, keeping its bytes here, and no upload of the move stores a file any
/// more, so the upload worker retires them, an attempt in flight once it
/// ends, and their stored bytes become deletion candidates (§17.10). A
/// failed move keeps its list; a cancelled one ends it. The move's pending
/// record is replaced or cleared by the caller.
pub fn end_unswitched(
    db: &StoreSql,
    id: MoveId,
    state: coven_database_base::file_moves::MoveState,
) -> Result<(), DbError> {
    unswitch_move(db, id)?;
    coven_database_base::file_moves::set(db, id, state)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_device_files SELECT 'file_' || i,'path_' || i,zeroblob(32) FROM fixture;
         INSERT INTO _coven_copy_chunks SELECT 'path_' || i,0,zeroblob(32) FROM fixture;
         INSERT INTO _coven_copy_sizes SELECT 'path_' || i,i FROM fixture;
         INSERT INTO _coven_file_uploads(id,location,device,object,size,hash,copy,move,stored,queued_at)
           SELECT i,'location_' || i,device,substr(key,17,16),1,zeroblob(32),'copy_' || i,i,i%2,zeroblob(13) FROM fixture;
         INSERT INTO _coven_upload_files SELECT 'file_' || i,i,i%2 FROM fixture;
         INSERT INTO _coven_file_chunks SELECT device,substr(key,17,16),0,key FROM fixture;
         INSERT INTO _coven_upload_pause VALUES(1);
         INSERT INTO _coven_unmetered_only VALUES(1);",
    )
    .unwrap();
}

/// Delete every third upload of the fixture and its files, so the audit can
/// check that coven's triggers update the tables they write from the uploads
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn change_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "DELETE FROM _coven_upload_files WHERE upload%3=0;
         DELETE FROM _coven_file_uploads WHERE id%3=0;",
    )
    .unwrap();
}

/// Lose every queued file's chunk hashes, as a damaged database would.
#[cfg(any(test, feature = "test-utils"))]
pub fn lose_chunk_hashes(db: &StoreSql) {
    db.execute("DELETE FROM _coven_file_chunks", []).unwrap();
}

/// Give every queued upload a stored time no decoder accepts, as a damaged
/// database would.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_queued_times(db: &StoreSql) {
    db.execute("UPDATE _coven_file_uploads SET queued_at=x'00'", []).unwrap();
}

/// Queue an upload of coven's copy of each row's file of the app table
/// `tracks`, in one move, inside the caller's transaction.
#[cfg(any(test, feature = "test-utils"))]
pub fn queue_track_files(db: &StoreSql) {
    coven_database_base::file_moves::moving(db, 1);
    db.batch(
        "INSERT INTO _coven_file_uploads(id,location,device,object,size,hash,copy,move,queued_at)
           SELECT rowid,'file 0 ' || file || ' ' || hex(zeroblob(32)),zeroblob(8),
                  unhex(printf('%032x',rowid)),0,zeroblob(32),'copy ' || rowid,1,zeroblob(13)
           FROM tracks;
         INSERT INTO _coven_upload_files(file,upload) SELECT file,rowid FROM tracks;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "file_queue.rs",
            "INSERT INTO _coven_file_uploads(location,device,object,size,hash,original,modified_at,copy,move,queued_at,holds) VALUES{values} RETURNING object,id",
            "2-ROW",
        ) => Some("the queued files' rows are the statement's own values"),
        (
            "file_queue.rs",
            "INSERT INTO _coven_file_chunks(device,object,chunk,hash) VALUES{values}",
            "2-ROW",
        ) => Some("the queued files' rows are the statement's own values"),
        (
            "file_queue.rs",
            "INSERT INTO _coven_upload_files(file,upload,keep) VALUES{values}",
            "2-ROW",
        ) => Some("the queued files' rows are the statement's own values"),
        (
            "file_queue.rs",
            "INSERT INTO _coven_device_files(file,path,hash) VALUES{values}",
            "2-ROW",
        ) => Some("the queued files' rows are the statement's own values"),
        (
            "file_queue.rs",
            "INSERT INTO _coven_copy_chunks(path,chunk,hash) VALUES{values}",
            "2-ROW",
        ) => Some("the queued files' rows are the statement's own values"),
        (
            "file_queue.rs",
            "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed, u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id ORDER BY u.id",
            "u",
        ) => Some("the setup of a computer that keeps its store ends every upload once"),
        _ => None,
    }
}
