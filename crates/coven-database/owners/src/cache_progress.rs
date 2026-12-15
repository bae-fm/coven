//! Pin progress as a query over committed cache coverage (§17.8, E8).
//! Nothing here counts bytes in flight.

use crate::StoreDatabase;
use coven_database_base::live_reads::{bound, CovenRead};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, LiveQuery};
use coven_database_domains::FileRef;
use coven_foundation::id_source::{DeviceId, FileId};
use sqlive::Values;

/// Verified cache coverage of requested files (§17.8, E8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinProgress {
    /// Files whose bytes have all been kept.
    pub files_completed: u64,
    /// Files requested, including those already present.
    pub files_total: u64,
    /// Verified plaintext bytes present in the committed cache for the
    /// requested files.
    pub bytes_cached: u64,
    /// Total plaintext size of the requested files, including cached bytes.
    pub bytes_total: u64,
}

/// What the cache holds of one stored file.
struct Held {
    /// Whether it holds a whole copy.
    complete: bool,
    /// The bytes of its authenticated chunks, without their tags.
    chunks: i64,
    /// Whether the whole copy is the one the file's content hash names.
    kept: bool,
}

/// The SELECT of what the cache holds of each file a JSON array lists.
const HELD: &str = "SELECT EXISTS(SELECT 1 FROM _coven_cache
                       WHERE namespace=json_extract(j.value,'$.namespace')
                         AND object_path=json_extract(j.value,'$.object') AND chunk=?3),
                coalesce((SELECT sum(size-chunks*?2) FROM _coven_cache
                          WHERE namespace=json_extract(j.value,'$.namespace')
                            AND object_path=json_extract(j.value,'$.object') AND chunk>=0),0),
                EXISTS(SELECT 1 FROM _coven_cache
                       WHERE namespace=json_extract(j.value,'$.namespace')
                         AND object_path=json_extract(j.value,'$.object') AND chunk=?3
                         AND checked_hash=unhex(json_extract(j.value,'$.hash')))
         FROM json_each(?1) AS j ORDER BY j.key";

/// The values `HELD` binds for the stored files among `files`, with their
/// content hashes: the files as a JSON array.
fn held_values(files: &[FileRef]) -> Result<Values, DbError> {
    let listed = stored(files)
        .map(|(file, content_hash)| {
            let hash: String = content_hash.as_bytes().iter().map(|b| format!("{b:02X}")).collect();
            Ok(serde_json::json!({
                "namespace": file.namespace(),
                "object": coven_database_domains::files::cache_records::object_path_of(file)?,
                "hash": hash,
            }))
        })
        .collect::<Result<Vec<_>, DbError>>()?;
    let listed = serde_json::to_string(&listed)
        .map_err(|_unencodable| DbError::Invariant { what: "cache keys encode as JSON" })?;
    bound(&[
        &listed,
        &(coven_crypto::FILE_CHUNK_TAG_LEN as i64),
        &coven_database_base::internal_schema::CACHE_COMPLETE_FILE,
    ])
}

/// The stored files among `files`, with their content hashes, in order.
fn stored(files: &[FileRef]) -> impl Iterator<Item = (&FileRef, &coven_crypto::ContentHash)> {
    files.iter().filter_map(|file| match file.place() {
        coven_database_domains::FilePlace::Cloud { content_hash, .. } => Some((file, content_hash)),
        coven_database_domains::FilePlace::DeviceOnly { .. } => None,
    })
}

/// Verified plaintext bytes of the stored file `file` the cache holds, given
/// what it holds: a checked whole file, or each authenticated chunk without
/// its tag.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
fn covered_by(held: &Held, file: &FileRef) -> Result<u64, DbError> {
    if held.complete {
        return Ok(file.size());
    }
    let cached = u64::try_from(held.chunks).map_err(|_| DbError::DamagedDatabase)?;
    if cached > file.size() {
        return Err(DbError::DamagedDatabase);
    }
    Ok(cached)
}

/// Verified plaintext bytes of `file` the cache holds: a checked whole file,
/// or each authenticated chunk without its tag. A file only on this device
/// is wholly local; one only on another device has none here.
#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn covered(db: &StoreSql, file: &FileRef, device: DeviceId) -> Result<u64, DbError> {
    match file.place() {
        coven_database_domains::FilePlace::DeviceOnly { device: on } if on == device => {
            Ok(file.size())
        }
        coven_database_domains::FilePlace::DeviceOnly { .. } => Ok(0),
        coven_database_domains::FilePlace::Cloud { .. } => {
            let held = coven_database_base::live_reads::once(&held_read(vec![file.clone()]), db)?
                .pop()
                .ok_or(DbError::Invariant {
                    what: "the statement returns a row for each stored file",
                })?;
            covered_by(&held, file)
        }
    }
}

/// Requested files' verified coverage, from one statement over the stored
/// files. A pin completes with its checked whole file; a file only on this
/// device is already whole here.
pub(crate) fn pin_progress(
    db: &StoreSql,
    files: Vec<FileRef>,
    device: DeviceId,
) -> Result<PinProgress, DbError> {
    coven_database_base::live_reads::once(&pin_progress_read(files, Some(device)), db)
}

/// Requested files' verified coverage, as `device`, the local device, holds
/// them: none while the store is closed.
pub(crate) fn pin_progress_read(
    files: Vec<FileRef>,
    device: Option<DeviceId>,
) -> CovenRead<impl Send + 'static, PinProgress> {
    let held = held_read(files.clone());
    held.then(move |held| progress_of(&files, held, device.ok_or(DbError::StoreClosed)?))
}

/// What the cache holds of each stored file among `files`, in order.
fn held_read(files: Vec<FileRef>) -> CovenRead<Held, Vec<Held>> {
    CovenRead::new(
        HELD,
        move || held_values(&files),
        |r| Ok(Held { complete: r.get(0)?, chunks: r.get(1)?, kept: r.get(2)? }),
    )
}

/// The coverage of `files` that `held`, a row for each stored one, gives.
fn progress_of(
    files: &[FileRef],
    held: Vec<Held>,
    device: DeviceId,
) -> Result<PinProgress, DbError> {
    let mut held = held.into_iter();
    let mut progress = PinProgress {
        files_completed: 0,
        files_total: files.len() as u64,
        bytes_cached: 0,
        bytes_total: 0,
    };
    for file in files {
        let (cached, whole) = match file.place() {
            coven_database_domains::FilePlace::DeviceOnly { device: on } if on == device => {
                (file.size(), true)
            }
            coven_database_domains::FilePlace::DeviceOnly { .. } => (0, false),
            coven_database_domains::FilePlace::Cloud { .. } => {
                let held = held.next().ok_or(DbError::Invariant {
                    what: "the statement returns a row for each stored file",
                })?;
                (covered_by(&held, file)?, held.kept)
            }
        };
        progress.bytes_cached = coven_database_base::sqlite::add_total(
            "requested file bytes cached",
            progress.bytes_cached,
            cached,
        )?;
        progress.bytes_total = coven_database_base::sqlite::add_total(
            "requested file bytes",
            progress.bytes_total,
            file.size(),
        )?;
        if whole {
            progress.files_completed += 1;
        }
    }
    Ok(progress)
}

/// Pin answers in order; a file this device has no record of is `None`.
/// The answer is whether `coven_pins` lists the file, so the app's SQL and
/// this call agree. It reads no merge state, so a live query of it reruns
/// only for those tables' changes.
pub(crate) fn files_pinned(
    db: &StoreSql,
    files: Vec<FileId>,
) -> Result<Vec<Option<bool>>, DbError> {
    coven_database_base::live_reads::once(&files_pinned_read(files), db)
}

/// Whether each of `files` is pinned, in order.
pub(crate) fn files_pinned_read(files: Vec<FileId>) -> CovenRead<Option<bool>, Vec<Option<bool>>> {
    // The requested files as a JSON array of their canonical texts, which one
    // statement reads a row of for each element, repeats included.
    let values = move || {
        let listed =
            serde_json::to_string(&files.iter().map(|file| file.0.to_string()).collect::<Vec<_>>())
                .map_err(|_unencodable| DbError::Invariant { what: "file ids encode as JSON" })?;
        bound(&[&listed])
    };
    CovenRead::new(
        "SELECT EXISTS(SELECT 1 FROM main.coven_files WHERE id=j.value),
                EXISTS(SELECT 1 FROM coven_pins WHERE file=j.value)
         FROM json_each(?1) AS j ORDER BY j.key",
        values,
        |r| r.get::<_, bool>(0)?.then(|| r.get::<_, bool>(1)).transpose(),
    )
}

impl StoreDatabase {
    /// Verified cache coverage for these fixed references, in one snapshot.
    pub async fn pin_progress(&self, files: Vec<FileRef>) -> Result<PinProgress, DbError> {
        let device = self.local_device()?;
        self.read_committed(move |db| pin_progress(db, files, device)).await
    }
    /// The same pre-built cache query with the same fixed references.
    pub fn subscribe_pin_progress<E>(&self, files: Vec<FileRef>) -> LiveQuery<PinProgress, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(pin_progress_read(files, self.local_device().ok()))
    }
    /// Whether each file is pinned, one answer per file in order.
    pub async fn files_pinned(&self, files: Vec<FileId>) -> Result<Vec<Option<bool>>, DbError> {
        self.read_committed(move |db| files_pinned(db, files)).await
    }
    /// The same internal query, live.
    pub fn subscribe_files_pinned<E>(&self, files: Vec<FileId>) -> LiveQuery<Vec<Option<bool>>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(files_pinned_read(files))
    }
}

#[cfg(test)]
#[path = "cache_progress_tests.rs"]
mod tests;
