//! The cache's and partial downloads' records in SQLite (§17.8, Appendix
//! C.3): what names each file's cached bytes, and each namespace's budget.

use crate::FileRef;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_foundation::files::FileName;

pub(crate) use coven_database_base::internal_schema::{
    CACHE_COMPLETE_FILE as COMPLETE_FILE, CACHE_HEADER as HEADER,
};

/// The cache's name for a stored file's bytes, its object's path, which
/// every file over them shares. Only a stored file is cached.
pub fn object_path_of(file: &FileRef) -> Result<String, DbError> {
    let (location, _) = stored(file)?;
    Ok(object_path(location.uploader(), location.object()))
}

/// A stored file's location and content hash.
pub fn stored(
    file: &FileRef,
) -> Result<(&coven_database_base::FileLocation, coven_crypto::ContentHash), DbError> {
    match file.place() {
        crate::FilePlace::Cloud { location, content_hash, .. } => Ok((location, *content_hash)),
        crate::FilePlace::DeviceOnly { .. } => {
            Err(DbError::Invariant { what: "only a stored file has cached bytes" })
        }
    }
}

/// The cache's name for an uploader's stored object, its path under the
/// store's files, `<uploader>/<object>` (§17.5), which coven's pin view
/// computes too (Appendix C.1).
pub fn object_path(
    uploader: coven_foundation::id_source::DeviceId,
    object: coven_foundation::id_source::ObjectId,
) -> String {
    format!("{}/{}", uploader.0, object)
}

/// The next number that orders cache reads.
pub fn tick(db: &StoreSql) -> Result<i64, DbError> {
    Ok(db.query_row("SELECT coalesce(max(last_read),0)+1 FROM _coven_cache", [], |r| r.get(0))?)
}

/// One stored entry and where `index` lies in it: a verified range of
/// consecutive chunks, a header, or a checked whole file.
pub fn covering(
    db: &StoreSql,
    file: &FileRef,
    index: i64,
) -> Result<Option<(String, i64, i64, i64)>, DbError> {
    let object = object_path_of(file)?;
    if let Some(whole) = db
        .query(
            "SELECT path,chunk,chunks,size FROM _coven_cache
             WHERE namespace=?1 AND object_path=?2 AND chunk=?3",
            (file.namespace(), &object, COMPLETE_FILE),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
        .pop()
    {
        return Ok(Some(whole));
    }
    let lower = if index == HEADER { HEADER } else { 0 };
    Ok(db
        .query(
            "SELECT path,chunk,chunks,size FROM _coven_cache
             WHERE namespace=?1 AND object_path=?2 AND chunk>=?3 AND chunk<=?4
             ORDER BY chunk DESC LIMIT 1",
            (file.namespace(), &object, lower, index),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
        .pop()
        .filter(|(_, first, chunks, _): &(String, i64, i64, i64)| index < first + chunks))
}

/// Encrypted byte offset and length of `index` in the stored entry
/// beginning at `first`.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn within(file: &FileRef, first: i64, index: i64) -> Result<(u64, usize), DbError> {
    if index == HEADER {
        return Ok((0, coven_format::file::FILE_HEADER_LEN));
    }
    let header = coven_format::file::FileHeader::new(file.size());
    let chunk = |index: i64| -> Result<_, DbError> {
        Ok(header.chunk(u64::try_from(index).map_err(|_| DbError::DamagedDatabase)?)?)
    };
    let target = chunk(index)?;
    let base = if first == COMPLETE_FILE { 0 } else { chunk(first)?.offset };
    Ok((target.offset - base, target.stored_length()))
}

/// Whether any chunk of the range already has a stored entry.
pub fn overlaps(db: &StoreSql, file: &FileRef, first: i64, chunks: i64) -> Result<bool, DbError> {
    for index in first..first + chunks {
        if covering(db, file, index)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Publish a written range's row in place of its record. If another handle
/// published part of the range meanwhile, or no record here names the
/// file's stored bytes any more, its name becomes a recorded removal
/// instead and the result is false.
pub fn publish_range(
    db: &StoreSql,
    file: &FileRef,
    first: i64,
    chunks: i64,
    name: &FileName,
    bytes: &[u8],
) -> Result<bool, DbError> {
    if db.execute("DELETE FROM _coven_cache_writes WHERE path=?1", [name.as_str()])? != 1 {
        return Err(DbError::Invariant {
            what: "a cache range being published is recorded as being written",
        });
    }
    if overlaps(db, file, first, chunks)? || !named(db, file)? {
        crate::files::file_removals::record_cached(db, name.as_str())?;
        return Ok(false);
    }
    db.execute(
        "INSERT INTO _coven_cache(namespace,object_path,chunk,chunks,path,size,last_read)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        sqlive::rusqlite::params![
            file.namespace(),
            object_path_of(file)?,
            first,
            chunks,
            name.as_str(),
            bytes.len() as i64,
            tick(db)?
        ],
    )?;
    Ok(true)
}

/// A test fixture: a cache entry of `size` bytes at `path`, for chunk 0 of
/// the stored object at `object_path` in the `files` namespace, last read at
/// `last_read`.
#[cfg(any(test, feature = "test-utils"))]
pub fn insert_fixture_entry(
    db: &StoreSql,
    object_path: &str,
    path: &str,
    size: i64,
    last_read: i64,
) -> Result<usize, DbError> {
    Ok(db.execute(
        "INSERT INTO _coven_cache(namespace,object_path,chunk,path,size,last_read)
         VALUES('files',?1,0,?2,?3,?4)",
        (object_path, path, size, last_read),
    )?)
}

/// Give each namespace its declared budget the first time it is declared;
/// `set_cache_budget` changes it after (E8). Two declarations of one
/// namespace are refused.
pub fn declare_budgets(
    db: &mut StoreSql,
    namespaces: &[coven_database_base::Namespace],
) -> Result<(), DbError> {
    let mut declared = std::collections::BTreeSet::new();
    for namespace in namespaces {
        if !declared.insert(namespace.name.as_str()) {
            return Err(coven_database_base::SchemaError::DuplicateNamespace {
                namespace: namespace.name.clone(),
            }
            .into());
        }
    }
    db.transaction(|db| {
        for namespace in namespaces {
            db.execute(
                "INSERT INTO _coven_cache_budgets(namespace,budget) VALUES(?1,?2)
                 ON CONFLICT(namespace) DO NOTHING",
                (&namespace.name, stored_budget(namespace.cache_budget)?),
            )?;
        }
        Ok(())
    })
}

/// A budget as its table stores it. SQLite's integers stop at `i64::MAX`,
/// so this function refuses a larger budget as `TooLarge`.
pub fn stored_budget(bytes: u64) -> Result<i64, DbError> {
    coven_database_base::sqlite::integer("cache budget", bytes)
}

/// The budget of `namespace`'s cache.
pub fn budget(db: &StoreSql, namespace: &str) -> Result<u64, DbError> {
    let bytes = db
        .query("SELECT budget FROM _coven_cache_budgets WHERE namespace=?1", [namespace], |r| {
            r.get::<_, i64>(0)
        })?
        .pop()
        .ok_or_else(|| DbError::UndeclaredNamespace { namespace: namespace.to_owned() })?;
    coven_database_base::sqlite::unsigned(bytes)
}

/// Set a declared namespace's budget, in the transaction under way.
pub fn set_budget(db: &StoreSql, namespace: &str, bytes: u64) -> Result<(), DbError> {
    let changed = db.execute(
        "UPDATE _coven_cache_budgets SET budget=?2 WHERE namespace=?1",
        (namespace, stored_budget(bytes)?),
    )?;
    if changed == 0 {
        return Err(DbError::UndeclaredNamespace { namespace: namespace.to_owned() });
    }
    Ok(())
}

/// The namespace's cached bytes: its chunks' and headers', which its budget
/// counts. Maintained with its cache records. An undeclared namespace is
/// `UndeclaredNamespace`, not zero bytes.
pub fn cached(db: &StoreSql, namespace: &str) -> Result<i64, DbError> {
    db.query("SELECT cached FROM _coven_cache_budgets WHERE namespace=?1", [namespace], |r| {
        r.get::<_, i64>(0)
    })?
    .pop()
    .ok_or_else(|| DbError::UndeclaredNamespace { namespace: namespace.to_owned() })
}

/// Evict over-budget entries in a transaction of their own; returns their
/// recorded names, whose bytes the caller removes once the writer is free
/// (Appendix C.3).
pub fn trim(db: &mut StoreSql, namespace: &str) -> Result<Vec<String>, DbError> {
    db.transaction(|db| trim_entries(db, namespace))
}

/// Evict over-budget entries in the transaction under way, such as a
/// write's; returns their recorded names, whose bytes go once the writer is
/// free (Appendix C.3).
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn trim_entries(db: &StoreSql, namespace: &str) -> Result<Vec<String>, DbError> {
    let budget = budget(db, namespace)?;
    let mut cached = cached(db, namespace)?;
    let mut removed = Vec::new();
    while u64::try_from(cached).map_err(|_| DbError::DamagedDatabase)? > budget {
        // Only chunks and headers: the budget never counts a whole copy.
        // The literal is the whole copy's chunk number, which the partial
        // index `_coven_cache_lru` names, and which the query must repeat
        // for SQLite to use it.
        const _: () = assert!(COMPLETE_FILE == -2);
        // Chunks need their header for offline opens. Once the last chunk
        // goes, that header competes on recency with every other entry.
        let next = db.query(
            "SELECT path,size FROM _coven_cache AS candidate
                 WHERE namespace=?1 AND chunk>-2
                   AND (chunk!=?2 OR NOT EXISTS(
                       SELECT 1 FROM _coven_cache AS chunks
                       WHERE chunks.namespace=candidate.namespace
                         AND chunks.object_path=candidate.object_path AND chunks.chunk>=0))
                 ORDER BY last_read,path LIMIT 1",
            (namespace, HEADER),
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )?;
        let Some((path, size)) = next.into_iter().next() else {
            break;
        };
        db.execute("DELETE FROM _coven_cache WHERE path=?1", [&path])?;
        crate::files::file_removals::record_cached(db, &path)?;
        cached -= size;
        removed.push(path);
    }
    Ok(removed)
}

/// Delete every unpinned entry of a declared namespace, chunks and headers
/// alike, in the transaction under way; pinned whole copies stay. Each
/// removed entry's name is recorded for removal, and its bytes go once the
/// writer is free (Appendix C.3). An undeclared namespace is
/// `UndeclaredNamespace`.
pub fn clear_entries(db: &StoreSql, namespace: &str) -> Result<(), DbError> {
    budget(db, namespace)?;
    let paths = db.query(
        "DELETE FROM _coven_cache WHERE namespace=?1 AND chunk!=?2 RETURNING path",
        (namespace, COMPLETE_FILE),
        |r| r.get::<_, String>(0),
    )?;
    for path in &paths {
        crate::files::file_removals::record_cached(db, path)?;
    }
    Ok(())
}

/// Whether a pinned, checked whole copy of this file is on the device.
pub fn kept(db: &StoreSql, file: &FileRef) -> Result<bool, DbError> {
    let (_, hash) = stored(file)?;
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_cache WHERE namespace=?1 AND object_path=?2 AND chunk=?4 AND checked_hash=?3)",
        (file.namespace(), object_path_of(file)?, hash.as_bytes().as_slice(), COMPLETE_FILE),
        |r| r.get(0),
    )?)
}

/// Publish a written whole file as the file's only cache entry, pinned;
/// older entries become recorded removals in the same
/// transaction. Its writer wrote the layout the file's size fixes, so that
/// layout's encrypted size is its size on disk. If no record here names the
/// file's stored bytes any more, nothing is published, the name's removal
/// record stays, and the result is false.
#[expect(
    clippy::map_err_ignore,
    reason = "a size past SQLite's integer is TooLarge, which names the field and size"
)]
pub fn publish(db: &StoreSql, file: &FileRef, name: &FileName) -> Result<bool, DbError> {
    let encrypted = coven_format::file::FileHeader::new(file.size()).encrypted_size()?;
    let (_, hash) = stored(file)?;
    let size = i64::try_from(encrypted).map_err(|_| DbError::TooLarge {
        field: "cached file",
        actual: encrypted,
        maximum: i64::MAX as u64,
    })?;
    if !named(db, file)? {
        return Ok(false);
    }
    let object = object_path_of(file)?;
    remove_entries(db, file.namespace(), &object)?;
    // The partial download this copy completed is the copy now.
    db.execute(
        "DELETE FROM _coven_cache_partials WHERE namespace=?1 AND object_path=?2 AND path=?3",
        (file.namespace(), &object, name.as_str()),
    )?;
    // The reservation's cleanup record goes before the row names its bytes.
    crate::files::file_removals::keep(db, "cache", name.as_str())?;
    db.execute("INSERT INTO _coven_cache(namespace,object_path,chunk,path,size,last_read,checked_hash) VALUES(?1,?2,?7,?3,?4,?5,?6)",sqlive::rusqlite::params![file.namespace(),object,name.as_str(),size,tick(db)?,hash.as_bytes().as_slice(),COMPLETE_FILE])?;
    Ok(true)
}

/// Whether a record here names the stored bytes `file` was taken over. The
/// cache keeps bytes only while one does (§17.8): the transaction taking
/// the last such record off them removes their entries, and one publishing
/// an entry after it would name bytes nothing could read or unpin.
pub fn named(db: &StoreSql, file: &FileRef) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_stored_files WHERE namespace=?1 AND object_path=?2)",
        (file.namespace(), object_path_of(file)?),
        |r| r.get(0),
    )?)
}

/// Delete a file's cache entries and record their names for removal, once
/// no row names them; returns the names.
pub fn remove_entries(
    db: &StoreSql,
    namespace: &str,
    object: &str,
) -> Result<Vec<String>, DbError> {
    let paths = db.query(
        "DELETE FROM _coven_cache WHERE namespace=?1 AND object_path=?2 RETURNING path",
        (namespace, object),
        |r| r.get::<_, String>(0),
    )?;
    for path in &paths {
        crate::files::file_removals::record_cached(db, path)?;
    }
    Ok(paths)
}

/// `error`, met while reading a cached file, as a `DbError`.
pub fn observation(error: coven_foundation::files::ObservationError) -> DbError {
    match error {
        coven_foundation::files::ObservationError::File(error) => error.into(),
        _ => DbError::DamagedDatabase,
    }
}

/// Opening found the cache ranges recorded as being written abandoned:
/// their records go, once the caller has recorded each for removal.
pub fn forget_writes(db: &StoreSql) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_cache_writes", [])?;
    Ok(())
}

/// Delete the partial copy of the stored bytes at `object` and record its
/// cache file for removal; returns the name.
pub fn remove_partial(
    db: &StoreSql,
    namespace: &str,
    object: &str,
) -> Result<Vec<String>, DbError> {
    let paths = db.query(
        "DELETE FROM _coven_cache_partials WHERE namespace=?1 AND object_path=?2 RETURNING path",
        (namespace, object),
        |r| r.get::<_, String>(0),
    )?;
    for path in &paths {
        crate::files::file_removals::record_cached(db, path)?;
    }
    Ok(paths)
}

#[cfg(test)]
#[path = "cache_records_tests.rs"]
mod tests;
