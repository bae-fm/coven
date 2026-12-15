//! Cache publication and eviction obey the same bytes-before-row rule as
//! staged files. Cache bytes are written and read with no writer held (§21.2).

use super::DatabaseAccess;
use coven_database_base::internal_schema::CACHE_NAME_USED_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::files::cache_records::{
    covering, observation, overlaps, publish_range, tick, within,
};
use coven_database_domains::FileRef;
use coven_foundation::files::StoreDirAccess;

use coven_foundation::files::{FileArea, FileName, ObservationError};

/// The cached bytes of chunk `index`, or the header (-1). The entry is
/// looked up, and its read recorded, under the writer; its bytes are read
/// with no writer held (§21.2). An entry evicted between the lookup and
/// opening its bytes is no longer cached. A file whose size isn't the one
/// its row records lost or gained bytes on this device (§17.8): it takes
/// back its recorded size first, and bytes it lost read as zeros, which fail
/// their check, so the reader fetches them and writes them back.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub(super) fn read<L>(
    access: &DatabaseAccess<L>,
    file: &FileRef,
    index: i64,
) -> Result<Option<Vec<u8>>, DbError> {
    let entry = access.with_writer(|db, call| {
        coven_database_base::transaction_constants::read_with_constants(db, call, || {
            covering(db, file, index)
        })
    })?;
    let Some((path, first, _, length)) = entry else {
        return Ok(None);
    };
    let name = FileName::new(&path).map_err(|_| DbError::DamagedDatabase)?;
    let length = u64::try_from(length).map_err(|_| DbError::DamagedDatabase)?;
    let cached = access.directory.file(FileArea::Cache, &name);
    let mut reader = match cached.open_reader() {
        Ok(reader) => reader,
        Err(ObservationError::Missing(_)) => return evicted(access, &path).map(|()| None),
        Err(error) => return Err(observation(error)),
    };
    if reader.size() != length {
        let resized = cached.set_len(length).and_then(|()| cached.open_reader());
        reader = match resized {
            Ok(reader) => reader,
            Err(ObservationError::Missing(_)) => return evicted(access, &path).map(|()| None),
            Err(error) => return Err(observation(error)),
        };
    }
    let (offset, length) = within(file, first, index)?;
    let bytes = reader.read_at(offset, length).map_err(observation)?;
    access.with_writer(|db, _| {
        db.transaction(|db: &StoreSql| {
            db.execute("UPDATE _coven_cache SET last_read=?2 WHERE path=?1", (&path, tick(db)?))?;
            Ok::<_, DbError>(())
        })
    })?;
    Ok(Some(bytes))
}
/// Write the stored bytes of chunk `index`, or the header (-1), back over
/// the cached copy of them that failed its check: damage on this device,
/// which says nothing about the stored file (§17.8). The entry is looked up
/// under the writer, and the bytes written with no writer held (§21.2).
/// Only bytes change: the entry still holds the verified bytes its row says.
/// An entry evicted meanwhile has nothing to write back.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub(super) fn repair<L>(
    access: &DatabaseAccess<L>,
    file: &FileRef,
    index: i64,
    bytes: &[u8],
) -> Result<(), DbError> {
    let entry = access.with_writer(|db, call| {
        coven_database_base::transaction_constants::read_with_constants(db, call, || {
            covering(db, file, index)
        })
    })?;
    let Some((path, first, _, _)) = entry else {
        return Ok(());
    };
    let name = FileName::new(&path).map_err(|_| DbError::DamagedDatabase)?;
    let (offset, length) = within(file, first, index)?;
    if bytes.len() != length {
        return Err(DbError::Invariant { what: "bytes written back are the chunk's stored bytes" });
    }
    match access.directory.file(FileArea::Cache, &name).overwrite_at(offset, bytes) {
        Ok(()) => Ok(()),
        Err(ObservationError::Missing(_)) => evicted(access, &path),
        Err(error) => Err(observation(error)),
    }
}
/// An entry's bytes are missing: evicted since it was looked up, unless a
/// row still names them, which is damage.
fn evicted<L>(access: &DatabaseAccess<L>, path: &str) -> Result<(), DbError> {
    let recorded = access.with_writer(|db, _| {
        Ok::<_, DbError>(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_cache WHERE path=?1)",
            [path],
            |r| r.get::<_, bool>(0),
        )?)
    })?;
    if recorded {
        Err(DbError::DamagedDatabase)
    } else {
        Ok(())
    }
}
/// Publish one verified range of `chunks` consecutive chunks from `first`,
/// or the header (`first` = -1), as one file and one row (Appendix C.3). Its name
/// is recorded as being written before any byte is written, the bytes are
/// written with no writer held (§21.2), and the row replaces that record in
/// the transaction that publishes it. The shared cache-write lock, held
/// throughout, keeps opening from taking the record as abandoned.
pub(super) fn put<L>(
    access: &DatabaseAccess<L>,
    file: &FileRef,
    first: i64,
    chunks: i64,
    name: &FileName,
    bytes: &[u8],
) -> Result<(), DbError> {
    if chunks < 1 || (first < 0 && chunks != 1) {
        return Err(DbError::Invariant {
            what: "a cached range covers whole chunks, or only the header",
        });
    }
    let _writing = access.directory.lock_cache_write()?;
    let recorded = access.with_writer(|db, _| {
        db.transaction(|db: &StoreSql| {
            if db.query_row(&format!("SELECT {CACHE_NAME_USED_SQL}"), [name.as_str()], |r| {
                r.get::<_, bool>(0)
            })? {
                return Err(DbError::FileNameReused { name: name.as_str().to_owned() });
            }
            // Stored entries never overlap: a range already covered in part
            // is not written at all.
            if overlaps(db, file, first, chunks)? {
                return Ok(false);
            }
            db.execute("INSERT INTO _coven_cache_writes(path) VALUES(?1)", [name.as_str()])?;
            Ok(true)
        })
    })?;
    if !recorded {
        return Ok(());
    }
    let published = access
        .directory
        .file(FileArea::Cache, name)
        .write_recorded(bytes)
        .map_err(DbError::from)
        .and_then(|()| {
            access.with_writer(|db, _| {
                db.transaction(|db| publish_range(db, file, first, chunks, name, bytes))
            })
        });
    let result = match published {
        Ok(true) => return Ok(()),
        // Another handle published part of this range meanwhile; these
        // bytes are left unused.
        Ok(false) => Ok(()),
        Err(error) => Err(error),
    };
    coven_database_base::write_failure::after_cleanup(result, release(access, name))
}

/// Remove an unpublished range's bytes: its record becomes a recorded
/// removal, unless publication already made it one, and the bytes go once
/// the writer is free. Returns the failures; a record they leave is
/// removed by the next open.
fn release<L>(access: &DatabaseAccess<L>, name: &FileName) -> Vec<DbError> {
    let recorded = access.with_writer(|db, _| {
        db.transaction(|db: &StoreSql| {
            if db.execute("DELETE FROM _coven_cache_writes WHERE path=?1", [name.as_str()])? == 1 {
                coven_database_domains::files::file_removals::record_cached(db, name.as_str())?;
            }
            Ok(())
        })
    });
    match recorded {
        Ok(()) => {
            access.remove_released(coven_database_domains::files::file_removals::choose_cache(&[name
                .as_str()
                .to_owned()]))
        }
        Err(error) => vec![error],
    }
}

#[cfg(test)]
#[path = "file_cache_tests.rs"]
pub(crate) mod tests;
