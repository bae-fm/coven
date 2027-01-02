//! A pin's download that stopped (§17.8): the first bytes of a file's whole
//! encrypted copy, synced and kept apart from the cache, so the pin's next
//! run continues from them. The cache neither counts nor evicts them. They go
//! when the app cancels the pin or unpins the file, when the pin they became
//! publishes, or when the stored bytes they are of leave this device.

use super::{BytesWriting, CacheReservation, FileDatabase};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::FileRef;
use coven_foundation::files::FileName;

impl FileDatabase {
    /// The cache file a pin's run writes the whole copy of `file` to, and how
    /// many of its bytes are already kept: the partial copy an earlier
    /// run left, reserved again, or else `fresh`, reserved as a new
    /// file, with none. The bytes kept are whole chunks after the header,
    /// synced.
    #[expect(clippy::map_err_ignore, reason = "a stored name that won't decode is DamagedDatabase")]
    pub async fn reserve_pin_download(
        &self,
        file: &FileRef,
        fresh: FileName,
    ) -> Result<(CacheReservation, u64), DbError> {
        let database = &self.database;
        let writing = BytesWriting::of(database).await;
        let held = {
            let file = file.clone();
            database
                .call(move |inner| {
                    let found = inner.access.with_writer(|writer, call| {
                        coven_database_base::transaction_constants::read_with_constants(
                            writer,
                            call,
                            || partial(writer, &file),
                        )
                    })?;
                    let Some((path, size)) = found else {
                        return Ok(None);
                    };
                    let name = FileName::new(&path).map_err(|_| DbError::DamagedDatabase)?;
                    inner.staging.reserve([
                        coven_database_domains::files::file_removals::OwnedFile::Cached(
                            name.clone(),
                        ),
                    ]);
                    Ok::<_, DbError>(Some((
                        CacheReservation {
                            reserved: inner.staging.clone(),
                            file,
                            name,
                            writing: Some(writing),
                            partial: true,
                        },
                        size,
                    )))
                })
                .await?
        };
        match held {
            Some(held) => Ok(held),
            None => Ok((self.reserve_cache_file(file, fresh).await?, 0)),
        }
    }

    /// Keep the first `size` bytes of the reservation's cache file, which
    /// are synced, as the partial copy the pin's next run continues from.
    /// `NoLongerStored` when no record here names the file's stored bytes
    /// any more, and `PinChanged` when the app cancelled the pin or unpinned
    /// the file since the copy was reserved, which ended the partial (§17.8).
    pub async fn keep_pin_download(
        &self,
        reservation: &mut CacheReservation,
        size: u64,
    ) -> Result<(), DbError> {
        self.record_pin_download(reservation, size, false).await
    }

    /// Keep the reservation's cache file, `size` synced bytes, as the whole
    /// copy of its file, checked against the file's content hash, until the
    /// write that pins it. It fails as `keep_pin_download` does.
    pub async fn keep_whole_pin_download(
        &self,
        reservation: &mut CacheReservation,
        size: u64,
    ) -> Result<(), DbError> {
        self.record_pin_download(reservation, size, true).await
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "a size past SQLite's integer is TooLarge, which names the field and size"
    )]
    async fn record_pin_download(
        &self,
        reservation: &mut CacheReservation,
        size: u64,
        whole: bool,
    ) -> Result<(), DbError> {
        let (file, name, recorded) =
            (reservation.file.clone(), reservation.name.clone(), reservation.partial);
        let size = i64::try_from(size).map_err(|_| DbError::TooLarge {
            field: "partial pin download",
            actual: size,
            maximum: i64::MAX as u64,
        })?;
        self.run(move |db, _, _, _, _| {
            db.transaction(|db| record(db, &file, &name, Kept { size, whole }, recorded))
        })
        .await?;
        reservation.partial = true;
        Ok(())
    }

    /// The cache file of the partial download kept for `file`, and how many
    /// of its bytes are kept, for a test to look at.
    #[cfg(any(test, feature = "test-utils"))]
    #[expect(clippy::map_err_ignore, reason = "a stored name that won't decode is DamagedDatabase")]
    pub async fn pin_download_kept(
        &self,
        file: &FileRef,
    ) -> Result<Option<(FileName, u64)>, DbError> {
        let file = file.clone();
        let found = self.read(move |db, _| partial(db, &file)).await?;
        found
            .map(|(path, size)| {
                Ok((FileName::new(&path).map_err(|_| DbError::DamagedDatabase)?, size))
            })
            .transpose()
    }

    /// End the partial copy of `file`, whose bytes are not the file's:
    /// they go once the writer is free.
    pub async fn discard_pin_download(&self, file: &FileRef) -> Result<(), DbError> {
        let file = file.clone();
        let chosen = self
            .run(move |db, _, _, _, _| {
                let object = coven_database_domains::files::cache_records::object_path_of(&file)?;
                let paths = coven_database_domains::files::cache_records::remove_partial(
                    db,
                    file.namespace(),
                    &object,
                )?;
                Ok::<_, DbError>(coven_database_domains::files::file_removals::choose_cache(&paths))
            })
            .await?;
        self.removed(chosen).await
    }
}

/// The partial copy kept of `file`: its cache file and how many bytes of
/// it are kept.
#[expect(clippy::map_err_ignore, reason = "a stored size that won't convert is DamagedDatabase")]
fn partial(db: &StoreSql, file: &FileRef) -> Result<Option<(String, u64)>, DbError> {
    let found = db
        .query(
            "SELECT path,size FROM _coven_cache_partials WHERE namespace=?1 AND object_path=?2",
            (file.namespace(), coven_database_domains::files::cache_records::object_path_of(file)?),
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )?
        .pop();
    found
        .map(|(path, size)| Ok((path, u64::try_from(size).map_err(|_| DbError::DamagedDatabase)?)))
        .transpose()
}

/// What a cache file holds of a file's copy: its first `size` bytes, synced,
/// and whether they are the whole copy, checked.
#[derive(Clone, Copy)]
struct Kept {
    size: i64,
    whole: bool,
}

/// Record that `name` holds `kept` of `file`'s copy: its row updated when it is
/// `recorded`, which an unpin may have taken, and else made, naming the file's
/// copy as a partial for the first time.
fn record(
    db: &StoreSql,
    file: &FileRef,
    name: &FileName,
    kept: Kept,
    recorded: bool,
) -> Result<(), DbError> {
    if !coven_database_domains::files::cache_records::named(db, file)? {
        return Err(DbError::NoLongerStored { file: file.id() });
    }
    // A cancel takes the partial copy, and a download still running after it
    // makes no other.
    if !coven_database_domains::files::file_downloads::pin_asked(db, file.id())? {
        return Err(DbError::PinChanged { file: file.id() });
    }
    let object = coven_database_domains::files::cache_records::object_path_of(file)?;
    if recorded {
        let updated = db.execute(
            "UPDATE _coven_cache_partials SET size=?4,whole=?5
             WHERE namespace=?1 AND object_path=?2 AND path=?3",
            sqlive::rusqlite::params![
                file.namespace(),
                object,
                name.as_str(),
                kept.size,
                kept.whole
            ],
        )?;
        return if updated == 1 { Ok(()) } else { Err(DbError::PinChanged { file: file.id() }) };
    }
    // The reservation's cleanup record goes before the row names its bytes.
    coven_database_domains::files::file_removals::keep(db, "cache", name.as_str())?;
    db.execute(
        "INSERT INTO _coven_cache_partials(namespace,object_path,path,size,whole)
         VALUES(?1,?2,?3,?4,?5)",
        sqlive::rusqlite::params![file.namespace(), object, name.as_str(), kept.size, kept.whole],
    )?;
    Ok(())
}
