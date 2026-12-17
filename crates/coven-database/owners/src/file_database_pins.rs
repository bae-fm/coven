//! The pins coven keeps for files kept here (§17.8), as the file owner
//! reads and settles them.

use super::{file_ref, FileDatabase};
use coven_database_base::DbError;
use coven_database_domains::FileRef;
use coven_foundation::files::StagedName;

impl FileDatabase {
    /// The files a switch to the cloud asked this device to keep whole, each
    /// with the copy its cache copy is made from and its wait (§17.8).
    pub async fn pin_requests(&self) -> Result<Vec<coven_database_domains::PinRequest>, DbError> {
        self.read(|db, _| coven_database_domains::files::file_pins::read(db)).await
    }
    /// The file of request `id` left the stored bytes the request asked to
    /// keep: the request, its record and wait end, and the copy it kept goes
    /// once nothing else names it.
    pub async fn end_pin_request(&self, id: i64) -> Result<(), DbError> {
        self.database
            .call(move |inner| {
                // The released copy goes once the writer is free (§21.2).
                inner.with_files("end a pin request", |writer, _, _| {
                    coven_database_base::pending::state_transaction(writer, |db| {
                        coven_database_domains::files::file_pins::end_request(db, id).map(drop)
                    })
                })
            })
            .await
    }
    /// Make the pin request `id` asked for from `prepared`, ending the
    /// request in the same write, and return true (§17.8). A request that
    /// ended since it was read, by the app's unpin or the file leaving,
    /// makes nothing: false.
    pub async fn keep(
        &self,
        prepared: coven_database_domains::PreparedPin,
        id: i64,
    ) -> Result<bool, DbError> {
        self.database
            .write(move |sql| {
                if !sql.end_pin_request(id)? {
                    return Ok(false);
                }
                sql.pin(prepared)?;
                Ok(true)
            })
            .await
    }
    /// The cache copy couldn't be made from coven's copy for request `id`:
    /// the pin downloads from storage instead.
    pub async fn drop_pin_copy(&self, id: i64) -> Result<(), DbError> {
        self.database
            .call(move |inner| {
                inner.with_files("drop a pin's copy", |writer, _, _| {
                    writer.transaction(|db| {
                        coven_database_domains::files::file_pins::drop_copy(db, id)
                    })
                })
            })
            .await
    }
    /// Record a failed attempt at the pin `request` asked for as its record,
    /// with its next wait or none, in one transaction. A request already
    /// ended records nothing.
    pub async fn fail_pin<P: coven_database_base::PendingValue>(
        &self,
        request: &coven_database_domains::PinRequest,
        record: P,
        retry: Option<coven_database_base::RetryWait>,
    ) -> Result<(), DbError> {
        let (id, file) = (request.id, request.file);
        self.run(move |db, call, _, _, _| {
            coven_database_base::pending::state_transaction(db, |db| {
                if record.pin_of() != Some(file) {
                    return Err(DbError::Invariant {
                        what: "a kept pin's failure is its own record",
                    });
                }
                if !db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM _coven_pin_requests WHERE id=?1)",
                    [id],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Ok(());
                }
                coven_database_base::retry::save_failure(
                    db,
                    call,
                    &record,
                    coven_database_base::RetrySubject::Pin(id),
                    retry.as_ref(),
                )
            })
        })
        .await
    }
    /// The first-read plaintext hash of one chunk of coven's copy, which the
    /// cache copy made from it checks.
    #[expect(
        clippy::map_err_ignore,
        reason = "a stored value that won't convert is damage, a computed one a broken invariant"
    )]
    pub async fn copy_chunk_hash(
        &self,
        copy: &StagedName,
        index: u64,
    ) -> Result<coven_crypto::ContentHash, DbError> {
        let copy = copy.as_str().to_owned();
        self.read(move |db, _| {
            let index = i64::try_from(index)
                .map_err(|_| DbError::Invariant { what: "a chunk index fits SQLite" })?;
            let hash = db
                .query(
                    "SELECT hash FROM _coven_copy_chunks WHERE path=?1 AND chunk=?2",
                    sqlive::rusqlite::params![copy, index],
                    |r| r.get::<_, Vec<u8>>(0),
                )?
                .pop()
                .ok_or(DbError::DamagedDatabase)?;
            coven_database_base::file_hashes::stored_hash(hash)
        })
        .await
    }
    /// Open coven's copy a pin request keeps, which must still have the
    /// file's size; it touches only the disk.
    pub async fn open_pin_copy(
        &self,
        file: &FileRef,
        copy: &StagedName,
    ) -> Result<coven_database_domains::LocalFileStream, coven_database_domains::LocalFileError>
    {
        let (id, size, copy) = (file.id().to_string(), file.size(), copy.clone());
        self.database
            .call(move |inner| file_ref::open_copy(&inner.access.directory, &id, size, &copy))
            .await
    }
}
