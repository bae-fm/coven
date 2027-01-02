//! Ciphertext staging outside the application writer.
use crate::ClaimAttempt;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use std::io::{self, Read};

/// A claim attempt's path and bytes, ready to record.
pub struct PreparedClaim<R> {
    pub(crate) attempt: ClaimAttempt<R>,
    pub(crate) digest: coven_crypto::ObjectDigest,
    pub(crate) size: u64,
}

/// The input database owns this temporary table and its transaction. A failed
/// preparation rolls it back; a successful journal commit drops it before return.
pub fn prepare<T>(
    db: &StoreSql,
    mut attempt: ClaimAttempt<impl Read>,
    consume: impl FnOnce(PreparedClaim<PreparedBytes<'_>>) -> Result<T, DbError>,
) -> Result<T, DbError> {
    db.batch("CREATE TEMP TABLE _coven_prepared_claim(chunk INTEGER PRIMARY KEY,bytes BLOB NOT NULL) STRICT")?;
    let mut hash = coven_crypto::ObjectHasher::new();
    let mut size = 0;
    for chunk in 0i64.. {
        let bytes = crate::sending::claim::read_chunk(&mut attempt.bytes)?;
        if bytes.is_empty() {
            break;
        }
        hash.update(&bytes);
        size += bytes.len() as u64;
        db.execute("INSERT INTO temp._coven_prepared_claim VALUES(?1,?2)", (chunk, bytes))?;
    }
    let result = consume(PreparedClaim {
        attempt: ClaimAttempt {
            path: attempt.path,
            membership: attempt.membership,
            bytes: PreparedBytes {
                db,
                chunk: 0,
                current: io::Cursor::new(Vec::new()),
                ended: false,
            },
        },
        digest: hash.finish(),
        size,
    })?;
    db.batch("DROP TABLE temp._coven_prepared_claim")?;
    Ok(result)
}

/// The bytes of a prepared claim as they are read.
pub struct PreparedBytes<'a> {
    db: &'a StoreSql,
    chunk: i64,
    current: io::Cursor<Vec<u8>>,
    ended: bool,
}
impl Read for PreparedBytes<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        loop {
            let length = self.current.read(output)?;
            if length > 0 || self.ended {
                return Ok(length);
            }
            let bytes: Option<Vec<u8>> = self
                .db
                .query_row(
                    "SELECT (SELECT bytes FROM temp._coven_prepared_claim WHERE chunk=?1)",
                    [self.chunk],
                    |row| row.get(0),
                )
                .map_err(io::Error::other)?;
            match bytes {
                Some(bytes) => {
                    self.current = io::Cursor::new(bytes);
                    self.chunk += 1;
                }
                None => self.ended = true,
            }
        }
    }
}
