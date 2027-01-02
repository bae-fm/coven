//! Durable retry deadlines (§6.7).
//!
//! Before an automatic retry waits, its owner persists the not-before
//! wall-clock deadline `T` and the full wait `W` with the work: one row per
//! operation, queued upload, pin coven keeps, download, audience that waits
//! for an object, the joiner's approval poll, or the provider cooldown. A
//! running session enforces the wait monotonically; reopening arms
//! `max(0, min(T - now, W))` from these rows. An operation's, upload's, pin's
//! or download's row is deleted with that work, an operation's also when its
//! pending condition clears (it advanced, or the app retried it), and an
//! audience's with its wait for a reload or rebuild (§18.3). The app's own
//! reads keep none: only its next call tries again (§17.7).

use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::{DbError, DownloadId, OperationId};
use std::time::{Duration, SystemTime};

/// The work a persisted wait delays.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RetrySubject {
    /// A journal operation.
    Operation(OperationId),
    /// A queued file upload, by its queue id, which is never another
    /// upload's.
    Upload(i64),
    /// A file a switch to the cloud asked this device to keep, which coven
    /// downloads whole itself (§17.8), by its request's id: a later request
    /// for the same file is another subject.
    Pin(i64),
    /// A download the app asked for (§17.8).
    Download(DownloadId),
    /// An audience whose load or rebuild met a missing object (§18.3), by the
    /// id of its wait, which is never another wait's.
    Audience(i64),
    /// The joining device's polling for its request's outcome (§13.2).
    Join,
    /// A failed sequence pass.
    Sync,
    /// The provider/account cooldown a `Retry-After` requested; every
    /// consumer of the store's connection waits for it.
    Provider,
}

/// A persisted wait: `T` and `W`, and the consecutive unsuccessful attempts
/// that chose `W`, so reopening does not reset the backoff exponent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryWait {
    /// Consecutive unsuccessful attempts; zero for a provider cooldown.
    pub failures: u32,
    /// `T`: the wall-clock time before which no automatic attempt starts.
    pub not_before: SystemTime,
    /// `W`: the full wait chosen when `T` was persisted.
    pub wait: Duration,
}
impl RetryWait {
    /// A wait as a retry column set stores it: failures, `T` and `W` in
    /// milliseconds.
    pub fn stored(failures: i64, not_before: &[u8], wait: i64) -> Result<Self, DbError> {
        Ok(Self {
            failures: u32::try_from(failures).map_err(|_overflow| DbError::DamagedDatabase)?,
            not_before: crate::user_file::decode_time(not_before)?,
            wait: crate::stored_millis::stored_wait(wait)?,
        })
    }
}

/// The row's one subject column and its value.
pub enum Key {
    /// A wait that covers a whole part of sync.
    Scope(&'static str),
    /// A wait of the operation with this id.
    Operation(i64),
    /// A wait of the upload with this id.
    Upload(i64),
    /// A wait of the pin request with this id.
    Pin(i64),
    /// A wait of the download with this id.
    Download(i64),
    /// A wait of the audience whose wait for data has this id.
    Audience(i64),
}

/// The table and id that hold `subject`'s retry deadline.
pub fn key(subject: RetrySubject) -> Key {
    match subject {
        RetrySubject::Operation(id) => Key::Operation(id.0),
        RetrySubject::Upload(id) => Key::Upload(id),
        RetrySubject::Pin(id) => Key::Pin(id),
        RetrySubject::Download(id) => Key::Download(id.0),
        RetrySubject::Audience(id) => Key::Audience(id),
        RetrySubject::Join => Key::Scope("join"),
        RetrySubject::Sync => Key::Scope("sync"),
        RetrySubject::Provider => Key::Scope("provider"),
    }
}

/// The statements on `_coven_retries` for one subject column: read its
/// row, insert one, end its wait and delete it, each with the subject as
/// `?1`.
pub struct KeyStatements {
    find: &'static str,
    insert: &'static str,
    end: &'static str,
    delete: &'static str,
}

/// The statements of the scopes' retry deadlines.
pub const SCOPE: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE scope=?1",
    insert: "INSERT INTO _coven_retries(scope,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE scope=?1",
    delete: "DELETE FROM _coven_retries WHERE scope=?1",
};

/// The statements of the operations' retry deadlines.
pub const OPERATION: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE operation=?1",
    insert: "INSERT INTO _coven_retries(operation,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE operation=?1",
    delete: "DELETE FROM _coven_retries WHERE operation=?1",
};

/// The statements of the uploads' retry deadlines.
pub const UPLOAD: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE upload=?1",
    insert: "INSERT INTO _coven_retries(upload,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE upload=?1",
    delete: "DELETE FROM _coven_retries WHERE upload=?1",
};

/// The statements of the pin requests' retry deadlines.
pub const PIN: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE pin=?1",
    insert: "INSERT INTO _coven_retries(pin,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE pin=?1",
    delete: "DELETE FROM _coven_retries WHERE pin=?1",
};

/// The statements of the downloads' retry deadlines.
pub const DOWNLOAD: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE download=?1",
    insert: "INSERT INTO _coven_retries(download,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE download=?1",
    delete: "DELETE FROM _coven_retries WHERE download=?1",
};

/// The statements of the audiences' retry deadlines.
pub const AUDIENCE: KeyStatements = KeyStatements {
    find: "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries WHERE audience=?1",
    insert: "INSERT INTO _coven_retries(audience,failures,not_before,wait) VALUES(?1,?2,?3,?4)",
    end: "UPDATE _coven_retries SET not_before=?2,wait=0 WHERE audience=?1",
    delete: "DELETE FROM _coven_retries WHERE audience=?1",
};

impl Key {
    /// The value the key's column holds.
    pub fn value(&self) -> sqlive::rusqlite::types::Value {
        match self {
            Self::Scope(scope) => sqlive::rusqlite::types::Value::Text((*scope).into()),
            Self::Operation(id)
            | Self::Upload(id)
            | Self::Pin(id)
            | Self::Download(id)
            | Self::Audience(id) => sqlive::rusqlite::types::Value::Integer(*id),
        }
    }

    /// The statements of this key's table.
    pub fn statements(&self) -> KeyStatements {
        match self {
            Self::Scope(_) => SCOPE,
            Self::Operation(_) => OPERATION,
            Self::Upload(_) => UPLOAD,
            Self::Pin(_) => PIN,
            Self::Download(_) => DOWNLOAD,
            Self::Audience(_) => AUDIENCE,
        }
    }
}

/// The columns of a retry deadline's row.
pub fn read_row(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<RawRow> {
    Ok(RawRow {
        scope: row.get(0)?,
        operation: row.get(1)?,
        upload: row.get(2)?,
        pin: row.get(3)?,
        download: row.get(4)?,
        audience: row.get(5)?,
        failures: row.get(6)?,
        not_before: row.get(7)?,
        wait: row.get(8)?,
    })
}

/// A retry deadline as its row holds it.
pub struct RawRow {
    scope: Option<String>,
    operation: Option<i64>,
    upload: Option<i64>,
    pin: Option<i64>,
    download: Option<i64>,
    audience: Option<i64>,
    failures: i64,
    not_before: Vec<u8>,
    wait: i64,
}

impl RawRow {
    /// The subject and wait the row holds.
    pub fn decode(self) -> Result<(RetrySubject, RetryWait), DbError> {
        let ids = [self.operation, self.upload, self.pin, self.download, self.audience];
        let subject = match (self.scope.as_deref(), ids) {
            (None, [Some(id), None, None, None, None]) => RetrySubject::Operation(OperationId(id)),
            (None, [None, Some(id), None, None, None]) => RetrySubject::Upload(id),
            (None, [None, None, Some(id), None, None]) => RetrySubject::Pin(id),
            (None, [None, None, None, Some(id), None]) => RetrySubject::Download(DownloadId(id)),
            (None, [None, None, None, None, Some(id)]) => RetrySubject::Audience(id),
            (Some("join"), [None, None, None, None, None]) => RetrySubject::Join,
            (Some("sync"), [None, None, None, None, None]) => RetrySubject::Sync,
            (Some("provider"), [None, None, None, None, None]) => RetrySubject::Provider,
            _ => return Err(DbError::DamagedDatabase),
        };
        Ok((subject, RetryWait::stored(self.failures, &self.not_before, self.wait)?))
    }
}

/// Every retry deadline.
pub fn read_all(db: &StoreSql) -> Result<Vec<(RetrySubject, RetryWait)>, DbError> {
    db.query(
        "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries",
        [],
        read_row,
    )?
    .into_iter()
    .map(RawRow::decode)
    .collect()
}

/// The retry deadline of `subject`, if it has one.
pub fn find(db: &StoreSql, subject: RetrySubject) -> Result<Option<RetryWait>, DbError> {
    crate::live_reads::once(&find_read(subject), db)
}

/// The wait `subject` keeps, if any.
pub fn find_read(
    subject: RetrySubject,
) -> crate::live_reads::CovenRead<impl Send + 'static, Option<RetryWait>> {
    let key = key(subject);
    let sql = key.statements().find;
    crate::live_reads::CovenRead::new(
        sql,
        move || crate::live_reads::bound(&[&key.value()]),
        read_row,
    )
    .then(|mut rows| rows.pop().map(|row| row.decode().map(|(_, wait)| wait)).transpose())
}

/// `W` is stored in whole milliseconds, rounded up so a persisted wait never
/// shortens the one the session armed.
pub fn millis(wait: &RetryWait) -> Result<i64, DbError> {
    crate::stored_millis::millis(wait.wait, crate::stored_millis::Round::Up)
        .ok_or(DbError::Invariant { what: "a retry wait fits SQLite's integer" })
}

/// Replace the subject's wait.
pub fn save(db: &StoreSql, subject: RetrySubject, wait: &RetryWait) -> Result<(), DbError> {
    clear(db, subject)?;
    let key = key(subject);
    db.execute(
        key.statements().insert,
        sqlive::rusqlite::params![
            key.value(),
            i64::from(wait.failures),
            crate::user_file::encode_time(wait.not_before),
            millis(wait)?,
        ],
    )?;
    Ok(())
}

/// Record a failed attempt's pending `record` with the subject's next wait,
/// or with none, in the caller's transaction.
pub fn save_failure<P: crate::PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    record: &P,
    subject: RetrySubject,
    wait: Option<&RetryWait>,
) -> Result<(), DbError> {
    crate::pending::save(db, call, record)?;
    set(db, subject, wait)
}

/// Replace the subject's wait, or end it when there is none.
pub fn set(db: &StoreSql, subject: RetrySubject, wait: Option<&RetryWait>) -> Result<(), DbError> {
    match wait {
        Some(wait) => save(db, subject, wait),
        None => clear(db, subject),
    }
}

/// End the subject's wait at `now` in place: `T = now`, `W = 0`, keeping its
/// failure count.
pub fn end(db: &StoreSql, subject: RetrySubject, now: SystemTime) -> Result<(), DbError> {
    let key = key(subject);
    db.execute(
        key.statements().end,
        sqlive::rusqlite::params![key.value(), crate::user_file::encode_time(now)],
    )?;
    Ok(())
}

/// Delete `subject`'s retry deadline.
pub fn clear(db: &StoreSql, subject: RetrySubject) -> Result<(), DbError> {
    let key = key(subject);
    db.execute(key.statements().delete, [key.value()])?;
    Ok(())
}

/// Delete every audience's retry deadline.
pub(crate) fn clear_audiences(db: &StoreSql) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_retries WHERE audience IS NOT NULL", [])?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_retries(operation,upload,failures,not_before,wait)
           SELECT CASE WHEN i%2=0 THEN i END,CASE WHEN i%2=1 THEN i END,1,zeroblob(13),1000 FROM fixture;
         INSERT INTO _coven_retries(download,failures,not_before,wait)
           SELECT i,1,zeroblob(13),1000 FROM fixture WHERE i%4>=2;
         INSERT INTO _coven_retries(scope,failures,not_before,wait)
           VALUES('join',1,zeroblob(13),1000),('provider',0,zeroblob(13),600000);",
    )
    .unwrap();
}
