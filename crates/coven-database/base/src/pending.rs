//! Typed persistence for sync-owned pending values, without depending on providers.

use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::{DbError, OperationId};
use coven_foundation::id_source::{DeviceId, FileId, ObjectId};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;

/// One build of coven, as a pending record names the build that recorded it.
/// Sync reads it from the binary that holds coven's code, and the store opens
/// with it (§19.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BuildId(pub u128);

/// Which of this device's work on a file's stored bytes a record is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileWork {
    /// Its upload of them, and its reads of their staged original.
    Upload,
    /// Its downloads of them, for the app's pins, whose failures alone are
    /// recorded. A download's record lasts only while a file over the bytes
    /// does (§19.1).
    Download,
}

/// Sync supplies its complete typed record; the database owns its atomic lifetime.
/// The associated subject is the stable key, independent of the reason.
///
/// `coven_pending` reads the record's JSON: its `subject` and `reason`, when
/// present, are enum variants as serde writes them, and an `Original` reason's
/// `path` is an array of the path's bytes. JSON of another shape fails the
/// write that stores it as a damaged database.
pub trait PendingValue: Serialize + DeserializeOwned + Send + 'static {
    /// Report a batch consumed after a preceding removal or key replacement.
    fn writes_refused(
        slot: coven_merge::Slot,
        cutoff: coven_merge::Slot,
        cause: crate::WriteCutoff,
    ) -> Self;
    /// Report an audience whose selected boundary has no committed data input.
    fn reload(audience: coven_merge::Audience) -> Self;
    /// Report one account's unresolved intended sharing change.
    fn provider_access(operation: OperationId, account: String, grant: bool) -> Self;
    /// Stable identity, ordered as the app presents it.
    type Subject: Serialize + Ord;
    /// The work that cannot advance.
    fn subject(&self) -> &Self::Subject;
    /// The journal row, if this record describes an operation.
    fn operation(&self) -> Option<OperationId>;
    /// The stored object this record describes, by its uploader and id,
    /// and which work on it, if any: how coven's views join a record to
    /// the rows whose file it is.
    fn object(&self) -> Option<(FileWork, DeviceId, ObjectId)>;
    /// The move this record describes, if any: cancelling the move ends it.
    fn move_of(&self) -> Option<crate::MoveId>;
    /// The file whose pin coven keeps this record describes, if any: the
    /// record ends with the pin request.
    fn pin_of(&self) -> Option<FileId>;
    /// Sequence slot whose progress clears this observation.
    fn slot(&self) -> Option<coven_merge::Slot>;
    /// Whether a slot coverage including this object without applying it, as a
    /// loaded snapshot's do, also end this observation: true for a write that
    /// waits, false for a verdict on its bytes, which loading never clears (§19.1).
    fn ends_when_covered(&self) -> bool;
    /// Whether automatic work can retry, given the build that recorded this
    /// record, the build that opened the store and the app's installed schema
    /// version.
    fn can_retry(&self, recorded: BuildId, current: BuildId, schema_version: u32) -> bool;
    /// The text of the error behind this record, which `_coven_pending`
    /// keeps beside it in the same write: none when no error was met in
    /// this run, or when an app call received it.
    fn cause(&self) -> Option<&str>;
    /// This record as read back, with the cause its row keeps.
    fn with_cause(self, cause: Option<String>) -> Self;
}

/// A subject as `_coven_pending.subject` keys its record: the subject's
/// JSON, which sync's types give one spelling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectKey(Vec<u8>);

impl SubjectKey {
    /// The key of `subject`'s record.
    pub fn of<S: Serialize>(subject: &S) -> Result<Self, DbError> {
        serde_json::to_vec(subject).map(Self).map_err(DbError::StateEncoding)
    }
}

impl sqlive::rusqlite::ToSql for SubjectKey {
    fn to_sql(&self) -> sqlive::rusqlite::Result<sqlive::rusqlite::types::ToSqlOutput<'_>> {
        self.0.to_sql()
    }
}

impl sqlive::rusqlite::types::FromSql for SubjectKey {
    fn column_result(
        value: sqlive::rusqlite::types::ValueRef<'_>,
    ) -> sqlive::rusqlite::types::FromSqlResult<Self> {
        Vec::column_result(value).map(Self)
    }
}

/// The SELECT of pending records that [`StoredRecord::read`] reads.
pub const SELECT: &str =
    "SELECT subject,value,operation,slot_key,work,device,object,build,move,pin,cause,id FROM _coven_pending";

/// One pending record as its table holds it.
pub struct StoredRecord {
    /// Its place in the order the records arose.
    position: i64,
    subject: SubjectKey,
    value: Vec<u8>,
    operation: Option<i64>,
    slot_key: Option<Vec<u8>>,
    object: Option<(String, DeviceId, ObjectId)>,
    /// The build of coven that recorded it.
    build: BuildId,
    moved: Option<i64>,
    pin: Option<String>,
    cause: Option<String>,
}
impl StoredRecord {
    /// The record `row` holds.
    pub fn read(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<Self> {
        Ok(Self {
            subject: row.get(0)?,
            value: row.get(1)?,
            operation: row.get(2)?,
            slot_key: row.get(3)?,
            object: match (
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<DeviceId>>(5)?,
                row.get::<_, Option<ObjectId>>(6)?,
            ) {
                (Some(work), Some(device), Some(object)) => Some((work, device, object)),
                (None, None, None) => None,
                _ => {
                    return Err(crate::write_encoding::damaged(
                        4,
                        sqlive::rusqlite::types::Type::Text,
                    ))
                }
            },
            build: BuildId(u128::from_be_bytes(row.get(7)?)),
            moved: row.get(8)?,
            pin: row.get(9)?,
            cause: row.get(10)?,
            position: row.get(11)?,
        })
    }
    /// The record, decoded.
    pub fn decode<P: PendingValue>(&self) -> Result<P, DbError> {
        let record: P = serde_json::from_slice(&self.value).map_err(DbError::StateEncoding)?;
        if SubjectKey::of(record.subject())? != self.subject
            || record.operation().map(|id| id.0) != self.operation
            || record.move_of().map(|id| id.0) != self.moved
            || record.pin_of().map(|file| file.to_string()) != self.pin
            || stored_slot_key(&record) != self.slot_key
            || stored_object(&record)
                != self
                    .object
                    .as_ref()
                    .map(|(work, device, object)| (work.as_str(), *device, *object))
        {
            return Err(DbError::DamagedDatabase);
        }
        Ok(record.with_cause(self.cause.clone()))
    }
}

/// Every record, in the order the records arose, as `coven_pending` lists
/// them by position.
pub fn read<P: PendingValue>(db: &StoreSql) -> Result<Vec<P>, DbError> {
    Ok(positioned(db)?.into_iter().map(|(_, record)| record).collect())
}

/// Every record with its place, in the order the records arose, as
/// `coven_pending.position` names it.
pub fn positioned<P: PendingValue>(db: &StoreSql) -> Result<Vec<(i64, P)>, DbError> {
    db.query(&format!("{SELECT} ORDER BY id"), [], StoredRecord::read)?
        .iter()
        .map(|stored| Ok((stored.position, stored.decode::<P>()?)))
        .collect()
}

/// Save `$record` on `$db`, a store's open write or a test's connection
/// outside any store, as recorded by the build `$build`. Both expand this one
/// body, so a test records a pending record as a store does.
macro_rules! save_record {
    ($db:expr, $build:expr, $record:expr) => {{
        let (db, build, record): (_, BuildId, _) = ($db, $build, $record);
        let subject = SubjectKey::of(record.subject())?;
        let value = serde_json::to_vec(record).map_err(DbError::StateEncoding)?;
        let (work, device, object) = match stored_object(record) {
            Some((work, device, object)) => (Some(work), Some(device), Some(object)),
            None => (None, None, None),
        };
        // A download of bytes no file over them names any more records
        // nothing: no pin or read can try them again. The cause is the
        // record's, written with it.
        db.execute(
            "INSERT INTO _coven_pending(subject,value,operation,slot_key,work,device,object,build,move,pin,cause)
             SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11
             WHERE ?5 IS NOT 'download' OR EXISTS(SELECT 1 FROM _coven_stored_files AS s WHERE s.device=?6 AND s.object=?7)
             ON CONFLICT(subject) DO UPDATE SET value=excluded.value,operation=excluded.operation,slot_key=excluded.slot_key,work=excluded.work,device=excluded.device,object=excluded.object,build=excluded.build,move=excluded.move,pin=excluded.pin,cause=excluded.cause
             WHERE value!=excluded.value OR build!=excluded.build OR cause IS NOT excluded.cause",
            sqlive::rusqlite::params![subject, value, record.operation().map(|id| id.0), stored_slot_key(record), work, device, object, build.0.to_be_bytes(), record.move_of(), record.pin_of(), record.cause()],
        )?;
        Ok::<(), DbError>(())
    }};
}

/// Save `record` under its subject, with the build that made it.
pub fn save<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    record: &P,
) -> Result<(), DbError> {
    pending_change(db, || save_record!(db, call.build(), record))
}

/// Save `record` on `connection`, a test's connection outside any store, as
/// `save` does in a store that `build` opened, so that coven's triggers show
/// it in `coven_pending`.
#[cfg(any(test, feature = "test-utils"))]
pub fn save_outside_store<P: PendingValue>(
    connection: &sqlive::rusqlite::Connection,
    build: BuildId,
    record: &P,
) -> Result<(), DbError> {
    save_record!(connection, build, record)
}

/// Opening clears every record's cause: a cause names an error the run that
/// wrote it met, and a later run has met none of its own yet (§19.1). It
/// runs before any app query observes the database.
pub fn forget_causes(db: &StoreSql) -> Result<(), DbError> {
    db.execute("UPDATE _coven_pending SET cause=NULL WHERE cause IS NOT NULL", [])?;
    Ok(())
}

/// Put each failed rebuild's waiting record, which the reload gate kept
/// aside, back in place of the record of its failure (§18.3).
pub fn restore_waiting_rebuilds(db: &StoreSql) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_pending SET value=(SELECT r.waiting FROM _coven_data_reloads r WHERE r.subject=_coven_pending.subject)
         WHERE subject IN (SELECT subject FROM _coven_data_reloads WHERE failed IS NOT NULL)",
        [],
    )?;
    Ok(())
}

/// Delete the record of `subject`.
pub fn clear<S: Serialize>(db: &StoreSql, subject: &S) -> Result<(), DbError> {
    clear_key(db, &SubjectKey::of(subject)?)
}

/// Clear the record of a subject already encoded for its key.
pub fn clear_key(db: &StoreSql, subject: &SubjectKey) -> Result<(), DbError> {
    pending_change(db, || {
        db.execute("DELETE FROM _coven_pending WHERE subject=?1", [subject])?;
        Ok(())
    })
}

/// Clear the record of the move `id`, whatever it says.
pub fn clear_move(db: &StoreSql, id: crate::MoveId) -> Result<(), DbError> {
    pending_change(db, || {
        db.execute("DELETE FROM _coven_pending WHERE move=?1", [id])?;
        Ok(())
    })
}

/// An operation's retry wait lives only while its condition does: advancing,
/// finishing or an explicit retry ends both (§6.7).
pub fn clear_operation(db: &StoreSql, id: OperationId) -> Result<(), DbError> {
    crate::retry::clear(db, crate::RetrySubject::Operation(id))?;
    pending_change(db, || {
        db.execute(CLEAR_OPERATION, [id.0])?;
        Ok(())
    })
}

/// Deletes the pending record of the operation with this id.
pub const CLEAR_OPERATION: &str = "DELETE FROM _coven_pending WHERE operation=?1";

/// Clear the pending record of the operation `id` on `connection`, a test's
/// connection outside any store, as `clear_operation` does. No test write
/// makes a retry wait outside a store, so this function clears no retry
/// wait.
#[cfg(any(test, feature = "test-utils"))]
pub fn clear_operation_outside_store(
    connection: &sqlive::rusqlite::Connection,
    id: OperationId,
) -> Result<(), DbError> {
    connection.execute(CLEAR_OPERATION, [id.0])?;
    Ok(())
}

/// Whether the operation `id` has a pending record.
pub fn operation_recorded(db: &StoreSql, id: OperationId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_pending WHERE operation=?1)",
        [id.0],
        |r| r.get(0),
    )?)
}

/// The record of the operation `id`, if it has one.
pub fn operation<P: PendingValue>(db: &StoreSql, id: OperationId) -> Result<Option<P>, DbError> {
    db.query(&format!("{SELECT} WHERE operation=?1"), [id.0], StoredRecord::read)?
        .pop()
        .map(|r| r.decode())
        .transpose()
}

/// Whether a subject has a local record.
pub fn recorded<S: Serialize>(db: &StoreSql, subject: &S) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_pending WHERE subject=?1)",
        [SubjectKey::of(subject)?],
        |r| r.get(0),
    )?)
}

/// A subject's stored record, if it has one.
pub fn stored<S: Serialize>(db: &StoreSql, subject: &S) -> Result<Option<StoredRecord>, DbError> {
    Ok(db
        .query(
            &format!("{SELECT} WHERE subject=?1"),
            [SubjectKey::of(subject)?],
            StoredRecord::read,
        )?
        .pop())
}

/// The current local record for a subject, if any.
pub fn find<P: PendingValue>(db: &StoreSql, subject: &P::Subject) -> Result<Option<P>, DbError> {
    stored(db, subject)?.map(|stored| stored.decode()).transpose()
}

/// Retry the record of `subject` if this build may, and return whether it did.
pub fn retry<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    subject: &P::Subject,
) -> Result<bool, DbError> {
    match stored(db, subject)? {
        None => Ok(true),
        Some(stored) => Ok(stored.decode::<P>()?.can_retry(
            stored.build,
            call.build(),
            crate::transaction_constants::schema_version(db, call)?,
        )),
    }
}

/// Make every record one `build` recorded, as a store opened by another
/// build of coven finds the records an earlier one wrote.
#[cfg(any(test, feature = "test-utils"))]
pub fn set_build(db: &StoreSql, build: BuildId) -> Result<(), DbError> {
    pending_change(db, || {
        db.execute("UPDATE _coven_pending SET build=?1", [build.0.to_be_bytes()])?;
        Ok(())
    })
}

fn slot_key(slot: coven_merge::Slot, covered: bool) -> Vec<u8> {
    let mut key = vec![u8::from(covered)];
    key.extend(slot.get().to_be_bytes());
    key
}
/// The kind of subject a pending record names a covered slot by.
pub const COVERED_SLOT: u8 = 1;

/// The record's stored object and work on it, as `_coven_pending` holds them.
fn stored_object<P: PendingValue>(record: &P) -> Option<(&'static str, DeviceId, ObjectId)> {
    record.object().map(|(work, device, object)| {
        let work = match work {
            FileWork::Upload => "upload",
            FileWork::Download => "download",
        };
        (work, device, object)
    })
}

fn stored_slot_key<P: PendingValue>(record: &P) -> Option<Vec<u8>> {
    Some(slot_key(record.slot()?, record.ends_when_covered()))
}

/// An applied reset clears data-related observations permanently (§19.4).
pub fn reset(db: &StoreSql) -> Result<(), DbError> {
    pending_change(db, || {
        db.execute("DELETE FROM _coven_pending AS p WHERE NOT EXISTS(SELECT 1 FROM _coven_provider_access a WHERE a.operation=p.operation)",[])?;
        Ok(())
    })
}

/// Kept progress removes only this installation's condition, in its transaction.
pub fn clear_slot(db: &StoreSql, slot: coven_merge::Slot) -> Result<(), DbError> {
    pending_change(db, || {
        for covered in [false, true] {
            db.execute("DELETE FROM _coven_pending WHERE slot_key=?1", [slot_key(slot, covered)])?;
        }
        Ok(())
    })
}

/// Snapshot coverage that passes a waiting write ends that
/// wait in the same transaction. Verdicts on a write's bytes remain (§19.1).
pub fn clear_covered_slots(db: &StoreSql) -> Result<(), DbError> {
    let waiting = db.query(
        "SELECT slot_key FROM _coven_pending WHERE slot_key>=?1 AND slot_key<?2",
        ([COVERED_SLOT].as_slice(), [COVERED_SLOT + 1].as_slice()),
        |row| row.get::<_, Vec<u8>>(0),
    )?;
    if waiting.is_empty() {
        return Ok(());
    }
    let applied = crate::sequence::applied(db)?;
    pending_change(db, || {
        for key in waiting {
            let slot = u64::from_be_bytes(key[1..].try_into().expect("eight-byte slot"));
            if slot <= applied {
                db.execute("DELETE FROM _coven_pending WHERE slot_key=?1", [key])?;
            }
        }
        Ok(())
    })
}

/// Run `run`, and tell the app of the pending records it changed.
pub fn pending_change<T>(
    sql: &StoreSql,
    run: impl FnOnce() -> Result<T, DbError>,
) -> Result<T, DbError> {
    run().map_err(|error| pending_failure(sql, error))
}

/// A transaction on `sql` that saves pending state: a failure fails the
/// handle, so every later call reports it.
pub fn state_transaction<T>(
    sql: &mut StoreSql,
    run: impl FnOnce(&StoreSql) -> Result<T, DbError>,
) -> Result<T, DbError> {
    let result = sql.transaction(run);
    result.map_err(|error| pending_failure(sql, error))
}

/// Run `run` in a transaction as `state_transaction` does, and change rows of
/// the store's tables in memory with `edit` in its commit.
pub fn state_transaction_with_host_rows<T>(
    sql: &mut StoreSql,
    run: impl FnOnce(&StoreSql) -> Result<T, DbError>,
    edit: impl FnOnce(&mut sqlive::HostRows<'_>),
) -> Result<T, DbError> {
    let result = sql.transaction_with_host_rows(run, edit);
    result.map_err(|error| pending_failure(sql, error))
}

/// Fail the handle `sql` serves when saving pending state failed, so every
/// later call reports it.
pub fn pending_failure(sql: &StoreSql, error: DbError) -> DbError {
    if matches!(error, DbError::StatePersistence(_)) {
        return error;
    }
    let error = Arc::new(error);
    sql.fail_handle(crate::store_failure::StoreFailure::State(error.clone()));
    DbError::StatePersistence(error)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_pending(subject,value,operation,slot_key,work,device,object,build)
           SELECT key,CAST('{}' AS BLOB),CASE WHEN i%2=0 THEN i END,
                  CAST(x'00' || n AS BLOB),CASE WHEN i%4=1 THEN 'upload' WHEN i%4=3 THEN 'download' END,
                  CASE WHEN i%2=1 THEN device END,
                  CASE WHEN i%2=1 THEN substr(key,17,16) END,zeroblob(16) FROM fixture;",
    )
    .unwrap();
}

/// Change the cause of half the fixture's records and delete every
/// eleventh record, so the audit can check that coven's triggers update the
/// tables they write from the records
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn change_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "UPDATE _coven_pending SET cause='changed' WHERE id%2=0;
         DELETE FROM _coven_pending WHERE id%11=0;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        ("pending.rs", "{SELECT} ORDER BY id", "_coven_pending") => {
            Some("pending returns every retained condition")
        }
        (
            "pending.rs",
            "SELECT subject,value,operation,slot_key,work,device,object,build,move,pin,cause,id FROM _coven_pending",
            "_coven_pending",
        ) => Some("pending returns every retained condition"),
        ("pending.rs", "UPDATE _coven_pending SET build=?1", "_coven_pending") => {
            Some("test support: every record becomes another build's")
        }
        (
            "pending.rs",
            "UPDATE _coven_pending SET cause=NULL WHERE cause IS NOT NULL",
            "_coven_pending",
        ) => Some("once per open: every record's cause names an error an earlier run met"),
        (
            "pending.rs",
            "DELETE FROM _coven_pending AS p WHERE NOT EXISTS(SELECT 1 FROM _coven_provider_access a WHERE a.operation=p.operation)",
            "p",
        ) => Some("reset visits every condition; provider-obligation lookups remain indexed"),
        ("pending.rs", template, "_coven_data_reloads" | "r") if template.contains("r.waiting") => {
            Some("opening the store tries each audience's failed rebuild again")
        }
        _ => None,
    }
}

/// Damage the one pending record to name a part of a file, which the
/// table's check refuses.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_record_work(db: &crate::sqlite::StoreSql) {
    db.batch(
        "PRAGMA ignore_check_constraints=ON; UPDATE _coven_pending SET work='upload';
         PRAGMA ignore_check_constraints=OFF;",
    )
    .unwrap()
}

/// Replace the one pending record's value with one of another type.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_record_value(db: &crate::sqlite::StoreSql) {
    db.batch("UPDATE _coven_pending SET value=CAST('{\"shape\":\"another type\"}' AS BLOB)")
        .unwrap()
}

/// Save the record `value` of `subject` twice, as two saves of one subject
/// do.
#[cfg(any(test, feature = "test-utils"))]
pub fn save_twice(
    db: &crate::sqlite::StoreSql,
    subject: &[u8],
    value: &[u8],
    build: crate::BuildId,
) {
    for _ in 0..2 {
        db.execute(
            "INSERT INTO _coven_pending(subject,value,build) VALUES(?1,?2,?3)
             ON CONFLICT(subject) DO UPDATE SET value=excluded.value",
            (subject, value, build.0.to_be_bytes()),
        )
        .unwrap();
    }
}
