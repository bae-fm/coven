//! What a read, a local write or applying a slot reads of coven's state that
//! the transaction can't change: the schema version and each synced column's
//! and foreign key's registered id. None runs a migration or DDL, so coven
//! reads each constant once per transaction rather than once for every row or
//! statement, and reads it again in the next transaction. Coven keeps a
//! write's own authored parts too, and changes them only where the write
//! records them (write_sources.rs).

use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::write_failure::{hosted, Hosted};
use crate::DbError;
use coven_merge::Audience;
use sqlive::CookieScope;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;

/// The values a transaction reads once, since they can't change during it.
#[derive(Default)]
pub struct TransactionConstants {
    active: Cell<bool>,
    schema_version: Cell<Option<u32>>,
    columns: RefCell<HashMap<(String, String), i64>>,
    foreign_keys: RefCell<HashMap<(String, Vec<u8>), i64>>,
    parts: RefCell<HashMap<PartKey, Option<AuthoredPart>>>,
}

/// An authored part's write id, as coven stores it, and audience.
pub type PartKey = (Vec<u8>, Audience);

/// An authored part's encoded header.
pub type AuthoredPart = Vec<u8>;

/// Holds the constants and the schema cookie for one transaction. Dropping
/// the scope clears the kept constants and releases the cookie.
pub struct ConstantScope<'a> {
    constants: &'a TransactionConstants,
    _cookie: CookieScope<'a>,
}

impl Drop for ConstantScope<'_> {
    fn drop(&mut self) {
        self.constants.forget();
    }
}

impl TransactionConstants {
    /// Keep each constant once read, until [`Self::forget`].
    pub fn keep(&self) {
        self.active.set(true);
    }

    /// Read each value again.
    pub fn forget(&self) {
        self.active.set(false);
        self.schema_version.set(None);
        self.columns.borrow_mut().clear();
        self.foreign_keys.borrow_mut().clear();
        self.parts.borrow_mut().clear();
    }
}

impl StoreCall<'_> {
    /// The authored part now holds `part`, or none.
    pub fn authored_part_changed(
        &self,
        write: &[u8],
        audience: &Audience,
        part: Option<AuthoredPart>,
    ) {
        if self.constants().active.get() {
            self.constants().parts.borrow_mut().insert((write.to_vec(), audience.clone()), part);
        }
    }

    /// The authored part may have changed: read it afresh next time.
    pub fn forget_authored_part(&self, write: &[u8], audience: &Audience) {
        self.constants().parts.borrow_mut().remove(&(write.to_vec(), audience.clone()));
    }

    /// Every authored part of `audience` may have changed.
    pub fn forget_authored_parts(&self, audience: &Audience) {
        self.constants().parts.borrow_mut().retain(|(_, part), _| part != audience);
    }
}

/// Read each constant once until the returned scope drops. The caller's
/// transaction on `sql` runs no migration and no DDL.
pub fn keep_constants<'s>(sql: &'s StoreSql, call: &'s StoreCall<'_>) -> ConstantScope<'s> {
    let constants = call.constants();
    constants.keep();
    ConstantScope { constants, _cookie: sql.keep_schema_cookie() }
}

/// Run `read` in one snapshot, as `StoreSql::read_transaction`
/// does, and read each constant once. A read runs no migration and no
/// DDL.
pub fn read_with_constants<R, E: From<DbError>>(
    sql: &StoreSql,
    call: &StoreCall<'_>,
    read: impl FnOnce() -> Result<R, E>,
) -> Result<R, E> {
    let _constants = keep_constants(sql, call);
    sql.read_transaction(|| hosted(read)).map_err(Hosted::into_inner)
}

/// The app schema version the store is at.
pub fn schema_version(sql: &StoreSql, call: &StoreCall<'_>) -> Result<u32, DbError> {
    if let Some(version) = call.constants().schema_version.get() {
        return Ok(version);
    }
    #[cfg(any(test, feature = "test-utils"))]
    call.record_work(|work| work.constant_reads += 1);
    let version =
        sql.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0).map(|v| v as u32))?;
    if call.constants().active.get() {
        call.constants().schema_version.set(Some(version));
    }
    Ok(version)
}

/// The registered id of a synced column. Preparing the schema registers
/// every one, so a cell or live loss can only name a registered column
/// (Appendix B.1).
pub fn column_id(
    sql: &StoreSql,
    call: &StoreCall<'_>,
    table: &str,
    column: &str,
) -> Result<i64, DbError> {
    let key = (table.to_owned(), column.to_owned());
    if let Some(id) = call.constants().columns.borrow().get(&key) {
        return Ok(*id);
    }
    #[cfg(any(test, feature = "test-utils"))]
    call.record_work(|work| work.constant_reads += 1);
    let id: Option<i64> = sql.query_row(
        "SELECT (SELECT id FROM _coven_columns WHERE table_name=?1 AND column_name=?2)",
        sqlive::rusqlite::params![table, column],
        |r| r.get(0),
    )?;
    let id = id.unwrap_or_else(|| panic!("column {column} of {table} was never registered"));
    if call.constants().active.get() {
        call.constants().columns.borrow_mut().insert(key, id);
    }
    Ok(id)
}

/// The registered id of a synced table's foreign key, by its encoded
/// identity, or none when it was never registered.
pub fn foreign_key_id(
    sql: &StoreSql,
    call: &StoreCall<'_>,
    table: &str,
    identity: &[u8],
) -> Result<Option<i64>, DbError> {
    let key = (table.to_owned(), identity.to_vec());
    if let Some(id) = call.constants().foreign_keys.borrow().get(&key) {
        return Ok(Some(*id));
    }
    #[cfg(any(test, feature = "test-utils"))]
    call.record_work(|work| work.constant_reads += 1);
    let id: Option<i64> = sql.query_row(
        "SELECT (SELECT id FROM _coven_foreign_keys WHERE table_name=?1 AND identity=?2)",
        sqlive::rusqlite::params![table, identity],
        |r| r.get(0),
    )?;
    if let Some(id) = id.filter(|_| call.constants().active.get()) {
        call.constants().foreign_keys.borrow_mut().insert(key, id);
    }
    Ok(id)
}

/// The authored part of `write` in `audience`, as `_coven_authored_parts`
/// holds it.
pub fn authored_part(
    sql: &StoreSql,
    call: &StoreCall<'_>,
    write: &[u8],
    audience: &Audience,
) -> Result<Option<AuthoredPart>, DbError> {
    let key = (write.to_vec(), audience.clone());
    if let Some(part) = call.constants().parts.borrow().get(&key) {
        return Ok(part.clone());
    }
    let part = sql
        .query(
            "SELECT header FROM _coven_authored_parts WHERE write_id=?1 AND audience=?2",
            sqlive::rusqlite::params![write, audience],
            |r| r.get::<_, Vec<u8>>(0),
        )?
        .pop();
    if call.constants().active.get() {
        call.constants().parts.borrow_mut().insert(key, part.clone());
    }
    Ok(part)
}
