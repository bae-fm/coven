//! The main schema's tables as the connections of one database share them.

use crate::sqlite::StoreSql;
use crate::store_failure::StoreFailure;
use crate::DbError;
use coven_foundation::locks::lock_unpoisoned;
use sqlive::MainTables;
use std::sync::{Arc, Mutex};

/// The tables of one database's main schema, kept with the schema cookie they
/// were listed at, so the connections that open together, and the open that
/// prepares the schema, list them once between them.
///
/// A committed cookie names one schema for good. A cookie that a transaction
/// moved doesn't: as the transaction or its savepoint rolls back, SQLite puts
/// the cookie back, and a later change gives another schema the same number.
/// So ask only where the cookie is a committed one: outside a transaction, or
/// inside a `read_transaction`, which changes no schema.
pub struct SharedTables {
    listed: Mutex<Option<Arc<MainTables>>>,
}

impl SharedTables {
    /// A database's shared listing, with no table listed yet.
    pub fn new() -> Self {
        Self { listed: Mutex::new(None) }
    }

    /// Keep `listed`, made inside a transaction that has since committed, so
    /// its cookie is a committed one.
    pub fn keep(&self, listed: Arc<MainTables>) {
        *lock_unpoisoned(&self.listed) = Some(listed);
    }
}

/// The tables of `sql`'s main schema at the cookie `sql` reads, listed by the
/// first connection of `shared`'s database that asks at that cookie.
pub fn shared_main_tables(
    shared: &SharedTables,
    sql: &StoreSql,
) -> Result<Arc<MainTables>, sqlive::Error<StoreFailure, DbError>> {
    let cookie = sql.schema_cookie()?;
    let mut kept = lock_unpoisoned(&shared.listed);
    if let Some(listed) = kept.as_ref().filter(|listed| listed.cookie() == cookie) {
        return Ok(Arc::clone(listed));
    }
    let listed = Arc::new(sql.main_tables()?);
    *kept = Some(Arc::clone(&listed));
    Ok(listed)
}
