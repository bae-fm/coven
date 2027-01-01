//! Whether this computer keeps the store, so that each file is in the
//! store's own folder as an object or a description of the person's original
//! (§20.3).

use crate::sqlite::StoreSql;
use crate::DbError;

/// Whether this computer keeps the store.
pub fn keeping(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_keeping WHERE keeping=1)", [], |r| {
        r.get(0)
    })?)
}

/// This computer keeps the store from this transaction on.
pub fn begin(db: &StoreSql) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_keeping(keeping) VALUES(1) ON CONFLICT DO NOTHING", [])?;
    Ok(())
}

/// Refuse what would make or keep a second copy of `file`, which the
/// computer that keeps the store has already.
pub fn refuse(db: &StoreSql, file: coven_foundation::id_source::FileId) -> Result<(), DbError> {
    if keeping(db)? {
        return Err(DbError::StoredHere { file });
    }
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_keeping VALUES(1);").unwrap();
}
