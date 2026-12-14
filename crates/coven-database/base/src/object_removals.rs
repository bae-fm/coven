//! Objects this device put in storage for a while, then deletes: an ended
//! invite's marker, which turns away a request sent after the invite ended
//! (§13.2). Nothing references such an object; its row is only the deletion
//! still owed.

use crate::sqlite::StoreSql;
use crate::DbError;

/// An object to delete from storage once `after` has passed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRemoval {
    /// The object's path in storage.
    pub path: String,
    /// Seconds since the Unix epoch after which it goes.
    pub after: u64,
}

/// Record `removal`, which storage has yet to make.
pub fn record(db: &StoreSql, removal: &ObjectRemoval) -> Result<(), DbError> {
    let after = i64::try_from(removal.after)
        .map_err(|_overflow| DbError::Invariant { what: "an object's removal time fits i64" })?;
    db.execute(
        "INSERT INTO _coven_object_removals(path,after) VALUES(?1,?2)
         ON CONFLICT(path) DO UPDATE SET after=max(after,excluded.after)",
        (&removal.path, after),
    )?;
    Ok(())
}

/// The object at `path` is gone from storage: no deletion is owed.
pub fn removed(db: &StoreSql, path: &str) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_object_removals WHERE path=?1", [path])?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_object_removals SELECT 'path_' || i,i FROM fixture;")
        .unwrap();
}
