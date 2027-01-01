//! What this device keeps of its vouch at a relay for the computer that keeps the
//! store, over restarts (§20.2).

use crate::sqlite::StoreSql;
use crate::DbError;

/// The row of `_coven_relay_vouch`, with each time in milliseconds since the Unix
/// epoch and the limit by its name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoredVouch {
    /// The id of this device's key at the relay.
    pub phone: Option<[u8; 32]>,
    /// When the vouch ends.
    pub ends: Option<i64>,
    /// The limit for which the relay refuses this device, and until when.
    pub held: Option<(String, i64)>,
}

/// What the row says, or nothing where there is none yet.
pub fn read(db: &StoreSql) -> Result<StoredVouch, DbError> {
    let sql = "SELECT phone,ends,held,held_until FROM _coven_relay_vouch WHERE singleton=1";
    let rows = db.query(sql, [], |row| {
        let held = row.get::<_, Option<String>>(2)?.zip(row.get(3)?);
        Ok(StoredVouch { phone: row.get(0)?, ends: row.get(1)?, held })
    })?;
    Ok(rows.into_iter().next().unwrap_or_default())
}

/// Keep `vouch` in the place of what was there.
pub fn save(db: &StoreSql, vouch: &StoredVouch) -> Result<(), DbError> {
    let (held, until) = vouch.held.as_ref().map(|(limit, until)| (limit, until)).unzip();
    db.execute(
        "INSERT INTO _coven_relay_vouch(singleton,phone,ends,held,held_until)
            VALUES(1,?1,?2,?3,?4)
            ON CONFLICT(singleton) DO UPDATE SET phone=excluded.phone,ends=excluded.ends,
                held=excluded.held,held_until=excluded.held_until",
        (vouch.phone, vouch.ends, held, until),
    )?;
    Ok(())
}

/// Fill this domain's table from the rows of the plan audit's `fixture` table,
/// inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_relay_vouch(singleton) VALUES(1);").unwrap();
}
