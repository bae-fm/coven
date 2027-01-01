//! This installation's completed replacement notice, the record that it
//! stopped because another installation uses its device id (§19.3), and the
//! record of a stop that the computer that keeps the store told it (§14.1).

use crate::live_reads::{unbound, CovenRead};
use crate::sqlite::StoreSql;
use crate::{DbError, ToldStop};
use coven_foundation::files::DeviceReset;
use coven_merge::Slot;

/// The device reset this store records, if any.
pub fn read(database: &StoreSql) -> Result<Option<DeviceReset>, DbError> {
    crate::live_reads::once(&reset_read(), database)
}

/// This installation's completed replacement notice, if any.
pub fn reset_read() -> CovenRead<DeviceReset, Option<DeviceReset>> {
    CovenRead::new(
        "SELECT old_device,new_device FROM _coven_device_reset WHERE singleton=1",
        unbound,
        |row| Ok(DeviceReset { old_device: row.get(0)?, new_device: row.get(1)? }),
    )
    .then(|resets| Ok(resets.into_iter().next()))
}

/// Record `reset` as this store's device reset.
pub fn record(database: &StoreSql, reset: &DeviceReset) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO _coven_device_reset(singleton,old_device,new_device) VALUES(1,?1,?2)
         ON CONFLICT(singleton) DO UPDATE SET old_device=excluded.old_device,
         new_device=excluded.new_device",
        (reset.old_device, reset.new_device),
    )?;
    Ok(())
}

/// Record the slot that showed another installation using this device's id.
/// The first record stays: a later pass finding the same evidence changes
/// nothing.
pub fn record_in_use(database: &StoreSql, slot: Slot) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO _coven_device_id_in_use(singleton,slot) VALUES(1,?1)
         ON CONFLICT(singleton) DO NOTHING",
        [slot.get().to_be_bytes().as_slice()],
    )?;
    Ok(())
}

/// The slot this installation recorded when it stopped on another
/// installation's use of its device id, if it did.
pub fn read_in_use(database: &StoreSql) -> Result<Option<Slot>, DbError> {
    let found = database.query(
        "SELECT slot FROM _coven_device_id_in_use WHERE singleton=1",
        [],
        |row| row.get::<_, Vec<u8>>(0),
    )?;
    found.into_iter().next().map(recorded_slot).transpose()
}

fn recorded_slot(bytes: Vec<u8>) -> Result<Slot, DbError> {
    let bytes: [u8; 8] =
        bytes.try_into().map_err(|_length| DbError::Invariant { what: "a slot is 8 bytes" })?;
    Slot::new(u64::from_be_bytes(bytes))
        .ok_or(DbError::Invariant { what: "a recorded slot is positive" })
}

/// Record the stop that the computer that keeps the store told this device.
/// The first record stays: a stop is for good.
pub fn record_told(database: &StoreSql, told: ToldStop) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO _coven_told_stop(singleton,stop,slot) VALUES(1,?1,?2)
         ON CONFLICT(singleton) DO NOTHING",
        (crate::operation_outcome::encode(&told.stop), told.slot.get().to_be_bytes().as_slice()),
    )?;
    Ok(())
}

/// The stop that the computer that keeps the store told this device, if it
/// told one.
pub fn read_told(database: &StoreSql) -> Result<Option<ToldStop>, DbError> {
    database
        .query("SELECT stop,slot FROM _coven_told_stop WHERE singleton=1", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .pop()
        .map(|(stop, slot)| Ok(ToldStop { stop, slot: recorded_slot(slot)? }))
        .transpose()
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_device_reset VALUES(1,zeroblob(8),counter(1));
         INSERT INTO _coven_device_id_in_use VALUES(1,x'0000000000000001');
         INSERT INTO _coven_told_stop VALUES(1,CAST(json_quote('Replaced') AS BLOB),x'0000000000000001');",
    )
    .unwrap();
}
