//! One committed store prefix, including claims whose contents were refused.

use crate::internal_schema::WRITE_DEVICE_SQL;
use crate::sqlite::StoreSql;
use crate::{
    write_encoding::{counter, slot_counter},
    DbError,
};
use coven_crypto::SigningKey;
use coven_format::{admin::StoreChange, sequence::SlotHeader, snapshot::LastClaim};
use coven_foundation::id_source::{DeviceId, MemberId};
use coven_merge::{ClaimOrder, Slot, WriteId};
use sqlive::rusqlite::params;

/// The newest slot this device applied.
pub fn applied(db: &StoreSql) -> Result<u64, DbError> {
    Ok(db.query_row("SELECT applied FROM _coven_sequence WHERE singleton=1", [], |r| {
        counter(r.get(0)?)
    })?)
}

/// Record `slot` as the newest applied.
pub fn set_applied(db: &StoreSql, slot: u64) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_sequence SET applied=?1 WHERE singleton=1",
        [slot.to_be_bytes().as_slice()],
    )?;
    Ok(())
}

/// Replace the newest applied slot with a value that no longer decodes, which
/// the table's check refuses.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_applied(db: &StoreSql) {
    db.batch(
        "PRAGMA ignore_check_constraints=ON; UPDATE _coven_sequence SET applied=x'00' WHERE singleton=1;
         PRAGMA ignore_check_constraints=OFF;",
    )
    .unwrap()
}

/// Each device's last claim, as this device recorded it.
pub fn claims(db: &StoreSql) -> Result<Vec<LastClaim>, DbError> {
    Ok(db.query(
        "SELECT device,number,digest FROM _coven_last_claims ORDER BY device",
        [],
        |r| {
            Ok(LastClaim {
                device: r.get::<_, DeviceId>(0)?,
                number: counter(r.get(1)?)?,
                digest: r.get(2)?,
            })
        },
    )?)
}

/// Coverage orders observations from different audience snapshots and their suffixes.
pub fn note_record(db: &StoreSql, claim: &LastClaim, through: u64) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_last_claims(device,number,digest,through) VALUES(?1,?2,?3,?4) ON CONFLICT(device) DO UPDATE SET number=excluded.number,digest=excluded.digest,through=excluded.through WHERE excluded.through>=through AND excluded.number>=number",
        params![claim.device,claim.number.to_be_bytes(),claim.digest,through.to_be_bytes()])?;
    Ok(())
}

/// A device the store's state names starts with no claim: number zero,
/// through slot zero. A device with a claim keeps it.
pub fn note_device(db: &StoreSql, device: DeviceId) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_last_claims(device,number,digest,through) VALUES(?1,zeroblob(8),NULL,zeroblob(8)) ON CONFLICT(device) DO NOTHING",[device])?;
    Ok(())
}

/// Record the claim that `header` and `digest` show in `slot`.
pub fn note_claim(
    db: &StoreSql,
    header: &SlotHeader,
    slot: Slot,
    digest: [u8; 32],
) -> Result<(), DbError> {
    note_record(
        db,
        &LastClaim { device: header.device, number: header.claim, digest: Some(digest) },
        slot.get(),
    )
}

/// The slot the write `write` landed in, if it has.
pub fn write_slot(db: &StoreSql, write: WriteId) -> Result<Option<Slot>, DbError> {
    Ok(db.query_row(
        &format!(
            "SELECT (SELECT slot FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number=?2)"
        ),
        params![write.device, write.number.to_be_bytes().as_slice()],
        |r| r.get::<_, Option<Vec<u8>>>(0)?.map(slot_counter).transpose(),
    )?)
}

/// Local originals have no containing slot until their batch is applied.
pub fn write_order(db: &StoreSql, write: WriteId) -> Result<ClaimOrder, DbError> {
    Ok(match write_slot(db, write)? {
        Some(slot) => ClaimOrder::Published { slot, number: write.number },
        None => ClaimOrder::Local { number: write.number },
    })
}

/// Record the irrevocable cut-off introduced by an applied admin slot.
pub fn cutoff(db: &StoreSql, slot: Slot, change: &StoreChange) -> Result<(), DbError> {
    let (device, member, signing) = match change {
        StoreChange::RemoveDevice { device }
        | StoreChange::AddDevice { replaces: Some(device), .. } => (Some(*device), None, None),
        StoreChange::RemoveMember { member } => (None, Some(*member), None),
        StoreChange::ReplaceMemberKeys { member, expected, .. }
        | StoreChange::RecoverMember { member, expected, .. } => {
            (None, Some(*member), Some(expected.signing.as_bytes().to_vec()))
        }
        _ => return Ok(()),
    };
    db.execute(
        "INSERT INTO _coven_cutoffs(slot,device,member,signing) VALUES(?1,?2,?3,?4)",
        params![slot.get().to_be_bytes().as_slice(), device, member, signing],
    )?;
    Ok(())
}

/// Replace every recorded cut-off with `cutoffs`, as a reload's state
/// settles them.
pub fn replace_cutoffs(db: &StoreSql, cutoffs: Vec<(Slot, StoreChange)>) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_cutoffs", [])?;
    for (slot, change) in cutoffs {
        cutoff(db, slot, &change)?;
    }
    Ok(())
}

/// Why a lower slot permanently excludes an original write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WriteCutoff {
    /// The device was removed or replaced.
    DeviceRemoved,
    /// The member was removed.
    MemberRemoved,
    /// The member's signing and sealing keys were replaced.
    MemberKeysReplaced,
}

/// The earliest prior removal or replacement that refuses this original.
pub fn refusal(
    db: &StoreSql,
    slot: Slot,
    device: DeviceId,
    member: MemberId,
    signer: &SigningKey,
) -> Result<Option<(Slot, WriteCutoff)>, DbError> {
    Ok(db.query("SELECT slot,device,signing FROM _coven_cutoffs WHERE slot<?1 AND (device=?2 OR (member=?3 AND (signing IS NULL OR signing=?4))) ORDER BY slot LIMIT 1",
        params![slot.get().to_be_bytes().as_slice(),device,member,signer.as_bytes().as_slice()],
        |r| {
            let cause = if r.get::<_,Option<Vec<u8>>>(1)?.is_some() { WriteCutoff::DeviceRemoved }
                else if r.get::<_,Option<Vec<u8>>>(2)?.is_some() { WriteCutoff::MemberKeysReplaced }
                else { WriteCutoff::MemberRemoved };
            Ok((slot_counter(r.get(0)?)?, cause))
        })?.pop())
}

/// Whether the write `write` was refused.
pub fn refused(db: &StoreSql, write: WriteId) -> Result<bool, DbError> {
    Ok(db.query_row(&format!("SELECT EXISTS(SELECT 1 FROM _coven_writes w JOIN _coven_write_refusals r ON r.slot=w.slot WHERE {WRITE_DEVICE_SQL}=?1 AND w.number=?2)"),
        params![write.device,write.number.to_be_bytes().as_slice()],|r|r.get(0))?)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_last_claims SELECT n,n,key,n FROM fixture;
         INSERT INTO _coven_cutoffs SELECT n,CASE WHEN i%3=0 THEN device END,CASE WHEN i%3<>0 THEN member END,CASE WHEN i%3=2 THEN key END FROM fixture;",
    )
    .unwrap();
}

/// The kept slot that `row` has: its slot, kind, record and answer.
pub fn kept_slot(
    row: &sqlive::rusqlite::Row<'_>,
) -> sqlive::rusqlite::Result<coven_format::snapshot_rows::KeptSlot> {
    use coven_format::snapshot_rows::{AdminSlot, KeptSlot};
    let original = coven_format::floor::OriginalSlot {
        slot: crate::write_encoding::slot_counter(row.get(0)?)?,
        object: row.get(2)?,
    };
    Ok(match row.get_ref(1)?.as_str()? {
        "admin" => KeptSlot::Admin(AdminSlot { original, applied: row.get(3)? }),
        "key" => KeptSlot::KeyCopy(original),
        _ => KeptSlot::Announcement(original),
    })
}
