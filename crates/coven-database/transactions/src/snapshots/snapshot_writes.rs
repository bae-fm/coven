//! Fold every retained slot needed by the selected audience prefixes.
use crate::slots::departed_parts::LoadLandings;
use crate::slots::download_stream::PreparedWrite;
use crate::{IncomingSlot, RoleChange, SlotContent};
use coven_database_base::snapshot_coverage::SnapshotCoverage;
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, LoadStep};
use coven_database_domains::sending::claim::{self, ClaimWork};
use coven_database_domains::sending::upload;
use coven_format::snapshot_rows::{AdminSlot, KeptSlot};
use coven_foundation::progress::ProgressReport;
/// Apply a snapshot reload's `slots`, each with the members' roles just before
/// it, which `roles` gives in slot order. The target's state is installed
/// already, and the last slot brings the roles to it. `landing` are this
/// device's queued writes that land in the reload.
pub fn apply<P: coven_database_base::PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    slots: &[IncomingSlot<PreparedWrite<'_>>],
    roles: &[RoleChange],
    coverage: &SnapshotCoverage,
    landing: &LoadLandings<'_>,
    progress: &mut ProgressReport<LoadStep>,
) -> Result<(), DbError> {
    let mut applied = coverage.first()?;
    coven_database_base::sequence::set_applied(db, applied)?;
    let mut roles = roles.iter().peekable();
    let mut roles_through = |slot: u64| -> Result<(), DbError> {
        while let Some(change) = roles.next_if(|change| change.slot.get() <= slot) {
            coven_database_domains::store::store_state_tables::set_role(
                db,
                change.member,
                change.role,
                change.removed,
            )?;
        }
        Ok(())
    };
    // A claim of writes that landed in a slot this load applies no part of:
    // what they changed in the circles the member has left merges from the
    // queued record (§15.8).
    if let Some((claim, slot)) = claim::landed_claim(db)? {
        if matches!(claim.work, ClaimWork::Writes(_)) && slot.get() <= applied {
            roles_through(slot.get() - 1)?;
            for write in upload::claimed(db, claim.device, claim.number)? {
                if let Some(departed) = landing.departed(write) {
                    crate::slots::download_stream::stage_departed(
                        db, call, schema, slot, &departed,
                    )?;
                }
            }
        }
    }
    roles_through(applied)?;
    if !slots.is_empty() {
        progress.begin(LoadStep::InstallingSlots, slots.len() as u64);
    }
    for incoming in slots {
        if applied.checked_add(1) != Some(incoming.slot.get())
            || incoming.slot.get() > coverage.target
            || incoming.header.after > applied
        {
            return Err(DbError::SequenceGap { applied, received: incoming.slot });
        }
        match &incoming.content {
            SlotContent::Writes { size, writes } => {
                crate::slots::sequence_apply::stage_writes::<P>(
                    db,
                    call,
                    schema,
                    incoming.slot,
                    &incoming.header,
                    *size,
                    writes,
                    crate::slots::sequence_apply::Staging::Reload { coverage, landing },
                )?
            }
            SlotContent::Admin { original, effect } => crate::slots::sequence_apply::retain(
                db,
                &KeptSlot::Admin(AdminSlot {
                    original: original.clone(),
                    applied: effect.is_some(),
                }),
            )?,
            SlotContent::KeyCopy(original) => {
                crate::slots::sequence_apply::retain(db, &KeptSlot::KeyCopy(original.clone()))?
            }
            SlotContent::Announcement { original, accepted: Some(announcement) } => {
                crate::slots::sequence_apply::retain(
                    db,
                    &KeptSlot::Announcement(original.clone()),
                )?;
                crate::slots::sequence_apply::snapshot_announced(db, announcement)?;
            }
            // No rule reads a refused announcement.
            SlotContent::Announcement { accepted: None, .. } | SlotContent::Covered => (),
        }
        coven_database_base::sequence::note_claim(
            db,
            &incoming.header,
            incoming.slot,
            incoming.digest,
        )?;
        applied = incoming.slot.get();
        coven_database_base::sequence::set_applied(db, applied)?;
        roles_through(applied)?;
        progress.advance();
    }
    if applied != coverage.target {
        return Err(invalid("reload lacks slots through its fixed target"));
    }
    Ok(())
}
