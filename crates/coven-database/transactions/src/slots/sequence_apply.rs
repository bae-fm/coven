//! Atomic application of the next shared slot and its provisional queue overlay.

use crate::slots::departed_parts::{Departed, LoadLandings};
use crate::slots::download_stream::PreparedWrite;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, StoreState};
use coven_format::{
    admin::StoreChange,
    floor::OriginalSlot,
    sequence::SlotHeader,
    snapshot_rows::{AdminSlot, KeptSlot},
};
use coven_foundation::id_source::MemberId;
use coven_merge::Slot;
use std::collections::BTreeSet;

/// An authenticated slot whose floor check completed before installation.
pub struct IncomingSlot<R> {
    /// Its exact sequence identity.
    pub slot: Slot,
    /// The authenticated device, claim, author and preceding prefix.
    pub header: SlotHeader,
    /// SHA-256 of every complete sealed slot byte, including its signature.
    pub digest: [u8; 32],
    /// Opened content and the policy decisions made against the preceding prefix.
    pub content: SlotContent<R>,
}

/// One slot kind; readable write parts are applied together.
pub enum SlotContent<R> {
    /// Original writes in increasing author write-number order.
    Writes {
        /// The complete sealed slot's length, signature included.
        size: u64,
        /// The slot's inner writes.
        writes: Vec<R>,
    },
    /// An original admin object and its checked effect, absent for a refusal.
    Admin {
        /// Exact signed evidence retained by store snapshots.
        original: OriginalSlot,
        /// The effect authorized by the preceding prefix.
        effect: Option<AdminEffect>,
    },
    /// An authenticated key-copy object, including refused copies.
    KeyCopy(OriginalSlot),
    /// An authenticated snapshot announcement. Its original is kept only when
    /// it is accepted: no rule reads a refused one (§16.1).
    Announcement {
        /// Exact signed evidence retained by store snapshots.
        original: OriginalSlot,
        /// The announcement as this device accepted it against the preceding
        /// prefix; absent for a refused one.
        accepted: Option<coven_format::sequence::SnapshotAnnouncement>,
    },
    /// An admin, key-copy or announcement slot that a reload reads at or below
    /// its store snapshot's coverage. The snapshot, or this device when it loads
    /// none, has the slot's signed bytes and answer where a rule still reads them.
    Covered,
}

/// Membership and required reload work installed with an authorized admin slot.
pub struct AdminEffect {
    /// The checked original change.
    pub change: StoreChange,
    /// Membership, keys and audience state after the change, as this device
    /// installs it: history's, except that a device of the member a store's
    /// removal removes keeps every circle as it was (§14.1).
    pub state: StoreState,
    /// The activated snapshot for a raise or reset.
    pub boundary: Option<coven_database_base::Boundary>,
    /// The audience requiring replacement data: one change makes at most one.
    /// `apply_slot` records its wait without consuming the slot, or, for a
    /// circle below the device's breaking version, applies the slot and gates
    /// the circle for its rebuild; `load_snapshots` installs the data.
    pub reload: Option<coven_merge::Audience>,
    /// Provider work recorded atomically with this state.
    pub provider_access: Vec<coven_database_domains::ProviderAccessChange>,
}

/// Keep `slot`, whose signed bytes this device may need again. One kept
/// already stays as it is, with the answer that its entry got.
pub fn retain(db: &StoreSql, slot: &KeptSlot) -> Result<(), DbError> {
    let (kind, applied) = match slot {
        KeptSlot::Admin(admin) => ("admin", Some(admin.applied)),
        KeptSlot::KeyCopy(_) => ("key", None),
        KeptSlot::Announcement(_) => ("announcement", None),
    };
    let original = slot.original();
    db.execute("INSERT INTO _coven_slot_records(slot,kind,record,applied) VALUES(?1,?2,?3,?4) ON CONFLICT(slot) DO NOTHING",
        sqlive::rusqlite::params![original.slot.get().to_be_bytes().as_slice(),kind,original.object,applied])?;
    Ok(())
}

/// Forget the original slots of announcements no rule reads any more
/// (§16.8). Each is a kept announcement's: one missing means the history the
/// caller holds and these records disagree.
pub fn forget_announcements(db: &StoreSql, slots: &BTreeSet<Slot>) -> Result<(), DbError> {
    for slot in slots {
        let deleted = db.execute(
            "DELETE FROM _coven_slot_records WHERE slot=?1 AND kind='announcement'",
            [slot.get().to_be_bytes()],
        )?;
        if deleted != 1 {
            return Err(DbError::DamagedDatabase);
        }
    }
    Ok(())
}

/// Apply `slots` in order, each with its effects, on an installation of
/// `member`.
pub fn apply<P: coven_database_base::PendingValue>(
    db: &mut StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    incoming: IncomingSlot<PreparedWrite<'_>>,
    member: MemberId,
    writers: &coven_database_domains::Writers,
    files: &crate::local::file_write::WriteFiles<'_>,
    raises: Option<&crate::migrations::migration::MigrationOperation>,
    joining: Option<&crate::local::joining_write::JoiningHook>,
    now: std::time::SystemTime,
    authenticate: impl Fn() -> Result<(), DbError>,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    coven_database_base::download::source_wait(crate::migrations::rebuild_wait::until_settled(
        |turned| {
            // A slot's transaction may register this device or end the last wait,
            // and the app's joining write runs in it when it is due (§13.2).
            let registering = match &incoming.content {
                SlotContent::Admin { effect: Some(effect), .. } => {
                    crate::local::joining_write::owed(
                        db,
                        call,
                        joining,
                        &effect.state,
                        schema,
                        now,
                        files,
                    )?
                }
                _ => None,
            };
            crate::local::local_write::stream_registering(db, call, files, registering, |db| {
                let outcome = apply_in::<P>(
                    db,
                    call,
                    before,
                    before_call,
                    schema,
                    &incoming,
                    member,
                    writers,
                    files,
                    raises,
                    now,
                    turned,
                    &authenticate,
                )?;
                let applied = matches!(outcome, coven_database_base::ApplyOutcome::Applied);
                Ok((outcome, applied))
            })
        },
    ))
}

/// Apply one slot inside the transaction under way.
pub fn apply_in<P: coven_database_base::PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    incoming: &IncomingSlot<PreparedWrite<'_>>,
    member: MemberId,
    writers: &coven_database_domains::Writers,
    files: &crate::local::file_write::WriteFiles<'_>,
    raises: Option<&crate::migrations::migration::MigrationOperation>,
    now: std::time::SystemTime,
    turned: &crate::migrations::rebuild_wait::Turned,
    authenticate: impl Fn() -> Result<(), DbError>,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    {
        let files = &crate::local::file_write::FileWrite::new(db, call, files);
        // Applying a slot runs no migration and no DDL.
        let _constants = coven_database_base::transaction_constants::keep_constants(db, call);
        let applied = coven_database_base::sequence::applied(db)?;
        if incoming.slot.get() <= applied {
            return Ok(coven_database_base::ApplyOutcome::AlreadyApplied);
        }
        if applied.checked_add(1) != Some(incoming.slot.get()) || incoming.header.after > applied {
            return Err(DbError::SequenceGap { applied, received: incoming.slot });
        }
        call.set_reset_change(Some(coven_database_base::store_call::ResetChange::Slot(
            incoming.slot.get(),
        )));
        // Circles that became readable below this device's breaking version
        // don't reload: the slot applies, and each waits for its rebuild.
        let mut rebuilding = Vec::new();
        if let SlotContent::Admin { effect: Some(effect), .. } = &incoming.content {
            if let Some(audience) = &effect.reload {
                if effect
                    .state
                    .rebuilt_by(audience, coven_database_base::write_schema::breaking_version(db)?)
                {
                    // The circle doesn't hold the slot back: it applies with
                    // the circle gated (§18.3).
                    rebuilding.push(crate::migrations::rebuild_wait::Below {
                        audience: audience.clone(),
                        newly_readable: effect.boundary.is_none(),
                    });
                } else {
                    authenticate()?;
                    coven_database_base::reload_gate::require_reload::<P>(db, call, audience)?;
                    return Ok(coven_database_base::ApplyOutcome::Waiting(
                        coven_database_base::WriteWait::Reload(audience.clone()),
                    ));
                }
            }
        }
        // A circle that this slot deletes, or takes from this device, waits no
        // more: its kept rows are put back with the others.
        if let SlotContent::Admin { effect: Some(effect), .. } = &incoming.content {
            let rebuilding =
                coven_database_base::reload_gate::rebuilding(db)?.into_keys().collect();
            crate::migrations::rebuild_wait::release(db, call, &effect.state, rebuilding)?;
        }
        crate::migrations::rebuild_wait::begin_waits::<P>(db, call, turned)?;
        // The rows of an audience that waits stay as the app reads them.
        let mut waiting = coven_database_base::reload_gate::reloading_audiences(db)?;
        waiting.extend(rebuilding.iter().map(|below| below.audience.clone()));
        coven_database_domains::staging::staged_rows::begin(db)?;
        // An admin slot with an effect changes membership, cut-offs or
        // boundaries, and with them how every queued write applies: every
        // kept row is put back and the whole queue folds again. Any other
        // slot puts back only the kept rows its writes reach (§6.2).
        let whole = matches!(&incoming.content, SlotContent::Admin { effect: Some(_), .. });
        let mut touched = if whole {
            coven_database_domains::history::published::restore(db, call, schema, &waiting)?
        } else {
            BTreeSet::new()
        };
        let mut reach = crate::slots::queued_writes::Reach::new(waiting);
        coven_database_base::pending::clear_slot(db, incoming.slot)?;
        match &incoming.content {
            SlotContent::Writes { size, writes } => stage_writes::<P>(
                db,
                call,
                schema,
                incoming.slot,
                &incoming.header,
                *size,
                writes,
                Staging::Next(&mut reach),
            )?,
            SlotContent::Admin { original, effect } => {
                retain(
                    db,
                    &KeptSlot::Admin(AdminSlot {
                        original: original.clone(),
                        applied: effect.is_some(),
                    }),
                )?;
                if let Some(effect) = effect {
                    let old =
                        coven_database_domains::store::store_state_tables::deleted_circles(db)?;
                    let created = !coven_database_domains::store::store_state_tables::created(db)?
                        && effect.state.store.is_some();
                    coven_database_base::sequence::cutoff(db, incoming.slot, &effect.change)?;
                    coven_database_domains::store::store_state_tables::replace(db, &effect.state)?;
                    coven_database_domains::store::store_state_tables::record_installation(
                        db,
                        call.local_device().ok_or(DbError::Invariant {
                            what: "a writer connection observes this device",
                        })?,
                        member,
                    )?;
                    if created {
                        crate::migrations::raise_capture::capture_created(db, call, schema)?;
                    }
                    if let Some(circle) = effect.change.made_circle() {
                        crate::migrations::raise_capture::capture_made(
                            db,
                            call,
                            *circle,
                            &effect.state,
                            raises,
                        )?;
                    }
                    coven_database_domains::sending::provider_access::adopt::<P>(
                        db,
                        call,
                        &effect.provider_access,
                    )?;
                    touched.extend(newly_deleted_rows(db, &old, &effect.state)?);
                    if let Some(boundary) = &effect.boundary {
                        crate::slots::write_boundary::record(db, boundary)?;
                    }
                }
            }
            SlotContent::KeyCopy(original) => retain(db, &KeptSlot::KeyCopy(original.clone()))?,
            SlotContent::Announcement { original, accepted } => {
                if let Some(announcement) = accepted {
                    retain(db, &KeptSlot::Announcement(original.clone()))?;
                    snapshot_announced(db, announcement)?;
                }
            }
            SlotContent::Covered => {
                return Err(DbError::Invariant { what: "the next slot to apply has its content" })
            }
        }
        authenticate()?;
        coven_database_base::sequence::note_claim(
            db,
            &incoming.header,
            incoming.slot,
            incoming.digest,
        )?;
        coven_database_base::sequence::set_applied(db, incoming.slot.get())?;
        if whole {
            crate::migrations::rebuild_wait::begin::<P>(db, call, schema, now, &rebuilding)?;
        }
        coven_database_domains::history::own_states::forget_captured(db)?;
        coven_database_domains::history::forget_records::forget(db, call, writers)?;
        let refold = if whole {
            crate::slots::queued_writes::Refold::Whole
        } else {
            touched.extend(reach.restored().iter().cloned());
            crate::slots::queued_writes::Refold::Reached(&reach)
        };
        crate::slots::queued_writes::overlay(
            db,
            call,
            before,
            before_call,
            schema,
            &mut touched,
            refold,
            crate::slots::download_stage::Judging::Changed,
        )?;
        crate::migrations::rebuild_wait::check_verdicts(db, call)?;
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(db)?;
        crate::slots::download_stage::materialize(
            db,
            call,
            before,
            before_call,
            schema,
            &deleted,
            touched,
            files,
        )?;
        files.before_commit()?;
        coven_database_domains::sending::operation::end_on_stop(db)?;
        Ok(coven_database_base::ApplyOutcome::Applied)
    }
}

/// The rows of each circle `state` deletes that the deletions before it,
/// `old`, don't: the removal rules take them out (§15.9).
pub fn newly_deleted_rows(
    db: &StoreSql,
    old: &std::collections::BTreeMap<coven_foundation::id_source::CircleId, Slot>,
    state: &StoreState,
) -> Result<Vec<coven_merge::RowId>, DbError> {
    let mut rows = Vec::new();
    for circle in state.circle_deletions.keys().filter(|circle| !old.contains_key(circle)) {
        rows.extend(db.query(
            "SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE audience=?1",
            [coven_merge::Audience::Circle(*circle)],
            coven_database_base::row_queries::read_identity,
        )?);
    }
    Ok(rows)
}

/// `announcement` was accepted, so no later reset of its audience names
/// less coverage (§16.3). An ordinary snapshot's coverage only moves
/// forward and is always usable, so a new device replays for its audience
/// only the slots after it, and those at or below it never count toward that
/// audience's next snapshot again (§16.2): their records of the audience's
/// parts go, and each slot's size once no audience's part records it. No later
/// file but a whole one starts before the end of the snapshot's whole file, so
/// the marks of the slots through there go (§16.1).
pub fn snapshot_announced(
    db: &StoreSql,
    announcement: &coven_format::sequence::SnapshotAnnouncement,
) -> Result<(), DbError> {
    // No later reset of the audience names less coverage (§16.3).
    coven_database_domains::merge::reset_bytes::bound(
        db,
        &announcement.audience,
        announcement.covers,
    )?;
    if announcement.purpose() != coven_format::sequence::Purpose::Ordinary {
        return Ok(());
    }
    if let Some(through) = announcement.whole_through() {
        coven_database_domains::history::changed_rows::forget_through(
            db,
            &announcement.audience,
            through,
        )?;
    }
    let covers = announcement.covers.to_be_bytes();
    db.execute(
        "DELETE FROM _coven_write_slot_audiences WHERE audience=?1 AND slot<=?2",
        sqlive::rusqlite::params![announcement.audience, covers],
    )?;
    db.execute(
        "DELETE FROM _coven_write_slots WHERE slot<=?1
         AND NOT EXISTS(SELECT 1 FROM _coven_write_slot_audiences a WHERE a.slot=_coven_write_slots.slot)",
        [covers],
    )?;
    Ok(())
}

/// How a slot's writes are staged: as the next slot, or replayed by a reload.
pub enum Staging<'a> {
    /// The next slot, beside the queue: each write puts back the kept rows
    /// it reaches before it merges (§6.2).
    Next(&'a mut crate::slots::queued_writes::Reach),
    /// A reload's, into only the parts newer than their snapshots. The
    /// reload put back every kept row first.
    Reload {
        /// Which slot each loaded audience's snapshot covers.
        coverage: &'a coven_database_base::snapshot_coverage::SnapshotCoverage,
        /// This device's queued writes that land in the reload.
        landing: &'a LoadLandings<'a>,
    },
}

/// Ordinary application and reloads use the same ordering, cut-off and original
/// validation.
pub fn stage_writes<P: coven_database_base::PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    slot: Slot,
    header: &SlotHeader,
    size: u64,
    writes: &[PreparedWrite<'_>],
    mut staging: Staging<'_>,
) -> Result<(), DbError> {
    // A slot's object never changes, so a reload that stages it again
    // finds the same size.
    let stored = coven_database_base::sqlite::integer("writes slot size", size)?;
    db.execute(
        "INSERT INTO _coven_write_slots(slot,size) VALUES(?1,?2) ON CONFLICT(slot) DO NOTHING",
        sqlive::rusqlite::params![slot.get().to_be_bytes(), stored],
    )?;
    // The parts of a circle awaiting its rebuild pass unread.
    let gated: BTreeSet<_> = match &staging {
        Staging::Next(_) => coven_database_base::reload_gate::rebuilding(db)?.into_keys().collect(),
        Staging::Reload { .. } => BTreeSet::new(),
    };
    let mut previous = None;
    for write in writes {
        header.check_write(&write.header().header)?;
        if previous.is_some_and(|number| number >= write.header().header.position.number) {
            return Err(coven_database_base::snapshot_error::invalid(
                "slot writes are not in original number order",
            ));
        }
        previous = Some(write.header().header.position.number);
        for part in &write.header().parts {
            db.execute(
                "INSERT INTO _coven_write_slot_audiences(audience,slot) VALUES(?1,?2) ON CONFLICT DO NOTHING",
                sqlive::rusqlite::params![part.audience, slot.get().to_be_bytes()],
            )?;
        }
        let cutoff = coven_database_base::sequence::refusal(
            db,
            slot,
            header.device,
            header.author,
            write.signer(),
        )?;
        // A write above the rebuild's version is ahead of every audience the
        // rebuild holds. The rebuild can't hold its changes at its version, so
        // it keeps them as frozen lost values naming the breaking version the
        // write needs (§18.3).
        let schema_version = write.header().header.schema_version;
        let mut replayed = crate::slots::interpretation::Replayed::default();
        if let Staging::Reload { coverage, .. } = &staging {
            let header = &write.header().header;
            replayed.left_out = coverage.left_out(header.position);
            if coverage.is_rebuild()
                && call.local_device() == Some(header.position.device)
                && header.disposition == coven_format::write::WriteDisposition::Migration
            {
                replayed.place =
                    Some(coven_database_domains::merge::merge_store::Place::after_each_write(
                        db,
                        header,
                        slot.get(),
                    )?);
            }
            if coverage.is_rebuild()
                && schema_version
                    > coven_database_base::transaction_constants::schema_version(db, call)?
            {
                replayed.ahead =
                    Some(coverage.needed(schema_version).ok_or(DbError::Invariant {
                        what: "a rebuild knows the breaking migration a write above it needs",
                    })?);
            }
        }
        if let Some((cutoff, cause)) = cutoff {
            db.execute("INSERT INTO _coven_write_refusals(slot,cutoff) VALUES(?1,?2) ON CONFLICT(slot) DO NOTHING",
                sqlive::rusqlite::params![slot.get().to_be_bytes(), cutoff.get().to_be_bytes()])?;
            coven_database_base::pending::save(db, call, &P::writes_refused(slot, cutoff, cause))?;
        }
        if let Staging::Reload { coverage, .. } = &staging {
            for audience in write.unopened_audiences() {
                if coverage.needs(audience, slot) {
                    return Err(coven_database_base::snapshot_error::invalid(
                        "reload lacks a readable audience part",
                    ));
                }
            }
        }
        let position = write.header().header.position;
        match &mut staging {
            Staging::Next(reach) => {
                let departed = match coven_database_base::write_metadata::landed(db, position)? {
                    true => None,
                    false => Departed::in_the_next_slot(db, call, position, header.author)?,
                };
                crate::slots::download_stream::stage_selected(
                    db,
                    call,
                    schema,
                    write,
                    slot,
                    cutoff.is_some(),
                    &replayed,
                    |audience| !gated.contains(audience),
                    departed.as_ref(),
                    |_| true,
                    Some(reach),
                )?
            }
            Staging::Reload { coverage, landing } => {
                let departed = landing.departed(position);
                let merged = |audience: &coven_merge::Audience| coverage.needs(audience, slot);
                crate::slots::download_stream::stage_selected(
                    db,
                    call,
                    schema,
                    write,
                    slot,
                    cutoff.is_some(),
                    &replayed,
                    merged,
                    departed.as_ref(),
                    // A write that merged before the reload left its lost
                    // values in the audiences that this slot merges nothing in.
                    |audience| {
                        merged(audience) || departed.as_ref().is_some_and(|own| own.from(audience))
                    },
                    None,
                )?
            }
        }
    }
    Ok(())
}

impl<R: std::io::Read> IncomingSlot<crate::DownloadedWriteStream<R>> {
    /// This slot with its write's records from `inputs`.
    pub fn prepare<'a>(
        self,
        inputs: &coven_database_domains::staging::input_preparation::PreparedInputs<'a>,
    ) -> Result<IncomingSlot<PreparedWrite<'a>>, DbError> {
        let content = match self.content {
            SlotContent::Writes { size, writes } => SlotContent::Writes {
                size,
                writes: writes
                    .into_iter()
                    .map(|write| write.prepare(inputs))
                    .collect::<Result<_, _>>()?,
            },
            SlotContent::Admin { original, effect } => SlotContent::Admin { original, effect },
            SlotContent::KeyCopy(original) => SlotContent::KeyCopy(original),
            SlotContent::Announcement { original, accepted } => {
                SlotContent::Announcement { original, accepted }
            }
            SlotContent::Covered => SlotContent::Covered,
        };
        Ok(IncomingSlot { slot: self.slot, header: self.header, digest: self.digest, content })
    }
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_slot_records SELECT n,CASE i%3 WHEN 0 THEN 'admin' WHEN 1 THEN 'key' ELSE 'announcement' END,key,CASE i%3 WHEN 0 THEN 1 END FROM fixture;
         INSERT INTO _coven_write_slots SELECT n,i+1 FROM fixture;
         INSERT INTO _coven_write_refusals SELECT n,n FROM fixture;
         INSERT INTO _coven_write_slot_audiences SELECT audience,n FROM fixture;",
    )
    .unwrap();
}
