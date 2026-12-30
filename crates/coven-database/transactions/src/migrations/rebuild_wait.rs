//! An audience awaiting its rebuild (§18.3): one that became readable, or was
//! raised or reset, below this device's breaking version, or whose own state
//! read a change that now counts otherwise (§18.5). Its parts pass unread and
//! writes into it are refused until the rebuild commits. The wait runs under this
//! device's migration writes, the markers, once the device is registered.
use coven_database_base::reload_gate::RebuildWait;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, PendingValue, StoreState};
use coven_database_domains::history::own_states;
use coven_format::write::WriteHeader;
use coven_format::write_sources::ChangeId;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, Slot, WriteId};
use std::collections::BTreeSet;
use std::time::SystemTime;

/// An audience whose shared state is below this device's breaking version.
pub struct Below {
    /// The audience.
    pub audience: Audience,
    /// Whether this device starts to read it, so that no own state it may have
    /// is of the rows it reads now.
    pub newly_readable: bool,
}

/// End the wait of each circle in `waiting` that `state` no longer lets this device
/// read, or deleted: there is nothing to rebuild or load.
pub fn release(
    db: &StoreSql,
    call: &StoreCall<'_>,
    state: &StoreState,
    waiting: BTreeSet<Audience>,
) -> Result<(), DbError> {
    let circles: BTreeSet<_> = waiting
        .into_iter()
        .filter_map(|audience| match audience {
            Audience::Circle(circle) => Some(circle),
            Audience::Store => None,
        })
        .collect();
    if circles.is_empty() {
        return Ok(());
    }
    let member = member(db, this_device(call)?)?;
    for circle in circles {
        let audience = Audience::Circle(circle);
        if !state.reads_circle(circle, &member) || state.deleted(&audience) {
            coven_database_base::reload_gate::clear_reload(db, &audience)?;
        }
    }
    Ok(())
}

/// Start the waits that a commit leaves, once its state is applied (§18.3), and
/// gate each audience with a record naming it.
///
/// A registered device waits for `audiences`, which the slot or the load put below
/// its version. One in this device's own state is rebuilt under the markers the
/// device has: its own state and its capture stay. For one that the device
/// starts to read, or that a reset replaced, no marker of the device migrated
/// the rows it reads now, so this queues one: an empty migration write read
/// through the slot just applied. The audiences that waited for the registration,
/// which the commit applied, run under the same one. Queuing it moves every
/// waiting raise capture's prefix to it (§18.4).
///
/// A device that isn't registered queues none: each audience its member reads
/// below its breaking version waits with no marker.
pub fn begin<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
    audiences: &[Below],
) -> Result<(), DbError> {
    let device = this_device(call)?;
    if coven_database_domains::store::store_state_tables::device_member(db, device)?.is_none() {
        return unregistered::<P>(db, call, device);
    }
    let waiting = coven_database_base::reload_gate::rebuilding(db)?;
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    let mut new: BTreeSet<&Audience> = waiting
        .iter()
        .filter(|(_, wait)| wait.marker.is_none())
        .map(|(audience, _)| audience)
        .collect();
    for Below { audience, newly_readable } in audiences {
        let held = if *newly_readable {
            None
        } else {
            first_marker(db, device, audience, waiting.get(audience), &state)?
        };
        match held {
            Some(marker) => coven_database_base::reload_gate::require_rebuild::<P>(
                db,
                call,
                audience,
                Some(marker),
            )?,
            None => {
                new.insert(audience);
            }
        }
    }
    if new.is_empty() {
        return Ok(());
    }
    let marker = queue_marker(db, call, schema, now)?.header.position;
    for audience in new {
        own_states::end(db, audience)?;
        // The rebuild's install makes the audience's capture.
        crate::migrations::raise_capture::supersede(db, audience)?;
        coven_database_base::reload_gate::require_rebuild::<P>(db, call, audience, Some(marker))?;
    }
    Ok(())
}

/// Let each audience that the member of this installation, whose device
/// `device` isn't registered, reads below its breaking version wait with no
/// marker (§18.3).
pub fn unregistered<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    device: DeviceId,
) -> Result<(), DbError> {
    let breaking = coven_database_base::write_schema::breaking_version(db)?;
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    if breaking == 0 || state.store.is_none() {
        return Ok(());
    }
    let member = member(db, device)?;
    let waiting = coven_database_base::reload_gate::rebuilding(db)?;
    for audience in state.readable_audiences(&member) {
        if state.rebuilt_by(&audience, breaking) && !waiting.contains_key(&audience) {
            // The rebuild's install makes the audience's capture.
            crate::migrations::raise_capture::supersede(db, &audience)?;
            coven_database_base::reload_gate::require_rebuild::<P>(db, call, &audience, None)?;
        }
    }
    Ok(())
}

/// The member that the installation of `device` is for.
fn member(
    db: &StoreSql,
    device: DeviceId,
) -> Result<coven_foundation::id_source::MemberId, DbError> {
    coven_database_domains::store::store_state_tables::installation_member(db, device)?
        .ok_or(DbError::Invariant { what: "an installation with applied slots records its member" })
}

/// Start the wait of an audience whose own state read a change that counts
/// otherwise now (§18.5).
pub fn begin_turned<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
) -> Result<(), DbError> {
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    let marker = first_marker(db, this_device(call)?, audience, None, &state)?
        .ok_or(DbError::Invariant { what: "an own state that read the queue has a marker" })?;
    coven_database_base::reload_gate::require_rebuild::<P>(db, call, audience, Some(marker))
}

/// The audiences whose own state a transaction found to have read a change that
/// counts otherwise at its end (§18.5).
pub struct Turned {
    /// Those an earlier run of the transaction found: they wait from its start.
    waits: Vec<Audience>,
}

/// Start the waits of `turned`, before the transaction changes a row.
pub fn begin_waits<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    turned: &Turned,
) -> Result<(), DbError> {
    turned.waits.iter().try_for_each(|audience| begin_turned::<P>(db, call, audience))
}

/// End the transaction with `VerdictsChanged` if it changed a verdict that the
/// own state of an audience not waiting read. A device that stopped raises
/// nothing, nor does anybody a deleted circle, so nothing waits there.
pub fn check_verdicts(db: &StoreSql, call: &StoreCall<'_>) -> Result<(), DbError> {
    let mut turned = own_states::turned(db)?;
    if turned.is_empty() {
        return Ok(());
    }
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    let raised = state
        .devices
        .get(&this_device(call)?)
        .filter(|device| device.active())
        .map(|device| state.readable_audiences(&device.member))
        .unwrap_or_default();
    turned.retain(|audience| raised.contains(audience));
    if turned.is_empty() {
        return Ok(());
    }
    Err(DbError::VerdictsChanged { audiences: turned })
}

/// Run `transaction`, which applies a slot or a load whole or rolls back. While
/// it turns a verdict that an own state read, run it again with those audiences
/// waiting from its start, so that the app goes on reading the rows from before
/// it (§18.5).
pub fn until_settled<T>(
    mut transaction: impl FnMut(&Turned) -> Result<T, DbError>,
) -> Result<T, DbError> {
    let mut turned = Turned { waits: Vec::new() };
    loop {
        match transaction(&turned) {
            Err(DbError::VerdictsChanged { audiences }) => turned.waits.extend(audiences),
            result => return result,
        }
    }
}

fn this_device(call: &StoreCall<'_>) -> Result<DeviceId, DbError> {
    call.local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })
}

/// The marker that the first step of `audience`'s rebuild runs under: the first
/// one of the state this device has of it, or of its wait, whose breaking
/// migration is past the version the rebuild starts at. None when no marker is,
/// or when a reset that the first one had not read replaced the audience.
fn first_marker(
    db: &StoreSql,
    device: DeviceId,
    audience: &Audience,
    wait: Option<&RebuildWait>,
    state: &StoreState,
) -> Result<Option<WriteId>, DbError> {
    let own = own_states::state(db, audience)?;
    let Some(from) =
        own.map(|own| own.marker).or(wait.and_then(|wait| wait.marker).map(|marker| marker.number))
    else {
        return Ok(None);
    };
    let start = starts_empty(audience, own.and_then(|own| own.made), state)
        .unwrap_or_else(|| state.reached(audience));
    let Some(first) = markers(db, device, from)?.into_iter().find(|marker| marker.breaking > start)
    else {
        return Ok(None);
    };
    let reset = crate::slots::write_boundary::retained(db)?.iter().any(|kept| {
        matches!(
            &kept.boundary,
            coven_database_base::Boundary::Reset { entry, snapshot }
                if snapshot.audience == *audience && entry.get() > first.read_through
        )
    });
    Ok((!reset).then_some(first.write))
}

/// The version `made` of this device's app when it made the circle `audience`,
/// if a rebuild starts there, with no rows: no raise has reached the circle, and
/// its shared version, whose snapshots a rebuild starts from, is an older one.
fn starts_empty(audience: &Audience, made: Option<u32>, state: &StoreState) -> Option<u32> {
    made.filter(|made| !state.schema.contains_key(audience) && *made > state.reached(audience))
}

/// One of this device's migration writes.
struct Marker {
    write: WriteId,
    read_through: u64,
    /// The newest breaking version its app had.
    breaking: u32,
}

/// This device's migration writes from its write `from` on, oldest first.
fn markers(db: &StoreSql, device: DeviceId, from: u64) -> Result<Vec<Marker>, DbError> {
    Ok(coven_database_domains::history::shared_reads::markers(db, device, from)?
        .into_iter()
        .map(|(number, read_through, breaking)| Marker {
            write: WriteId { device, number },
            read_through,
            breaking,
        })
        .collect())
}

/// One step of a rebuild: the migrations it runs, and where.
#[derive(Clone, Debug)]
pub struct RebuildStep {
    /// The marker's header, which the step's migration write has.
    pub header: WriteHeader,
    /// The marker's slot. The step runs after the writes before the marker.
    pub slot: Slot,
    /// The newest breaking version the step reaches.
    pub breaking: u32,
}

/// The rebuild of a waiting audience, once it can run.
#[derive(Clone, Debug)]
pub struct RebuildPlan {
    /// The audience.
    pub audience: Audience,
    /// The breaking version its rows start at.
    pub version: u32,
    /// Whether it starts with no rows: a circle this device made, which no
    /// raise has reached.
    pub made: bool,
    /// Its steps, in order: one at least.
    pub steps: Vec<RebuildStep>,
    /// The versions of the app's breaking migrations.
    pub breaking: Vec<u32>,
    /// For a circle, this device's markers through the circle's version, when
    /// they reach it: a store below that version runs them first.
    pub store_steps: Vec<RebuildStep>,
    /// This device's changes of the store that a circle's rebuild leaves out:
    /// those its own states' migrations read and that are refused.
    pub left_out: Vec<ChangeId>,
}

impl RebuildPlan {
    /// The marker of the last step.
    pub fn last(&self) -> WriteId {
        self.steps[self.steps.len() - 1].header.position
    }
}

/// The rebuilds that can run now, the store's first: those whose device's
/// newest marker is queued and has a slot, and that didn't fail with the steps
/// they have. `breaking` has the versions of the app's breaking migrations.
///
/// A circle's rebuild of several steps, or one after a migration that captured a
/// change of the store, waits for the store's shared state: what this device wrote
/// in the store has its final verdict then (§18.3).
pub fn plans(
    db: &StoreSql,
    device: DeviceId,
    breaking: &[u32],
) -> Result<Vec<RebuildPlan>, DbError> {
    let waiting = coven_database_base::reload_gate::rebuilding(db)?;
    if waiting.is_empty() {
        return Ok(Vec::new());
    }
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    let store_shared = !own_states::holds(db, &Audience::Store)?
        && !coven_database_base::reload_gate::reloading(db, &Audience::Store)?;
    let captured_in_store = own_states::captured_in_store(db)?;
    let mut plans = Vec::new();
    let newest = breaking.iter().copied().max().unwrap_or(0);
    for (audience, wait) in waiting {
        // One that history has at the app's version loads with no rebuild.
        if !state.rebuilt_by(&audience, newest) {
            continue;
        }
        // An audience with no marker waits for this device's registration.
        let Some(first) = wait.marker else { continue };
        let own = own_states::state(db, &audience)?;
        let made = starts_empty(&audience, own.and_then(|own| own.made), &state);
        // A raise's version counts additions too.
        let reached = made.unwrap_or_else(|| state.reached(&audience));
        let version =
            breaking.iter().copied().filter(|version| *version <= reached).max().unwrap_or(0);
        let markers = markers(db, device, first.number)?;
        let Some(newest) = markers.last() else {
            return Err(DbError::Invariant { what: "a wait's marker is queued or landed" });
        };
        if coven_database_base::sequence::write_slot(db, newest.write)?.is_none() {
            continue;
        }
        let mut steps = Vec::new();
        for marker in rising(markers, version) {
            let Some(step) = step(db, &marker)? else {
                return Err(DbError::Invariant { what: "a rebuild's landed marker is kept" });
            };
            steps.push(step);
        }
        let store_steps =
            if audience == Audience::Store { Vec::new() } else { through(db, device, version)? };
        let Some(last) = steps.last() else {
            return Err(DbError::Invariant { what: "a waiting audience has a step to rebuild" });
        };
        if wait.failed == Some(last.header.position)
            || (audience != Audience::Store
                && !store_shared
                && (captured_in_store || steps.len() + store_steps.len() > 1))
        {
            continue;
        }
        let left_out = if audience == Audience::Store {
            Vec::new()
        } else {
            own_states::refused_in_store(db, device)?
        };
        plans.push(RebuildPlan {
            audience,
            version,
            made: made.is_some(),
            steps,
            breaking: breaking.to_vec(),
            store_steps,
            left_out,
        });
    }
    Ok(plans)
}

/// Those of `markers` that each reach a breaking version past `from` and past
/// the ones before them.
fn rising(markers: Vec<Marker>, from: u32) -> impl Iterator<Item = Marker> {
    markers
        .into_iter()
        .scan(from, |reached, marker| {
            let rises = marker.breaking > *reached;
            *reached = marker.breaking.max(*reached);
            Some(rises.then_some(marker))
        })
        .flatten()
}

/// The step that runs under `marker`. None when the marker has no slot or this
/// device forgot it.
fn step(db: &StoreSql, marker: &Marker) -> Result<Option<RebuildStep>, DbError> {
    let header = coven_database_base::write_headers::read(db, marker.write)?;
    let slot = coven_database_base::sequence::write_slot(db, marker.write)?;
    Ok(header.zip(slot).map(|(frame, slot)| RebuildStep {
        header: frame.header,
        slot,
        breaking: marker.breaking,
    }))
}

/// The steps of this device's landed markers through breaking `version`, none
/// unless they reach it.
fn through(db: &StoreSql, device: DeviceId, version: u32) -> Result<Vec<RebuildStep>, DbError> {
    let mut steps = Vec::new();
    for marker in rising(markers(db, device, 0)?, 0).filter(|marker| marker.breaking <= version) {
        steps.extend(step(db, &marker)?);
    }
    if steps.last().is_none_or(|last| last.breaking < version) {
        steps.clear();
    }
    Ok(steps)
}

/// The write that marks a rebuild in the queue.
pub fn queue_marker(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
) -> Result<coven_format::write::WriteRecord, DbError> {
    let device = this_device(call)?;
    let marker = crate::local::write_record::rebuild_marker(db, call, device, now)?;
    coven_database_domains::merge::write_commit::retain_original(db, &marker.header, None)?;
    crate::local::queue_write::queue(db, call, schema, &marker, false, Default::default())?;
    crate::migrations::raise_capture::follow(db, marker.header.position)?;
    Ok(marker)
}

#[cfg(test)]
#[path = "rebuild_wait_tests.rs"]
mod tests;
