//! Checked entry boundaries, their immutable coverage, and slot selection.
use coven_database_base::judgement::ChangeVerdict;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{Boundary, DbError, StoreState};
use coven_database_domains::store::store_state_tables::{retained_boundary, RetainedBoundary};
use coven_format::{value::Slot, write::WriteHeader};
use coven_merge::Audience;
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// Each kept raise and reset's boundary, in slot order.
#[cfg(any(test, feature = "test-utils"))]
pub fn selected(database: &StoreSql) -> Result<Vec<Boundary>, DbError> {
    Ok(retained(database)?.into_iter().map(|row| row.boundary).collect())
}

/// A checked raise or reset and its authenticated snapshot coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundaryCoverage {
    /// The checked change, including its original slot and snapshot identity.
    pub boundary: Boundary,
    /// The slot coverage authenticated by its snapshot prefix.
    pub included: u64,
}

/// Keep a checked boundary, once, at its entry's slot. No later reset of
/// its audience names coverage below it (§16.3).
pub fn record(database: &StoreSql, boundary: &Boundary) -> Result<(), DbError> {
    let (kind, version) = match boundary {
        Boundary::SchemaChange(version) => ("schema", Some(version.number)),
        Boundary::Reset { .. } => ("reset", None),
    };
    let entry = boundary.entry();
    let snapshot = boundary.snapshot();
    coven_database_domains::merge::reset_bytes::bound(database, &snapshot.audience, entry.get())?;
    database.execute(
        "INSERT INTO _coven_boundaries(slot,kind,version,audience,snapshot_device,snapshot_number)
         VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(slot) DO NOTHING",
        params![
            entry.get().to_be_bytes().as_slice(),
            kind,
            version,
            &snapshot.audience,
            snapshot.device,
            snapshot.number.to_be_bytes().as_slice()
        ],
    )?;
    Ok(())
}

/// Keep a boundary with its authenticated coverage, without realizing it.
/// Coverage once checked never changes.
fn keep_coverage(database: &StoreSql, coverage: &BoundaryCoverage) -> Result<(), DbError> {
    record(database, &coverage.boundary)?;
    let slot = coverage.boundary.entry().get().to_be_bytes();
    let previous: Option<Vec<u8>> = database.query_row(
        "SELECT included FROM _coven_boundaries WHERE slot=?1",
        [slot.as_slice()],
        |row| row.get(0),
    )?;
    let included = coverage.included.to_be_bytes().to_vec();
    if previous.is_some_and(|checked| checked != included) {
        return Err(coven_database_base::snapshot_error::invalid(
            "checked boundary coverage changed",
        ));
    }
    database.execute(
        "UPDATE _coven_boundaries SET included=?2 WHERE slot=?1",
        params![slot.as_slice(), included],
    )?;
    Ok(())
}

/// Keep a boundary with its authenticated coverage and realize it in the
/// data view: whether this applied it, which a boundary already applied
/// does not.
pub fn record_coverage(database: &StoreSql, coverage: &BoundaryCoverage) -> Result<bool, DbError> {
    keep_coverage(database, coverage)?;
    let applied = database.execute(
        "UPDATE _coven_boundaries SET applied=1 WHERE slot=?1 AND applied=0",
        [coverage.boundary.entry().get().to_be_bytes().as_slice()],
    )?;
    Ok(applied == 1)
}

/// Install the reload's effective boundaries, retaining every checked
/// coverage fact. The applied bit records the committed data view, not slot
/// selection, and it also distinguishes a repeated reset reload. `realizes`
/// says which audiences the member hasn't left: a boundary of another one
/// stays as realized as it was (§15.8). Returns the slots of the resets that
/// this realizes.
pub fn replace(
    database: &StoreSql,
    boundaries: Vec<BoundaryCoverage>,
    realizes: impl Fn(&Audience) -> bool,
) -> Result<Vec<Slot>, DbError> {
    let mut ids = BTreeSet::new();
    for boundary in &boundaries {
        if !ids.insert(boundary.boundary.entry()) {
            return Err(coven_database_base::snapshot_error::invalid(
                "reload repeats a boundary slot",
            ));
        }
    }
    let previous: BTreeSet<_> = database
        .query("SELECT slot FROM _coven_boundaries WHERE applied=1", [], |row| {
            coven_database_domains::store::store_state_tables::slot(row, 0)
        })?
        .into_iter()
        .collect();
    let changed_resets = boundaries
        .iter()
        .filter_map(|coverage| match &coverage.boundary {
            Boundary::Reset { entry, snapshot, .. }
                if !previous.contains(entry) && realizes(&snapshot.audience) =>
            {
                Some(*entry)
            }
            _ => None,
        })
        .collect();
    database.execute("DELETE FROM _coven_boundaries", [])?;
    for boundary in &boundaries {
        if previous.contains(&boundary.boundary.entry())
            || realizes(&boundary.boundary.snapshot().audience)
        {
            record_coverage(database, boundary)?;
        } else {
            keep_coverage(database, boundary)?;
        }
    }
    Ok(changed_resets)
}

/// The slot of the raise whose snapshot is `snapshot`, if one is.
pub fn raised_by(
    database: &StoreSql,
    snapshot: &coven_format::admin::SnapshotFileId,
) -> Result<Option<Slot>, DbError> {
    Ok(database
        .query(
            "SELECT slot FROM _coven_boundaries WHERE kind='schema' AND audience=?1 AND snapshot_device=?2 AND snapshot_number=?3",
            params![&snapshot.audience, snapshot.device, snapshot.number.to_be_bytes().as_slice()],
            |row| coven_database_domains::store::store_state_tables::slot(row, 0),
        )?
        .pop())
}

/// The boundaries this device keeps.
pub fn retained(database: &StoreSql) -> Result<Vec<RetainedBoundary>, DbError> {
    Ok(database.query(
        "SELECT b.kind,b.version,b.audience,b.snapshot_device,b.snapshot_number,b.slot,b.included,b.applied
         FROM _coven_boundaries b ORDER BY b.slot",
        [],
        |row| retained_boundary(row, 0),
    )?)
}

/// What a realized boundary decides about an uncovered part of its audience.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundaryRule {
    /// An older-schema part needs admission through the raise's retained
    /// breaking steps (§18.6).
    Raise(u32),
    /// A reset ignores a part whose write had not read this entry (§19.4).
    Reset(Slot),
}

/// The boundary facts realized by the current data projection.
pub struct WriteBoundary {
    /// The audience whose boundary this is.
    pub audience: Audience,
    /// The write's timestamp.
    pub rule: BoundaryRule,
    /// The write's slot.
    pub included: u64,
}

impl WriteBoundary {
    /// Every boundary recorded.
    pub fn load(database: &StoreSql) -> Result<Vec<Self>, DbError> {
        let mut state = StoreState::default();
        let mut result = Vec::new();
        for row in retained(database)? {
            if row.boundary.already_in_place(&state) {
                continue;
            }
            row.boundary.apply(&mut state);
            if row.applied {
                result.push(Self {
                    audience: row.boundary.snapshot().audience.clone(),
                    rule: match &row.boundary {
                        Boundary::SchemaChange(version) => BoundaryRule::Raise(version.number),
                        Boundary::Reset { entry, .. } => BoundaryRule::Reset(*entry),
                    },
                    included: row.included.ok_or(DbError::DamagedDatabase)?,
                });
            }
        }
        Ok(result)
    }

    /// The realized boundaries, with each unpublished raise capture judging
    /// its audience as its kept raise will: a migrated device applies
    /// received writes before its raise is kept, so a capture taken again
    /// after its catch-up covers them (§16.3, §18.5). A capture whose
    /// audience already realized a raise to its version adds nothing.
    pub fn judging(database: &StoreSql) -> Result<Vec<Self>, DbError> {
        let mut boundaries = Self::load(database)?;
        for (audience, version, included) in
            crate::migrations::raise_capture::provisional(database)?
        {
            let realized = boundaries.iter().any(|b| {
                b.audience == audience
                    && matches!(b.rule, BoundaryRule::Raise(number) if number >= version)
            });
            if !realized {
                boundaries.push(Self { audience, rule: BoundaryRule::Raise(version), included });
            }
        }
        Ok(boundaries)
    }

    /// This boundary's verdict on an uncovered part of its audience: a kept
    /// reset ignores a part whose write had not read the reset entry (§19.4);
    /// a raise returns a candidate schema exclusion, resolved by the interpreter
    /// using the retained breaking steps (§18.6).
    pub fn excludes(
        &self,
        header: &WriteHeader,
        audience: &Audience,
        slot: Option<Slot>,
    ) -> Option<ChangeVerdict> {
        if *audience != self.audience || slot.is_some_and(|slot| slot.get() <= self.included) {
            return None;
        }
        match &self.rule {
            BoundaryRule::Raise(version) => {
                (header.schema_version < *version).then_some(ChangeVerdict::Excluded(*version))
            }
            BoundaryRule::Reset(entry) => {
                (header.read_through < entry.get()).then_some(ChangeVerdict::Ignored(*entry))
            }
        }
    }

    /// Whether the selected boundaries ignore one part (§18.6): its changes
    /// stay as evidence and are never checked or merged.
    pub fn ignore(
        boundaries: &[Self],
        header: &WriteHeader,
        audience: &Audience,
        slot: Option<Slot>,
    ) -> bool {
        matches!(
            Self::part_verdict(boundaries, header, audience, slot),
            Some(ChangeVerdict::Ignored(_))
        )
    }

    /// The selected boundaries' combined verdict on one part. Reset
    /// eligibility comes first, so an ignored part never gains a schema loss;
    /// otherwise the highest excluding raise names the loss.
    pub fn part_verdict(
        boundaries: &[Self],
        header: &WriteHeader,
        audience: &Audience,
        slot: Option<Slot>,
    ) -> Option<ChangeVerdict> {
        let verdicts: Vec<_> = boundaries
            .iter()
            .filter_map(|boundary| boundary.excludes(header, audience, slot))
            .collect();
        verdicts
            .iter()
            .find(|verdict| matches!(verdict, ChangeVerdict::Ignored(_)))
            .cloned()
            .or_else(|| {
                verdicts
                    .iter()
                    .filter_map(|verdict| match verdict {
                        ChangeVerdict::Excluded(version) => Some(*version),
                        _ => None,
                    })
                    .max()
                    .map(ChangeVerdict::Excluded)
            })
    }
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_boundaries SELECT n,'schema',1,audience,device,n,counter(1),1 FROM fixture;",
    )
    .unwrap();
}

/// Damage every boundary to be of no known kind.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_kinds(db: &StoreSql) {
    db.batch(
        "PRAGMA ignore_check_constraints=ON; UPDATE _coven_boundaries SET kind='lost';
         PRAGMA ignore_check_constraints=OFF;",
    )
    .unwrap()
}

#[cfg(test)]
#[path = "write_boundary_tests.rs"]
mod tests;
