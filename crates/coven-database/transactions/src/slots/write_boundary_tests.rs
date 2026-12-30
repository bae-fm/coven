use super::{record_coverage, retained, selected, BoundaryRule, WriteBoundary};
use coven_database_base::judgement::ChangeVerdict;
use coven_database_base::{Boundary, DbError, StoreVersion};
use coven_database_domains::test_support::{coven_connection, coven_tables};
use coven_format::admin::SnapshotFileId;
use coven_format::write::{WriteDisposition, WriteHeader};
use coven_foundation::id_source::{CircleId, DeviceId};
use coven_merge::{slot, Audience};

fn reset(entry: u64) -> Boundary {
    let entry = slot(entry);
    Boundary::Reset {
        entry,
        snapshot: SnapshotFileId {
            audience: Audience::Store,
            device: DeviceId(99),
            number: entry.get(),
        },
    }
}

fn raise(audience: Audience, version: u32, entry: u64) -> Boundary {
    let entry = slot(entry);
    Boundary::SchemaChange(StoreVersion {
        number: version,
        snapshot: SnapshotFileId { audience, device: DeviceId(98), number: entry.get() },
        entry,
    })
}

/// The header of a write at schema version 1 that read through no slot.
fn a_write_header() -> WriteHeader {
    let device = DeviceId(1);
    WriteHeader {
        position: coven_merge::WriteId { device, number: 1 },
        timestamp: coven_merge::Timestamp::new(1, 0, device).unwrap(),
        read_through: 0,
        schema_version: 1,
        disposition: WriteDisposition::Apply,
    }
}

/// §19.3: a stored boundary of no kind coven writes is damage, not a query
/// error.
#[test]
fn a_stored_boundary_of_no_known_kind_is_damaged_database() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let entry = coven_merge::slot(1);
    let snapshot =
        SnapshotFileId { audience: Audience::Store, device: DeviceId(99), number: entry.get() };
    super::record(&sql, &Boundary::Reset { entry, snapshot }).unwrap();
    super::damage_kinds(&sql);
    let read = coven_database_domains::store::store_state_tables::read(&sql);
    assert!(matches!(read, Err(DbError::DamagedDatabase)), "{read:?}");
}

/// A boundary's coverage is kept once: the same coverage again changes
/// nothing, other coverage is refused, and a reopened store has it.
#[test]
fn coverage_survives_restart_and_rejects_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let sql = coven_tables(&path);
    let coverage = |included| super::BoundaryCoverage { boundary: reset(1), included };
    assert!(record_coverage(&sql, &coverage(0)).unwrap());
    assert!(!record_coverage(&sql, &coverage(0)).unwrap());
    assert!(record_coverage(&sql, &coverage(1)).is_err());
    drop(sql);
    let sql = coven_connection(&path);
    let boundaries = WriteBoundary::load(&sql).unwrap();
    assert_eq!(boundaries.len(), 1);
    assert_eq!(boundaries[0].rule, BoundaryRule::Reset(slot(1)));
    assert_eq!(boundaries[0].included, 0);
}

#[test]
fn schema_boundaries_are_independent_for_each_audience() {
    let header = a_write_header();
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let circle = Audience::Circle(CircleId(uuid::Uuid::from_u128(1)));
    let boundary =
        WriteBoundary { audience: circle.clone(), rule: BoundaryRule::Raise(2), included: 0 };
    assert!(boundary.excludes(&header, &Audience::Store, None).is_none());
    assert_eq!(boundary.excludes(&header, &circle, None), Some(ChangeVerdict::Excluded(2)));
    for (audience, entry) in [(circle, 1), (Audience::Store, 2)] {
        let coverage = super::BoundaryCoverage { boundary: raise(audience, 2, entry), included: 0 };
        assert!(record_coverage(&sql, &coverage).unwrap());
    }
    assert_eq!(selected(&sql).unwrap().len(), 2);
    assert_eq!(retained(&sql).unwrap().len(), 2);
}

#[test]
fn reset_uses_the_authored_prefix_and_precedes_schema_exclusion() {
    let mut header = a_write_header();
    let reset = WriteBoundary {
        audience: Audience::Store,
        rule: BoundaryRule::Reset(slot(5)),
        included: 3,
    };
    let raise =
        WriteBoundary { audience: Audience::Store, rule: BoundaryRule::Raise(2), included: 3 };
    let boundaries = [raise, reset];
    let verdict = |header: &_, at: u64| {
        WriteBoundary::part_verdict(&boundaries, header, &Audience::Store, Some(slot(at)))
    };
    assert_eq!(verdict(&header, 3), None);
    assert_eq!(verdict(&header, 6), Some(ChangeVerdict::Ignored(slot(5))));
    header.read_through = 5;
    assert_eq!(verdict(&header, 6), Some(ChangeVerdict::Excluded(2)));
}
