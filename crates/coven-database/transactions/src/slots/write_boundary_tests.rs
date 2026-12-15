use coven_database_domains::test_support::coven_tables;
use coven_database_base::{Boundary, DbError};
use coven_format::admin::SnapshotId;
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;

/// §19.3: a stored boundary of no kind coven writes is damage, not a query
/// error.
#[test]
fn a_stored_boundary_of_no_known_kind_is_damaged_database() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let entry = coven_merge::slot(1);
    let snapshot =
        SnapshotId { audience: Audience::Store, device: DeviceId(99), number: entry.get() };
    super::record(&sql, &Boundary::Reset { entry, snapshot }).unwrap();
    super::damage_kinds(&sql);
    let read = coven_database_domains::store::store_state_tables::read(&sql);
    assert!(matches!(read, Err(DbError::DamagedDatabase)), "{read:?}");
}
