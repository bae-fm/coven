use crate::sql::connection_setup::tests::coven_tables;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_state::DeviceState;
use coven_database_base::{DbError, Joined, StoreCircle, StoreDevice, StoreMember, StoreState};
use coven_foundation::id_source::{CircleId, DeviceId, MemberId};

/// This device.
const OWN: DeviceId = DeviceId(1);

/// A connection whose tables hold one member, this device registered under
/// that member, a circle holding the member and a deleted circle.
fn membership() -> (tempfile::TempDir, StoreSql) {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let member = MemberId(uuid::Uuid::from_bytes([1; 16]));
    let circle = |seed| CircleId(uuid::Uuid::from_u128(seed));
    let mut state = super::read(&sql).unwrap();
    state.members = [(
        member,
        StoreMember {
            keys: coven_format::test_utils::keys_from_seed(1).public_keys(),
            keys_by: OWN,
            access: Some(coven_format::MemberAccess::S3AccessKey {
                access_key_id: "fixture-access-key".into(),
            }),
            role: coven_format::admin::MemberRole::Admin,
            removed: false,
            joined: Joined { person: None, circle: circle(1) },
        },
    )]
    .into();
    state.devices =
        [(OWN, StoreDevice { member, name: "mine".into(), state: DeviceState::Active })].into();
    state.circles = [
        (circle(7), StoreCircle { name: "Gifts".into(), members: [member].into(), base: 0 }),
        (circle(8), StoreCircle { name: "Old".into(), members: [].into(), base: 0 }),
    ]
    .into();
    state.circle_deletions.insert(circle(8), coven_merge::slot(1));
    super::replace(&sql, &state).unwrap();
    let _: StoreState = super::read(&sql).unwrap();
    (directory, sql)
}

/// Each stored member fact, and the member a device registered under, that
/// doesn't decode fails the read as `DamagedDatabase` (§19.3), whichever
/// read meets it.
#[test]
fn a_stored_member_fact_that_does_not_decode_is_damaged_database() {
    for broken in super::MEMBER_DAMAGE {
        let (_directory, sql) = membership();
        super::damage(&sql, broken);
        let read = crate::store::members::members(&sql, OWN);
        assert!(matches!(read, Err(DbError::DamagedDatabase)), "{broken}: {read:?}");
        if broken.contains("member=") {
            assert!(matches!(super::device_member(&sql, OWN), Err(DbError::DamagedDatabase)));
        }
    }
}

/// §19.3: a stored circle, audience or slot that doesn't decode is damage,
/// as a member fact's is, never a query error or a panic.
#[test]
fn a_stored_circle_or_slot_that_does_not_decode_is_damaged_database() {
    for broken in super::CIRCLE_DAMAGE {
        let (_directory, sql) = membership();
        super::damage(&sql, broken);
        let read = super::read(&sql);
        assert!(matches!(read, Err(DbError::DamagedDatabase)), "{broken}: {read:?}");
    }
}
