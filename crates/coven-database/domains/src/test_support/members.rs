//! The members, devices and circles a test records in a store's state,
//! without replaying a log.

use crate::store::store_state_tables;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_state::{DeviceState, StoreCircle, StoreDevice, StoreMember};
use coven_database_base::StoreIdentity;
use coven_foundation::id_source::{CircleId, DeviceId, IdSource, MemberId, SequentialIds, StoreId};

/// The store name chosen by fixture creation entries.
pub const STORE_NAME: &str = "database tests";

/// The id of the store that fixture creation entries name.
pub fn store_id() -> StoreId {
    StoreId(SequentialIds::new().new_id())
}

/// The public keys of member `seed`.
pub fn keys(seed: u8) -> coven_format::admin::MemberPublicKeys {
    coven_format::test_utils::keys_from_seed(seed).public_keys()
}

/// The id of member `seed`.
pub fn member(seed: u8) -> MemberId {
    MemberId(uuid::Uuid::from_bytes([seed; 16]))
}

/// What member `seed`'s admission recorded: a name, and a private circle
/// whose id is `seed` repeated.
pub fn joined(seed: u8) -> coven_database_base::Joined {
    coven_database_base::Joined {
        person: Some(format!("Person {seed}")),
        circle: CircleId(uuid::Uuid::from_bytes([seed; 16])),
    }
}

/// Record `device` as member `seed`'s, as an applied registration would.
pub fn register(db: &mut StoreSql, device: DeviceId, seed: u8) {
    let member = member(seed);
    db.transaction(|db| {
        let mut state = store_state_tables::read(db)?;
        state.members.entry(member).or_insert(StoreMember {
            keys: keys(seed),
            keys_by: DeviceId(1),
            access: Some(coven_format::MemberAccess::S3AccessKey {
                access_key_id: format!("fixture-key-{seed}"),
            }),
            role: coven_format::admin::MemberRole::Member,
            removed: false,
            joined: joined(seed),
        });
        state.devices.entry(device).or_insert(StoreDevice {
            member,
            name: "Device".into(),
            state: DeviceState::Active,
        });
        store_state_tables::replace(db, &state)
    })
    .unwrap();
}

/// Supply committed membership of `circle` for `device`, for tests of local
/// writes.
pub fn join_circle(db: &mut StoreSql, device: DeviceId, circle: CircleId) {
    let member = member(1);
    db.transaction(|db| {
        let mut state = store_state_tables::read(db)?;
        state.members.entry(member).or_insert(StoreMember {
            keys: keys(1),
            keys_by: DeviceId(1),
            access: Some(coven_format::MemberAccess::S3AccessKey {
                access_key_id: "fixture-access-key".into(),
            }),
            role: coven_format::admin::MemberRole::Admin,
            removed: false,
            joined: joined(1),
        });
        let device = state.devices.entry(device).or_insert(StoreDevice {
            member,
            name: "Local device".into(),
            state: DeviceState::Active,
        });
        let member = device.member;
        state
            .circles
            .entry(circle)
            .or_insert(StoreCircle {
                name: "Circle".into(),
                members: std::collections::BTreeSet::new(),
                base: 0,
            })
            .members
            .insert(member);
        store_state_tables::replace(db, &state)
    })
    .unwrap();
}

/// Make `device` the creator of a store, so that a breaking migration has
/// audiences to capture.
pub fn create_store(db: &mut StoreSql, device: DeviceId) {
    register(db, device, 1);
    db.transaction(|db| {
        let mut state = store_state_tables::read(db)?;
        state.store = Some(StoreIdentity {
            id: store_id(),
            name: STORE_NAME.into(),
            named_at: coven_merge::slot(1),
        });
        store_state_tables::replace(db, &state)
    })
    .unwrap();
}

/// Take `device`'s member out of `circle`, as the entry that removes them does.
pub fn leave_circle(db: &mut StoreSql, device: DeviceId, circle: CircleId) {
    db.transaction(|db| {
        let mut state = store_state_tables::read(db)?;
        let member = state.devices[&device].member;
        state.circles.get_mut(&circle).unwrap().members.remove(&member);
        store_state_tables::replace(db, &state)
    })
    .unwrap();
}
