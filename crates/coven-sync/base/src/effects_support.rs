//! Administrative entries and states built for coven-sync's tests.

use crate::{effects::checked_change, OperationRejection};
use coven_database::{AdminEffect, StoreState};
use coven_format::{
    admin::{MemberRole, StoreChange},
    sequence::SlotHeader,
};
use coven_foundation::id_source::{CircleId, DeviceId, KeyId, MemberId, StoreId};
use coven_merge::slot;
use std::collections::BTreeMap;

/// The member whose id is `n`.
pub fn id(n: u128) -> MemberId {
    MemberId(uuid::Uuid::from_u128(n))
}

/// The public keys made from seed `n`.
pub fn keys(n: u8) -> coven_crypto::MemberPublicKeys {
    coven_format::test_utils::keys_from_seed(n).public_keys()
}

/// An S3 access key whose id is `n`.
pub fn access(n: u8) -> coven_format::MemberAccess {
    coven_format::MemberAccess::S3AccessKey { access_key_id: n.to_string() }
}

/// The entry removing `member` from `circle`, with the key it introduces.
pub fn remove_circle_member(circle: CircleId, member: MemberId) -> StoreChange {
    StoreChange::RemoveCircleMember {
        circle,
        member,
        key: KeyId(uuid::Uuid::from_u128(900)),
        key_hash: [9; 32],
    }
}

/// The header of `device`'s slot by member `author`, which claims the number after `after`.
pub fn header(device: u64, author: u128, after: u64) -> SlotHeader {
    SlotHeader { device: DeviceId(device), author: id(author), after, claim: after + 1 }
}

/// A store's state with the members, circles and keys the effects tests share.
pub fn household() -> StoreState {
    let change = StoreChange::CreateStore {
        store: StoreId(uuid::Uuid::from_u128(10)),
        name: "household".into(),
        admin: keys(1),
        device_name: "Ana".into(),
        key: KeyId(uuid::Uuid::from_u128(11)),
        key_hash: [1; 32],
        person: "Ana".into(),
        circle: circle(1),
        circles: vec![],
    };
    let state = checked_change(
        &StoreState::default(),
        &header(1, 1, 0),
        slot(1),
        &change,
        &BTreeMap::new(),
        &[],
    )
    .unwrap()
    .unwrap()
    .state;
    let state = checked_change(
        &state,
        &header(1, 1, 1),
        slot(2),
        &StoreChange::SetUpStorage { access: access(1) },
        &BTreeMap::new(),
        &[],
    )
    .unwrap()
    .unwrap()
    .state;
    checked_change(
        &state,
        &header(1, 1, 2),
        slot(3),
        &admit(2, MemberRole::Admin, 2),
        &BTreeMap::new(),
        &[],
    )
    .unwrap()
    .unwrap()
    .state
}

/// The circle admitting member `n` makes: a fixed id, name and commitment,
/// with no key material at this level.
pub fn circle(n: u8) -> coven_format::admin::NewCircle {
    coven_format::admin::NewCircle {
        circle: CircleId(uuid::Uuid::from_u128(500 + u128::from(n))),
        name: format!("circle {n}"),
        breaking_version: 0,
        key: coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(600 + u128::from(n))),
        key_hash: [n; 32],
    }
}

/// Admit member `n` with seed `n`'s keys and access and `role`, registering
/// device `device` for them and making their circle (§13.2).
pub fn admit(n: u8, role: MemberRole, device: u64) -> StoreChange {
    StoreChange::AdmitMember {
        member: id(n.into()),
        keys: keys(n),
        role,
        access: access(n),
        device: DeviceId(device),
        device_name: format!("device {device}"),
        person: "Person".into(),
        circle: circle(n),
    }
}

/// The effect of `change` in `state`, by the member numbered `author`, or why the change is
/// rejected.
pub fn apply(
    state: &StoreState,
    author: u64,
    change: StoreChange,
) -> Result<Option<AdminEffect>, OperationRejection> {
    checked_change(
        state,
        &header(author, author as u128, 3),
        slot(4),
        &change,
        &BTreeMap::new(),
        &[],
    )
}

/// The id of the circle the effects tests name "gifts".
pub fn gifts() -> CircleId {
    CircleId(uuid::Uuid::from_u128(12))
}

/// The entry creating `circle` named `name`, with the key it introduces.
pub fn create_circle(circle: CircleId, name: &str) -> StoreChange {
    StoreChange::CreateCircle {
        circle,
        name: name.into(),
        key: KeyId(uuid::Uuid::from_u128(circle.0.as_u128() + 100)),
        key_hash: [2; 32],
        breaking_version: 0,
    }
}

/// Adds member 3, a plain member with a device, to `household()`.
pub fn with_a_plain_member(state: &StoreState) -> StoreState {
    apply(state, 1, admit(3, MemberRole::Member, 3)).unwrap().unwrap().state
}
