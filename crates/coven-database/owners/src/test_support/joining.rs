//! The registered device, the member it joined as and the change that registers
//! it, for the tests of the app's joining write.

use crate::test_support::{member, TestStore};
use coven_database_base::{DeviceState, Joined, StoreCircle, StoreDevice, StoreMember, StoreState};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::CircleId;

pub const CIRCLE: CircleId = CircleId(uuid::Uuid::from_u128(77));

/// The state after an admission that registered `store`'s device for a
/// member whose admission recorded `joined`, and made their circle.
pub fn registered(store: &TestStore, joined: Joined) -> StoreState {
    let mut state = StoreState::default();
    state.circles.insert(
        joined.circle,
        StoreCircle { name: "Dan's".into(), members: [member(7)].into(), base: 0 },
    );
    state.members.insert(
        member(7),
        StoreMember {
            keys: crate::test_support::keys(7),
            keys_by: coven_foundation::id_source::DeviceId(1),
            access: None,
            role: MemberRole::Member,
            removed: false,
            joined,
        },
    );
    state.devices.insert(
        store.device(),
        StoreDevice { member: member(7), name: "Phone".into(), state: DeviceState::Active },
    );
    state
}

pub fn dan() -> Joined {
    Joined { person: Some("Dan".into()), circle: CIRCLE }
}

pub fn registration() -> StoreChange {
    StoreChange::AddDevice { name: "Phone".into(), replaces: None, keeps: None }
}
