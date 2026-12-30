use super::*;
use crate::{Boundary, StoreVersion};
use coven_format::admin::SnapshotFileId;
use coven_foundation::id_source::{CircleId, DeviceId};
use coven_merge::{slot, Audience};

#[test]
fn settings_check_only_the_store_identity() {
    let store = StoreIdentity {
        id: StoreId(uuid::Uuid::from_u128(1)),
        name: "Renamed".into(),
        named_at: coven_merge::slot(4),
    };
    let mut settings =
        coven_foundation::files::StoreSettings { id: store.id, device_id: DeviceId(2) };
    store.check_settings(&settings).unwrap();
    settings.id = StoreId(uuid::Uuid::from_u128(3));
    assert!(
        matches!(store.check_settings(&settings), Err(DbError::StoreSettingsMismatch { store: id }) if id == store.id)
    );
}

fn circle(number: u128) -> CircleId {
    CircleId(uuid::Uuid::from_u128(number))
}

/// A state holding the circles with these bases, one of them deleted.
fn holding_circles(bases: &[(u128, u32)], deleted: &[u128]) -> StoreState {
    let mut state = StoreState::default();
    for (number, base) in bases {
        state.circles.insert(
            circle(*number),
            StoreCircle { name: "Circle".into(), members: Default::default(), base: *base },
        );
    }
    for number in deleted {
        state.circle_deletions.insert(circle(*number), coven_merge::slot(1));
    }
    state
}

fn garden() -> Audience {
    Audience::Circle(circle(1))
}

#[test]
fn only_circles_below_the_breaking_version_are_rebuilt() {
    let state = holding_circles(&[(1, 0), (2, 2), (3, 0)], &[3]);
    let orchard = Audience::Circle(circle(2));
    let gone = Audience::Circle(circle(3));
    let rebuilds = |audience: &Audience, breaking| state.rebuilt_by(audience, breaking);
    assert!(rebuilds(&garden(), 2));
    assert!(rebuilds(&garden(), 1));
    assert!(!rebuilds(&orchard, 2), "a circle at the version reloads");
    assert!(!rebuilds(&gone, 2), "a deleted circle reloads");
    assert!(!rebuilds(&garden(), 0), "no breaking migration ran");
    assert!(rebuilds(&Audience::Store, 2), "the store, below the version, is rebuilt");
    assert!(!rebuilds(&Audience::Store, 0), "no breaking migration ran");
}

#[test]
fn an_established_version_does_not_select_a_later_preparation() {
    let first = SnapshotFileId { audience: Audience::Store, device: DeviceId(1), number: 1 };
    let mut state = StoreState::default();
    Boundary::SchemaChange(StoreVersion { number: 2, snapshot: first, entry: slot(4) })
        .apply(&mut state);
    let later = SnapshotFileId { audience: Audience::Store, device: DeviceId(2), number: 1 };
    assert!(Boundary::schema_in_place(&state, 2, &later));
    assert!(!Boundary::schema_in_place(&state, 3, &later));
}
