//! Whom the keeping computer's history lets in, and what each device changes
//! in the store's storage.

use super::*;
use crate::test_support::{invite, Household};
use coven_crypto::{AccessKeys, ComputerKey, ComputerKeys};
use coven_format::admin::StoreChange;
use coven_format::test_utils::keys_from_seed;
use coven_foundation::id_source::{ObjectId, StoreId};
use coven_merge::slot;

const STORE: StoreId = StoreId(uuid::Uuid::from_u128(1));
const PHONE: DeviceId = DeviceId(1);
const BENS: DeviceId = DeviceId(2);
const LAPTOP: DeviceId = DeviceId(3);

/// What a device of `member` with seed `seed`'s pair says.
fn says(member: MemberId, seed: u8, device: DeviceId) -> AccessStatement {
    let access = AccessKeys::generate().unwrap().public();
    AccessStatement::sign(member, &keys_from_seed(seed), STORE, &computer(), device, &access)
}

fn computer() -> ComputerKey {
    ComputerKeys::generate().unwrap().public()
}

fn stopped(kind: ComputerStopKind, slot: Slot) -> Standing {
    Standing::Stopped(ComputerStop { kind, slot: slot.into() })
}

fn remove(device: DeviceId) -> StoreChange {
    StoreChange::RemoveDevice { device }
}

/// A member's current pair lets in each device that history hasn't stopped,
/// one that is yet to register among them. A pair that history bound to
/// nobody, or to someone else, says nothing.
#[test]
fn a_members_current_pair_lets_a_device_in() {
    let household = Household::new();
    let (ana, ben, history) = (household.ana, household.ben, &household.history);
    for device in [PHONE, LAPTOP, DeviceId(9)] {
        assert_eq!(history.standing(&says(ana, 1, device)), Standing::Inside);
    }
    assert_eq!(history.standing(&says(ana, 9, PHONE)), Standing::Unknown);
    assert_eq!(history.standing(&says(ben, 1, BENS)), Standing::Unknown);
    assert_eq!(history.standing(&says(ben, 2, PHONE)), Standing::Unknown);
    assert_eq!(
        history.standing(&says(crate::test_support::member(9), 1, PHONE)),
        Standing::Unknown
    );
}

/// Each stop names its kind and the slot that made it. A removed member's
/// pair gives it to a device that never registered too, as an old restore
/// code asks.
#[test]
fn a_stop_names_its_kind_and_slot() {
    let mut household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    let keys = household.replace_anas_keys(1, 5);
    let replaced = stopped(ComputerStopKind::MemberKeysReplaced { member: ana }, keys);
    assert_eq!(household.history.standing(&says(ana, 1, LAPTOP)), replaced);
    assert_eq!(household.history.standing(&says(ana, 1, DeviceId(9))), replaced);
    // The phone made the new pair, and its reply was lost: it says both.
    assert_eq!(household.history.standing(&says(ana, 5, PHONE)), Standing::Inside);

    let device = household.entry(1, ana, remove(BENS));
    let told = household.history.standing(&says(ben, 2, BENS));
    assert_eq!(told, stopped(ComputerStopKind::DeviceRemoved, device));
    assert_eq!(household.history.standing(&says(ben, 2, DeviceId(9))), Standing::Inside);
    let member = household.entry(1, ana, StoreChange::RemoveMember { member: ben });
    let told = household.history.standing(&says(ben, 2, DeviceId(9)));
    assert_eq!(told, stopped(ComputerStopKind::MemberRemoved, member));
    // What stopped the phone first is still what stopped it.
    let told = household.history.standing(&says(ben, 2, BENS));
    assert_eq!(told, stopped(ComputerStopKind::DeviceRemoved, device));
}

/// A device writes its own files and requests, and its member's admins or
/// devices end what a gone one left.
#[test]
fn a_device_changes_its_own_paths_and_what_a_gone_one_left() {
    use ObjectChange::{Create, Delete, Replace};
    let mut household = Household::new();
    let ana = household.ana;
    let file = |device| ObjectPath::file(STORE, device, ObjectId(uuid::Uuid::from_u128(4)));
    let request = |device| ObjectPath::join_request(STORE, device, invite(7));
    let may = |household: &Household, device, change, path: &ObjectPath| {
        household.history.device_changes(device, change, path, 3)
    };
    for path in [file(BENS), request(BENS)] {
        assert!(may(&household, BENS, Create, &path));
        assert!(may(&household, BENS, Delete, &path));
        for change in [Create, Delete, Replace] {
            assert!(!may(&household, PHONE, change, &path), "{change:?} {path:?}");
        }
    }
    let at = |number| ObjectPath::slot(STORE, slot(number).into());
    assert!(may(&household, BENS, Create, &at(9)));
    assert!(may(&household, BENS, Delete, &at(2)));
    assert!(!may(&household, BENS, Delete, &at(3)), "the floor keeps slot 3");
    assert!(!may(&household, BENS, Replace, &at(2)));
    assert!(may(&household, BENS, Replace, &ObjectPath::floor(STORE)));
    assert!(!may(&household, BENS, Delete, &ObjectPath::floor(STORE)));
    // A device that has yet to register claims its slot, and no more.
    assert!(may(&household, DeviceId(9), Create, &at(9)));
    assert!(!may(&household, DeviceId(9), Replace, &ObjectPath::floor(STORE)));

    assert!(!household.history.ends_uploads(PHONE, BENS));
    household.entry(1, ana, StoreChange::RemoveMember { member: household.ben });
    assert!(may(&household, PHONE, Delete, &file(BENS)));
    assert!(!may(&household, PHONE, Create, &file(BENS)));
    assert!(may(&household, PHONE, Delete, &request(BENS)));
    let gone = ObjectPath::device_gone(STORE, BENS);
    assert!(may(&household, PHONE, Create, &gone));
    assert!(!may(&household, PHONE, Delete, &gone), "the marker stays");
    assert!(household.history.ends_uploads(PHONE, BENS));
}

/// A code counts while the device that made it is in the store, whichever
/// of its member's pairs signed it.
#[test]
fn a_code_counts_until_its_maker_is_gone() {
    let key = computer();
    let access = MemberAccess::KeepingComputer { key };
    let mut household = Household::with_access(access.clone(), access);
    let (ana, ben) = (household.ana, household.ben);
    let made = |seed, member, device| {
        CodeStatement::sign(&keys_from_seed(seed), STORE, &key, member, device, invite(7), 200)
    };
    let laptops = made(1, ana, LAPTOP);
    assert_eq!(household.history.code_standing(&laptops), CodeStanding::Made);
    assert_eq!(household.history.code_standing(&made(2, ana, LAPTOP)), CodeStanding::Unknown);
    assert_eq!(household.history.code_standing(&made(2, ben, LAPTOP)), CodeStanding::Unknown);
    let bens = made(2, ben, BENS);
    household.replace_anas_keys(1, 5);
    // The laptop lacks the new pair, so it answers no request.
    assert_eq!(household.history.code_standing(&laptops), CodeStanding::MakerGone);
    let phones = made(1, ana, PHONE);
    assert_eq!(household.history.code_standing(&phones), CodeStanding::Made);
    assert_eq!(household.history.code_standing(&bens), CodeStanding::Made);
    household.entry(1, ana, remove(BENS));
    assert_eq!(household.history.code_standing(&bens), CodeStanding::MakerGone);
}

/// A phone that resets itself keeps its place through the new registration, and
/// so does one that two devices replaced, until each of them is gone
/// (`RelayAgreement.reset_keeps_place`, `stopped_is_out`).
#[test]
fn a_replaced_device_keeps_its_place_while_one_in_its_place_is_in() {
    let mut household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    let replaces = |device| StoreChange::AddDevice {
        name: "Ana's phone".into(),
        replaces: Some(device),
        keeps: None,
    };
    let keeps = |household: &Household, device| household.history.keeps_place(DeviceId(device));
    assert!(keeps(&household, 3));
    assert!(!keeps(&household, 9), "nobody registered it");
    household.entry(4, ana, replaces(LAPTOP));
    household.entry(5, ana, replaces(LAPTOP));
    household.entry(6, ana, replaces(DeviceId(4)));
    assert!(household.history.gone_for_good(LAPTOP).is_some() && keeps(&household, 3));
    household.entry(1, ana, remove(DeviceId(5)));
    assert!(keeps(&household, 3) && !keeps(&household, 5));
    household.entry(1, ana, remove(DeviceId(6)));
    assert!(!keeps(&household, 3) && !keeps(&household, 4));
    // A new registration in the place of a removed one brings it back.
    household.entry(7, ana, replaces(LAPTOP));
    assert!(keeps(&household, 3));
    household.entry(1, ana, StoreChange::RemoveMember { member: ben });
    assert!(!keeps(&household, 2));
}

/// The other devices of a member whose keys were replaced are out, and the one
/// that replaced them is in.
#[test]
fn replaced_member_keys_leave_the_other_devices_out() {
    let mut household = Household::new();
    household.replace_anas_keys(1, 5);
    assert!(household.history.keeps_place(PHONE) && !household.history.keeps_place(LAPTOP));
}
