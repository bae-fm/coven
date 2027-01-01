use super::*;
use crate::test_support::account;
use crate::test_support::invite;
use crate::test_support::key;
use crate::test_support::member;
use crate::test_support::share;
use crate::test_support::Household;
use coven_format::admin::MemberRole;
use coven_format::sequence::SnapshotContent;
use coven_format::test_utils::announced;
use coven_merge::slot;

/// A device's removal, or its member's, stops it for good; so does a reset
/// registering another installation in its place. The other devices go on
/// (§14.1).
#[test]
fn removal_and_replacement_stop_a_device_for_good() {
    let mut removed = Household::new();
    let ben = removed.ben;
    let at = removed.entry(2, ben, StoreChange::RemoveDevice { device: DeviceId(3) });
    assert_eq!(
        removed.history.gone_for_good(DeviceId(3)),
        Some((at, DeviceStop::Removed(coven_database::Removal::Device)))
    );
    assert_eq!(removed.history.gone_for_good(DeviceId(1)), None);
    assert_eq!(removed.history.gone_for_good(DeviceId(2)), None);

    let mut left = Household::new();
    let (ana, ben) = (left.ana, left.ben);
    let at = left.entry(2, ben, StoreChange::RemoveMember { member: ana });
    for device in [DeviceId(1), DeviceId(3)] {
        assert_eq!(
            left.history.gone_for_good(device),
            Some((at, DeviceStop::Removed(coven_database::Removal::Member)))
        );
    }
    assert_eq!(left.history.gone_for_good(DeviceId(2)), None);

    let mut reset = Household::new();
    let at = reset.entry(
        4,
        ana,
        StoreChange::AddDevice {
            name: "Ana's phone".into(),
            replaces: Some(DeviceId(1)),
            keeps: None,
        },
    );
    assert_eq!(reset.history.gone_for_good(DeviceId(1)), Some((at, DeviceStop::Replaced)));
    assert_eq!(reset.history.gone_for_good(DeviceId(4)), None);
    // A device history never added isn't gone: there is nothing of it to end.
    assert_eq!(reset.history.gone_for_good(DeviceId(9)), None);
}

/// Ana's phone replaces her keys: it holds the new pair, so it goes on, and
/// her laptop, added before and holding only the old pair, is gone for good.
/// A device added after the replacement registered with the new pair, so the
/// replacement doesn't stop it (§12.3, §14.1).
#[test]
fn a_member_key_replacement_stops_only_her_other_devices_added_before_it() {
    let mut household = Household::new();
    let ana = household.ana;
    let at = household.replace_anas_keys(1, 5);
    assert_eq!(household.history.gone_for_good(DeviceId(1)), None);
    assert_eq!(
        household.history.gone_for_good(DeviceId(3)),
        Some((at, DeviceStop::MemberKeysReplaced))
    );
    assert_eq!(household.history.gone_for_good(DeviceId(2)), None);
    household.entry(1, ana, StoreChange::RemoveDevice { device: DeviceId(3) });
    household.entry(
        5,
        ana,
        StoreChange::AddDevice { name: "Ana's tablet".into(), replaces: None, keeps: None },
    );
    // The first entry that stopped the laptop is what stopped it.
    assert_eq!(
        household.history.gone_for_good(DeviceId(3)),
        Some((at, DeviceStop::MemberKeysReplaced))
    );
    assert_eq!(household.history.gone_for_good(DeviceId(5)), None);
}

/// Ana's phone recovers Ben on a new phone, device 6: the admission rebinds
/// his pair, records his new S3 key and registers the phone, so his old
/// phone, added before and holding only the old pair, is gone for good, and
/// the new one isn't (§13.2, §14.1, §14.3).
#[test]
fn a_recovery_stops_the_members_earlier_devices_but_not_the_one_it_registers() {
    let mut household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    let expected = household.history.state.members[&ben].keys;
    let keys = coven_format::test_utils::keys_from_seed(6).public_keys();
    let new_key = coven_sync_base::test_support::access("ben-new");
    let recovery = StoreChange::RecoverMember {
        member: ben,
        expected,
        keys,
        access: Some(new_key.clone()),
        device: DeviceId(6),
        device_name: "Ben's new phone".into(),
        circle: coven_sync_base::test_support::effects::circle(6),
    };
    // Access of the other kind than creation's is refused, as set-access's is.
    let mut by_account = recovery.clone();
    if let StoreChange::RecoverMember { access, .. } = &mut by_account {
        *access = Some(account("ben@example.org"));
    }
    assert_eq!(household.check(1, ana, by_account).err(), Some(OperationRejection::NotAllowed));
    let at = household.entry(1, ana, recovery.clone());
    assert_eq!(
        household.history.gone_for_good(DeviceId(2)),
        Some((at, DeviceStop::MemberKeysReplaced))
    );
    assert_eq!(household.history.gone_for_good(DeviceId(6)), None);
    assert_eq!(household.history.state.devices[&DeviceId(6)].member, ben);
    assert_eq!(household.history.state.members[&ben].keys, keys);
    assert_eq!(household.history.state.members[&ben].access, Some(new_key));
    // Repeating it is already done; another device or an old pair isn't.
    assert!(household.check(1, ana, recovery.clone()).unwrap().is_none());
    let StoreChange::RecoverMember { member, keys, .. } = recovery else { unreachable!() };
    assert_eq!(
        household
            .check(
                1,
                ana,
                StoreChange::RecoverMember {
                    member,
                    expected,
                    keys: coven_format::test_utils::keys_from_seed(7).public_keys(),
                    access: None,
                    device: DeviceId(7),
                    device_name: "Ben's other phone".into(),
                    circle: coven_sync_base::test_support::effects::circle(7),
                },
            )
            .err(),
        Some(OperationRejection::MemberKeysChanged(ben))
    );
    assert_eq!(
        household
            .check(
                1,
                ana,
                StoreChange::RecoverMember {
                    member,
                    expected: keys,
                    keys: coven_format::test_utils::keys_from_seed(7).public_keys(),
                    access: None,
                    device: DeviceId(3),
                    device_name: "Ana's laptop".into(),
                    circle: coven_sync_base::test_support::effects::circle(7),
                },
            )
            .err(),
        Some(OperationRejection::TargetGone(coven_database::EntryTarget::Device(DeviceId(3))))
    );
}

/// Ana's account holds Household. Moving her access to another account
/// would leave the folder in an account no member reaches storage through,
/// and nobody could share it or take sharing back, so it is refused; her
/// own account spelled another way changes nothing. Ben moves his own
/// access freely (§14.2, §20.9, format.md D6).
#[test]
fn the_owner_cannot_move_her_access_off_the_account_that_holds_the_store() {
    let household = Household::shared();
    let (ana, ben) = (household.ana, household.ben);
    let set = |member, email| StoreChange::SetAccess { member, access: account(email) };
    for device in [1, 3] {
        assert_eq!(
            household.check(device, ana, set(ana, "ana@work.example")).err(),
            Some(OperationRejection::StoreOwner)
        );
    }
    assert!(household.check(1, ana, set(ana, " ANA@example.org")).unwrap().is_none());
    assert!(household.check(2, ben, set(ben, "ben@work.example")).unwrap().is_some());
}

/// On S3 no account holds the store: Ana, who made it, replaces her key as
/// any member does (§14.3).
#[test]
fn an_s3_store_creator_replaces_her_key() {
    let household = Household::new();
    let ana = household.ana;
    let change = StoreChange::SetAccess {
        member: ana,
        access: coven_sync_base::test_support::access("ana-2"),
    };
    assert!(household.check(1, ana, change).unwrap().is_some());
}

/// Every member reaches a store the way its creation does: from a provider
/// account where an account holds it, with an S3 key on S3. An entry giving
/// a member the other kind of access is refused. Without the rule, an admin
/// recorded with an S3 key on Household's Dropbox folder would count as the
/// store's owner (§10.3, format.md D6).
#[test]
fn a_member_reaches_the_store_with_the_access_kind_it_was_created_with() {
    let carol = member(3);
    let add = |access| StoreChange::AdmitMember {
        member: carol,
        keys: coven_format::test_utils::keys_from_seed(3).public_keys(),
        role: MemberRole::Admin,
        access,
        device: DeviceId(4),
        device_name: "Carol's phone".into(),
        person: "Person".into(),
        circle: coven_sync_base::test_support::effects::circle(3),
    };
    let s3 = coven_sync_base::test_support::access;
    let shared = Household::shared();
    let (ana, ben) = (shared.ana, shared.ben);
    for (device, author, change) in [
        (1, ana, add(s3("carol"))),
        (2, ben, StoreChange::SetAccess { member: ben, access: s3("ben") }),
    ] {
        assert_eq!(
            shared.check(device, author, change.clone()).err(),
            Some(OperationRejection::NotAllowed),
            "{change:?}"
        );
    }
    let household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    for (device, author, change) in [
        (1, ana, add(account("carol@example.org"))),
        (1, ana, StoreChange::SetAccess { member: ana, access: account("ana@example.org") }),
        (2, ben, StoreChange::SetAccess { member: ben, access: account("ben@example.org") }),
    ] {
        assert_eq!(
            household.check(device, author, change.clone()).err(),
            Some(OperationRejection::NotAllowed),
            "{change:?}"
        );
    }
    assert!(shared.check(1, shared.ana, add(account("carol@example.org"))).unwrap().is_some());
    assert!(household.check(1, household.ana, add(s3("carol"))).unwrap().is_some());
}

/// Set-access changes its author's own access, or, for an admin, another
/// member's S3 key; and the member it names must be active (format.md D6).
#[test]
fn set_access_names_an_active_member_and_only_an_admin_sets_anothers_key() {
    let mut household = Household::new();
    let (ana, ben, carol) = (household.ana, household.ben, member(3));
    let key = |name: &str| coven_sync_base::test_support::access(name);
    household.entry(
        1,
        ana,
        StoreChange::AdmitMember {
            member: carol,
            keys: coven_format::test_utils::keys_from_seed(3).public_keys(),
            role: MemberRole::Member,
            access: key("carol"),
            device: DeviceId(4),
            device_name: "Carol's phone".into(),
            person: "Person".into(),
            circle: coven_sync_base::test_support::effects::circle(3),
        },
    );
    let set = |member, name: &str| StoreChange::SetAccess { member, access: key(name) };

    // An admin sets another member's key; a member sets her own.
    assert!(household.check(1, ana, set(carol, "carol-2")).unwrap().is_some());
    assert!(household.check(4, carol, set(carol, "carol-2")).unwrap().is_some());
    // A member who is not an admin cannot set another's.
    for target in [ana, ben] {
        assert_eq!(
            household.check(4, carol, set(target, "taken")).err(),
            Some(OperationRejection::NotAllowed)
        );
    }
    // A member who left cannot be named.
    household.entry(1, ana, StoreChange::RemoveMember { member: carol });
    assert_eq!(
        household.check(1, ana, set(carol, "carol-3")).err(),
        Some(OperationRejection::TargetGone(coven_database::EntryTarget::Member(carol)))
    );
}

/// A rotation introduces a key for an audience and nothing else: the store's
/// members and devices and the circle's members stay as they were (format.md
/// D6).
#[test]
fn a_rotation_changes_no_membership() {
    let mut household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    let gifts = CircleId(uuid::Uuid::from_u128(7));
    household.entry(
        1,
        ana,
        StoreChange::CreateCircle {
            circle: gifts,
            name: "Gifts".into(),
            breaking_version: 0,
            key: key(91),
            key_hash: [2; 32],
        },
    );
    household.entry(1, ana, StoreChange::AddCircleMember { circle: gifts, member: ben });
    for (n, audience) in [Audience::Store, Audience::Circle(gifts)].into_iter().enumerate() {
        let before = household.history.state.clone();
        household.entry(
            1,
            ana,
            StoreChange::RotateKey { audience, key: key(100 + n as u128), key_hash: [3; 32] },
        );
        let after = &household.history.state;
        assert_eq!(after.members, before.members);
        assert_eq!(after.devices, before.devices);
        assert_eq!(after.circles[&gifts].members, before.circles[&gifts].members);
    }
}

/// Ana's phone shares Household with Carol for an invite, and her laptop
/// for another. The account stays meant to be shared while either share is
/// open: the phone's ends when Ben removes the phone, the laptop's when the
/// laptop ends it. Accounts compare without case (§13.2, §14.2).
#[test]
fn an_invite_share_counts_until_it_ends_or_its_device_is_gone_for_good() {
    let mut household = Household::shared();
    let (ana, ben) = (household.ana, household.ben);
    assert!(!household.history.account_intended("carol@example.org"));
    household.entry(1, ana, share(1, "Carol@example.org"));
    assert!(household.history.account_intended("carol@example.org"));
    household.entry(3, ana, share(2, "carol@example.org"));
    household.entry(2, ben, StoreChange::RemoveDevice { device: DeviceId(1) });
    assert!(household.history.account_intended("carol@example.org"));
    household.entry(3, ana, StoreChange::EndInviteShare { invite: invite(2) });
    assert!(!household.history.account_intended("carol@example.org"));
}

/// Only a device of the member whose account holds the store records a
/// share, once for each invite, and only that device ends it. Recording it
/// again, or ending it again, changes nothing (§13.2, format.md D6).
#[test]
fn only_the_owners_device_records_an_invite_share_and_only_it_ends_it() {
    let mut household = Household::shared();
    let (ana, ben) = (household.ana, household.ben);
    // Ben is an admin, but his account doesn't hold the store.
    assert_eq!(
        household.check(2, ben, share(1, "carol@example.org")).err(),
        Some(OperationRejection::NotAllowed)
    );
    household.entry(1, ana, share(1, "carol@example.org"));
    assert!(household.check(1, ana, share(1, "CAROL@example.org")).unwrap().is_none());
    for (device, change) in [
        (3, share(1, "carol@example.org")),
        (1, share(1, "dan@example.org")),
        (3, StoreChange::EndInviteShare { invite: invite(1) }),
        (1, StoreChange::EndInviteShare { invite: invite(9) }),
    ] {
        assert_eq!(
            household.check(device, ana, change.clone()).err(),
            Some(OperationRejection::NotAllowed),
            "{change:?}"
        );
    }
    household.entry(1, ana, StoreChange::EndInviteShare { invite: invite(1) });
    assert!(household
        .check(1, ana, StoreChange::EndInviteShare { invite: invite(1) })
        .unwrap()
        .is_none());
    // An ended invite's id is never shared again.
    assert_eq!(
        household.check(1, ana, share(1, "carol@example.org")).err(),
        Some(OperationRejection::NotAllowed)
    );
}

/// On S3 nothing is shared with accounts, so no invite records a share
/// (§14.3).
#[test]
fn an_s3_store_records_no_invite_share() {
    let household = Household::new();
    let ana = household.ana;
    assert_eq!(
        household.check(1, ana, share(1, "carol@example.org")).err(),
        Some(OperationRejection::NotAllowed)
    );
}

/// An admin entry is signed with its member's key as of the state before its
/// slot: the key an earlier replacement retired verifies nothing from the
/// slot on (§10.2).
#[test]
fn an_admin_entry_is_signed_with_its_members_key_as_of_the_state_before_its_slot() {
    let mut household = Household::new();
    let ana = household.ana;
    let signer = |household: &Household, after| {
        let header = SlotHeader { device: DeviceId(1), claim: after + 1, author: ana, after };
        household.history.signer(&header, None).unwrap()
    };
    let original = coven_format::test_utils::keys_from_seed(1).public_keys().signing;
    let replacement = coven_format::test_utils::keys_from_seed(5).public_keys().signing;
    assert_eq!(signer(&household, household.slots), original);

    let at = household.replace_anas_keys(1, 5);
    assert_eq!(signer(&household, at.get() - 1), original);
    assert_eq!(signer(&household, at.get()), replacement);
    assert_ne!(signer(&household, at.get()), original);
}

/// An admin entry's device is active, or is the fresh device the entry
/// registers: a removed device of an active member authors nothing, and a
/// device already in the state can't register again (§10.2).
#[test]
fn an_admin_entry_needs_an_active_authoring_device() {
    let mut household = Household::new();
    let ana = household.ana;
    household.entry(1, ana, StoreChange::RemoveDevice { device: DeviceId(3) });
    let rename = || StoreChange::RenameStore { name: "Renamed".into() };

    assert_eq!(household.check(3, ana, rename()).err(), Some(OperationRejection::NotAllowed));
    assert!(household.check(1, ana, rename()).unwrap().is_some());

    let register =
        || StoreChange::AddDevice { name: "Ana's tablet".into(), replaces: None, keeps: None };
    assert!(household.check(9, ana, register()).unwrap().is_some());
    assert_eq!(
        household.check(3, ana, register()).err(),
        Some(OperationRejection::TargetGone(coven_database::EntryTarget::Device(DeviceId(3))))
    );
}

/// Ana announces a raise of Gifts and a reset of it, and Ben deletes Gifts
/// before either entry lands. Every device reads those entries after the
/// deletion and refuses them as aimed at a gone target, so they change
/// nothing; each consumes its slot as any refused entry does (§10.4,
/// §15.9).
#[test]
fn a_raise_or_reset_of_a_deleted_circle_finds_its_target_gone() {
    let mut household = Household::new();
    let (ana, ben) = (household.ana, household.ben);
    let gifts = CircleId(uuid::Uuid::from_u128(40));
    household.entry(
        1,
        ana,
        StoreChange::CreateCircle {
            circle: gifts,
            name: "Gifts".into(),
            breaking_version: 0,
            key: key(91),
            key_hash: [2; 32],
        },
    );
    household.entry(1, ana, StoreChange::AddCircleMember { circle: gifts, member: ben });
    let mut announce = |purpose| {
        household.slots += 1;
        let slot = slot(household.slots);
        household.history.announcements.insert(
            slot,
            announced(
                coven_format::admin::SnapshotFileId {
                    audience: Audience::Circle(gifts),
                    device: DeviceId(1),
                    number: slot.get(),
                },
                slot.get() - 1,
                purpose,
            ),
        );
        slot
    };
    let raise = announce(coven_format::sequence::Purpose::Raise(2));
    let reset = announce(coven_format::sequence::Purpose::Reset);
    household.entry(2, ben, StoreChange::DeleteCircle { circle: gifts });
    for change in [
        StoreChange::RaiseSchema { version: 2, announcement: raise },
        StoreChange::Reset { announcement: reset },
    ] {
        assert_eq!(
            household.check(1, ana, change.clone()).err(),
            Some(OperationRejection::TargetGone(coven_database::EntryTarget::Circle(gifts))),
            "{change:?}"
        );
    }
}

/// One snapshot id announced twice: the statement of the announcement an
/// applied raise names is the one that counts (format D7.5).
#[test]
fn the_applied_raises_announcement_of_a_snapshot_counts() {
    let mut history = History::default();
    let snapshot = coven_format::admin::SnapshotFileId {
        audience: Audience::Store,
        device: DeviceId(1),
        number: 1,
    };
    for (at, root) in [(4, 1), (5, 2)] {
        let mut raise = announced(snapshot.clone(), 3, Purpose::Raise(2));
        let SnapshotContent::Raise { attests, .. } = &mut raise.content else { unreachable!() };
        *attests = Some([root; 32]);
        history.announcements.insert(slot(at), raise);
    }
    let root = |history: &History| {
        let raise = history.attesting_raise(&snapshot).unwrap().unwrap();
        (raise.root[0], raise.applied)
    };
    assert_eq!(root(&history), (1, false));
    history.activated.insert(slot(5));
    assert_eq!(root(&history), (2, true));
}

#[test]
fn a_floor_keeps_the_schema_and_reset_selected_at_its_own_prefix() {
    let mut history = History::default();
    let id = |number| coven_format::admin::SnapshotFileId {
        audience: Audience::Store,
        device: DeviceId(1),
        number,
    };
    let ordinary = announced(id(1), 10, Purpose::Ordinary);
    let prepared = announced(id(2), 12, Purpose::Reset);
    history.boundaries.push(coven_database::BoundaryCoverage {
        boundary: coven_database::Boundary::Reset { entry: slot(15), snapshot: id(2) },
        included: 12,
    });
    assert!(history.usable_at(&ordinary, 11));
    assert!(!history.usable_at(&prepared, 11));
    assert!(!history.usable_at(&ordinary, 15));
    assert!(history.usable_at(&prepared, 15));
}

#[path = "history_tests/announcements.rs"]
mod announcements;

/// Household kept on Ana's computer, which has `keys`: device 1 set up
/// storage there.
fn kept(keys: &coven_crypto::ComputerKeys) -> Household {
    let access = coven_format::MemberAccess::KeepingComputer { key: keys.public() };
    Household::with_access(access.clone(), access)
}

fn registering(
    keys: &coven_crypto::ComputerKeys,
    device: DeviceId,
    replaces: Option<DeviceId>,
) -> StoreChange {
    let store = coven_foundation::id_source::StoreId(uuid::Uuid::from_u128(1));
    StoreChange::AddDevice {
        name: "Ana's Mac".into(),
        replaces,
        keeps: Some(coven_crypto::KeeperProof::sign(keys, store, device)),
    }
}

/// Nobody removes the computer that keeps the store, or Ana, whose device it
/// is: either would end the storage of each member (§10.1). Ana's other
/// laptop and Ben can be removed.
#[test]
fn the_keeping_computer_and_its_member_cannot_be_removed() {
    let household = kept(&coven_crypto::ComputerKeys::generate().unwrap());
    let (ana, ben) = (household.ana, household.ben);
    assert_eq!(household.history.state.keeper, Some(DeviceId(1)));
    for (device, author) in [(1, ana), (2, ben), (3, ana)] {
        for change in [
            StoreChange::RemoveDevice { device: DeviceId(1) },
            StoreChange::RemoveMember { member: ana },
        ] {
            assert_eq!(
                household.check(device, author, change).err(),
                Some(OperationRejection::KeepsStore)
            );
        }
    }
    let laptop = StoreChange::RemoveDevice { device: DeviceId(3) };
    assert!(household.check(1, ana, laptop).unwrap().is_some());
    assert!(household.check(1, ana, StoreChange::RemoveMember { member: ben }).unwrap().is_some());
}

/// The computer comes back with a new device id and its private key's proof:
/// the new id keeps the store, and the old one can be removed (§10.1).
#[test]
fn a_registration_on_the_keeping_computer_moves_the_keeping_device() {
    for replaces in [None, Some(DeviceId(1))] {
        let keys = coven_crypto::ComputerKeys::generate().unwrap();
        let mut household = kept(&keys);
        let ana = household.ana;
        household.entry(9, ana, registering(&keys, DeviceId(9), replaces));
        household.entry(2, household.ben, StoreChange::RenameStore { name: "Family".into() });
        assert_eq!(household.history.state.keeper, Some(DeviceId(9)));
        let remove = |device| StoreChange::RemoveDevice { device: DeviceId(device) };
        assert_eq!(household.check(9, ana, remove(9)).err(), Some(OperationRejection::KeepsStore));
        assert!(household.check(9, ana, remove(1)).unwrap().is_some());
    }
}

/// A phone that names the keeping computer as the device it replaces, or that
/// sends another device's proof, takes nobody's place (§10.1).
#[test]
fn the_keeping_device_is_replaced_with_its_proof_alone() {
    let keys = coven_crypto::ComputerKeys::generate().unwrap();
    let household = kept(&keys);
    let ana = household.ana;
    let another = coven_crypto::ComputerKeys::generate().unwrap();
    for refused in [
        StoreChange::AddDevice { name: "Phone".into(), replaces: Some(DeviceId(1)), keeps: None },
        registering(&keys, DeviceId(8), None),
        registering(&another, DeviceId(9), None),
    ] {
        assert_eq!(household.check(9, ana, refused).err(), Some(OperationRejection::NotAllowed));
    }
    // A store on a provider has no computer that keeps it.
    let shared = Household::shared();
    assert_eq!(shared.history.state.keeper, None);
    let proof = registering(&keys, DeviceId(9), None);
    assert_eq!(shared.check(9, shared.ana, proof).err(), Some(OperationRejection::NotAllowed));
    let device = StoreChange::RemoveDevice { device: DeviceId(1) };
    assert!(shared.check(2, shared.ben, device).unwrap().is_some());
}
