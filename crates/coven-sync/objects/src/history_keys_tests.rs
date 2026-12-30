use super::*;
use crate::history::{Introduction, KeyCopy};
use crate::test_support::key;
use crate::test_support::member;
use crate::test_support::Projection;
use coven_crypto::{CircleKey, StoreKey};
use coven_database::{StoreCircle, StoreMember};
use coven_format::{
    admin::MemberRole,
    sealed_key::CopyBox,
    sealed_slot::{BoxPlace, SlotObjectPrefix},
};
use coven_foundation::id_source::{DeviceId, StoreId};
use coven_merge::slot;
use std::collections::BTreeSet;

/// What `member`'s admission recorded: no name, and a circle of the same id.
fn joined(member: MemberId) -> coven_database::Joined {
    coven_database::Joined { person: None, circle: CircleId(member.0) }
}

fn copy(history: &mut History, ring: &StoreKeyring, slot: u64, routing: KeyCopyPrefix) {
    let path = coven_format::path::ObjectPath::slot(
        StoreId(uuid::Uuid::from_u128(1)),
        std::num::NonZeroU64::new(slot).unwrap(),
    );
    let outer = key(90);
    let format = coven_format::FormatVersion::CURRENT;
    let context =
        SlotObjectPrefix::copy_context(format, outer, BoxPlace::KeyCopy, &routing).unwrap();
    let sealed = match routing.audience {
        Audience::Store => coven_crypto::seal_store_key(
            ring.store_key(routing.key).unwrap(),
            &routing.sealing,
            path.as_str(),
            &context,
        )
        .unwrap(),
        Audience::Circle(circle) => coven_crypto::seal_circle_key(
            ring.circle_key(circle, routing.key).unwrap(),
            &routing.sealing,
            path.as_str(),
            &context,
        )
        .unwrap(),
    };
    history.copies.push(KeyCopy {
        path,
        format,
        key: outer,
        place: BoxPlace::KeyCopy,
        copy: CopyBox { routing, sealed },
    });
}

/// Every key mask and prefix of one `mode`'s history, in one Lean process.
fn key_selection_matches_lean(mode: usize) {
    let circle = CircleId(uuid::Uuid::from_u128(1));
    let unused_circle = CircleId(uuid::Uuid::from_u128(2));
    let keys = [
        (Audience::Store, key(90)),
        (Audience::Store, key(10)),
        (Audience::Circle(circle), key(80)),
        (Audience::Circle(circle), key(20)),
    ];
    let ana = coven_format::test_utils::keys_from_seed(1).public_keys();
    let ben = coven_format::test_utils::keys_from_seed(2).public_keys();
    let replaced = coven_format::test_utils::keys_from_seed(3).public_keys();
    let candidate = coven_format::test_utils::keys_from_seed(4).public_keys();
    let mut material = StoreKeyring::new(StoreKey::from_bytes(key(90), [1; 32]));
    material.insert_store_key(StoreKey::from_bytes(key(10), [2; 32])).unwrap();
    material.insert_circle_key(CircleKey::from_bytes(circle, key(80), [3; 32])).unwrap();
    material.insert_circle_key(CircleKey::from_bytes(circle, key(20), [4; 32])).unwrap();
    material.insert_store_key(StoreKey::from_bytes(key(30), [5; 32])).unwrap();
    let mut cases = Vec::new();
    {
        let mut history = History::default();
        for (id, public) in [(member(1), ana), (member(2), ben)] {
            history.state.members.insert(
                id,
                StoreMember {
                    keys: public,
                    keys_by: DeviceId(1),
                    access: Some(coven_sync_base::test_support::access("fixture")),
                    role: MemberRole::Member,
                    removed: id == member(2) && matches!(mode, 1 | 4),
                    joined: joined(id),
                },
            );
        }
        if mode == 2 {
            history.state.members.get_mut(&member(2)).unwrap().keys = replaced;
        }
        history.state.circles.insert(
            circle,
            StoreCircle {
                name: "Circle".into(),
                members: if mode == 5 {
                    BTreeSet::from([member(1)])
                } else {
                    BTreeSet::from([member(1), member(2)])
                },
                base: 0,
            },
        );
        history.state.circles.insert(
            unused_circle,
            StoreCircle { name: "No introduction".into(), members: BTreeSet::new(), base: 0 },
        );
        for (index, (audience, id)) in keys.iter().enumerate() {
            history.introductions.push(Introduction {
                slot: slot(if index == 0 { 1 } else { 2 * index as u64 + 2 }),
                audience: audience.clone(),
                key: *id,
                hash: coven_sync_base::write_seal::held(&material, audience, *id)
                    .map(|held| held.hash())
                    .unwrap(),
            });
            let recipient = if mode == 3 && index % 2 == 1 {
                member(3)
            } else if mode == 4 || index % 2 == 1 {
                member(2)
            } else {
                member(1)
            };
            copy(
                &mut history,
                &material,
                if index == 0 { 2 } else { 2 * index as u64 + 1 },
                KeyCopyPrefix {
                    audience: audience.clone(),
                    key: *id,
                    member: recipient,
                    sealing: if recipient == member(1) {
                        ana.sealing
                    } else if recipient == member(3) {
                        candidate.sealing
                    } else {
                        ben.sealing
                    },
                },
            );
        }
        copy(
            &mut history,
            &material,
            9,
            KeyCopyPrefix {
                audience: Audience::Store,
                key: key(30),
                member: member(1),
                sealing: ana.sealing,
            },
        );
        let duplicate = history.copies[1].route().clone();
        copy(&mut history, &material, 10, duplicate);
        if matches!(mode, 6 | 7) {
            let mut repeated = history.introductions[0].clone();
            repeated.slot = slot(11);
            if mode == 7 {
                repeated.hash = [99; 32];
            }
            history.introductions.push(repeated);
        }
        let through = if matches!(mode, 6 | 7) { 11 } else { 10 };
        for mask in 0..16 {
            // An unrelated tentative store key allows an empty accepted custody set.
            let mut ring = StoreKeyring::new(material.store_key(key(30)).unwrap().clone());
            for (index, (audience, id)) in keys.iter().enumerate() {
                if mask & (1 << index) != 0 {
                    match audience {
                        Audience::Store => ring
                            .insert_store_key(if mode == 8 && index == 1 {
                                StoreKey::from_bytes(*id, [99; 32])
                            } else {
                                material.store_key(*id).unwrap().clone()
                            })
                            .unwrap(),
                        Audience::Circle(c) => ring
                            .insert_circle_key(material.circle_key(*c, *id).unwrap().clone())
                            .unwrap(),
                    }
                }
            }
            let projection = Projection::new(&history, &ring);
            for writer in [member(1), member(2)] {
                let input = projection.input(&history, &ring, writer, through);
                cases.push(coven_sync_base::test_support::LeanCase {
                    actual: projection.result(&history, &ring, writer),
                    label: format!("mode {mode}, mask {mask}, writer {writer}"),
                    input,
                });
            }
        }
        // Copy-before-introduction and creation-before-copy prefixes, including
        // unaccepted custody and conflicting commitments, use the same selector.
        for end in 0..=through {
            let mut prefix = history.clone();
            prefix.introductions.retain(|i| i.slot.get() <= end);
            prefix.copies.retain(|c| c.path.slot_number().unwrap().get() <= end);
            let projection = Projection::new(&history, &material);
            let input = projection.input(&prefix, &material, member(1), end);
            cases.push(coven_sync_base::test_support::LeanCase {
                actual: projection.result(&prefix, &material, member(1)),
                label: format!("mode {mode}, prefix {end}"),
                input,
            });
        }
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

coven_sync_base::lean_test_cases! {
    sequence_key_selection_0_matches_lean(0) => key_selection_matches_lean;
    sequence_key_selection_1_matches_lean(1) => key_selection_matches_lean;
    sequence_key_selection_2_matches_lean(2) => key_selection_matches_lean;
    sequence_key_selection_3_matches_lean(3) => key_selection_matches_lean;
    sequence_key_selection_4_matches_lean(4) => key_selection_matches_lean;
    sequence_key_selection_5_matches_lean(5) => key_selection_matches_lean;
    sequence_key_selection_6_matches_lean(6) => key_selection_matches_lean;
    sequence_key_selection_7_matches_lean(7) => key_selection_matches_lean;
    sequence_key_selection_8_matches_lean(8) => key_selection_matches_lean;
}

/// A key's holders are the other current members with a copy of it sealed to
/// their current sealing key: a copy sealed to a pair the member has replaced
/// holds nothing, nor does a removed member's, and a member that left the
/// key's audience still holds it. Each holder lists its active devices (§12.1).
#[test]
fn key_holders_are_the_current_members_with_a_copy_for_their_current_pair() {
    let circle = CircleId(uuid::Uuid::from_u128(1));
    let gifts = Audience::Circle(circle);
    let pairs: Vec<_> =
        (1..=6).map(|seed| coven_format::test_utils::keys_from_seed(seed).public_keys()).collect();
    let retired = coven_format::test_utils::keys_from_seed(7).public_keys();
    let mut material = StoreKeyring::new(StoreKey::from_bytes(key(90), [1; 32]));
    material.insert_circle_key(CircleKey::from_bytes(circle, key(20), [4; 32])).unwrap();
    let mut history = History::default();
    for (index, public) in pairs.iter().enumerate() {
        let id = member(index as u128 + 1);
        history.state.members.insert(
            id,
            StoreMember {
                keys: *public,
                keys_by: DeviceId(1),
                access: Some(coven_sync_base::test_support::access("fixture")),
                role: MemberRole::Member,
                // Member 6 was removed.
                removed: index == 5,
                joined: joined(id),
            },
        );
    }
    // Ana (1) asks, Ben (2) and Dan (4) read Gifts; Carol (3) left it; Erin (5)
    // holds only a copy sealed to the pair she replaced.
    history.state.circles.insert(
        circle,
        StoreCircle {
            name: "Gifts".into(),
            members: BTreeSet::from([member(1), member(2), member(4)]),
            base: 0,
        },
    );
    history.state.members.get_mut(&member(5)).unwrap().keys = pairs[4];
    let device = |id: u64, owner: u128, name: &str, state| {
        (
            DeviceId(id),
            coven_database::StoreDevice { member: member(owner), name: name.into(), state },
        )
    };
    use coven_database::DeviceState::{Active, Removed};
    history.state.devices.extend([
        device(1, 1, "Ana's phone", Active),
        device(2, 2, "Ben's phone", Active),
        device(3, 2, "Ben's laptop", Active),
        device(4, 2, "Ben's old phone", Removed),
        device(5, 3, "Carol's phone", Active),
    ]);
    let sealed_to = |member: MemberId, sealing| KeyCopyPrefix {
        audience: gifts.clone(),
        key: key(20),
        member,
        sealing,
    };
    copy(&mut history, &material, 2, sealed_to(member(2), pairs[1].sealing));
    copy(&mut history, &material, 3, sealed_to(member(3), pairs[2].sealing));
    copy(&mut history, &material, 4, sealed_to(member(5), retired.sealing));
    copy(&mut history, &material, 5, sealed_to(member(6), pairs[5].sealing));
    copy(&mut history, &material, 6, sealed_to(member(1), pairs[0].sealing));

    let holders = history.key_holders(&gifts, key(20), member(1));
    let named = |holder: &KeyHolder| {
        (
            holder.member,
            holder.reads_audience,
            holder.devices.iter().map(|device| device.name.clone()).collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        holders.iter().map(named).collect::<Vec<_>>(),
        [
            (member(2), true, vec!["Ben's phone".to_string(), "Ben's laptop".to_string()]),
            (member(3), false, vec!["Carol's phone".to_string()]),
        ]
    );
    // The asker is never its own holder, and a key nobody holds has none.
    assert!(history.key_holders(&gifts, key(21), member(1)).is_empty());
    assert_eq!(
        history
            .key_holders(&gifts, key(20), member(2))
            .iter()
            .map(|h| h.member)
            .collect::<Vec<_>>(),
        [member(1), member(3)]
    );
}

/// A copy of the newest store key to Ben lands in a slot after his removal,
/// whoever sent it. On Ana's next read that key is exposed, so her new data
/// goes to the older key no copy reached him with (§12.2).
#[test]
fn a_late_copy_to_a_removed_member_exposes_its_key_on_the_next_read() {
    let ana = coven_format::test_utils::keys_from_seed(1).public_keys();
    let ben = coven_format::test_utils::keys_from_seed(2).public_keys();
    let mut material = StoreKeyring::new(StoreKey::from_bytes(key(90), [1; 32]));
    material.insert_store_key(StoreKey::from_bytes(key(10), [2; 32])).unwrap();
    let mut history = History::default();
    for (id, public, removed) in [(member(1), ana, false), (member(2), ben, true)] {
        history.state.members.insert(
            id,
            StoreMember {
                keys: public,
                keys_by: DeviceId(1),
                access: Some(coven_sync_base::test_support::access("fixture")),
                role: MemberRole::Member,
                removed,
                joined: joined(id),
            },
        );
    }
    let to_ana = |id| KeyCopyPrefix {
        audience: Audience::Store,
        key: id,
        member: member(1),
        sealing: ana.sealing,
    };
    for (number, id) in [(1, key(90)), (3, key(10))] {
        history.introductions.push(Introduction {
            slot: slot(number + 1),
            audience: Audience::Store,
            key: id,
            hash: material.store_key(id).unwrap().hash(),
        });
        copy(&mut history, &material, number, to_ana(id));
    }
    let sending =
        |history: &History| history.sending_key(&material, member(1), &Audience::Store).unwrap();
    assert!(!history.exposed(&Audience::Store, key(10)));
    assert_eq!(sending(&history), key(10));

    copy(
        &mut history,
        &material,
        7,
        KeyCopyPrefix {
            audience: Audience::Store,
            key: key(10),
            member: member(2),
            sealing: ben.sealing,
        },
    );
    assert!(history.exposed(&Audience::Store, key(10)));
    assert!(!history.exposed(&Audience::Store, key(90)));
    assert_eq!(sending(&history), key(90));
}
