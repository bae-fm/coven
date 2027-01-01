use super::*;
use crate::{encode_frame, test_utils, Object};
use coven_merge::slot;

// The admin frame begins directly with its change tag.
const HEADER: usize = 7;

#[test]
fn device_registration_decodes_optional_replacement() {
    for (replaces, payload) in [None, Some(DeviceId(3))]
        .into_iter()
        .zip([&b"\x04\0\0\0\x01D\0\0"[..], &b"\x04\0\0\0\x01D\x01\0\0\0\0\0\0\0\x03\0"[..]])
    {
        let mut bytes = Object::Admin(test_utils::creation_change()).encode().unwrap();
        bytes.truncate(HEADER);
        bytes.extend_from_slice(payload);
        set_length(&mut bytes);
        let expected = frame(StoreChange::AddDevice { name: "D".into(), replaces, keeps: None });
        let decoded = Object::decode(&bytes).expect("D6 registration names an optional old id");
        assert_eq!(decoded, expected);
        assert_eq!(expected.encode().unwrap(), bytes);
    }
}

/// The computer that keeps the store registers with its key's proof, which
/// follows the optional old id.
#[test]
fn device_registration_carries_the_keeper_proof() {
    let store = coven_foundation::id_source::StoreId(uuid::Uuid::from_u128(1));
    let computer = coven_crypto::ComputerKeys::generate().unwrap();
    let proof = KeeperProof::sign(&computer, store, DeviceId(3));
    let object = frame(StoreChange::AddDevice {
        name: "D".into(),
        replaces: None,
        keeps: Some(proof.clone()),
    });
    let bytes = object.encode().unwrap();
    assert_eq!(bytes[HEADER..HEADER + 8], *b"\x04\0\0\0\x01D\0\x01");
    assert_eq!(bytes[HEADER + 8..], *proof.as_bytes());
    assert_eq!(Object::decode(&bytes).unwrap(), object);
}

#[test]
fn device_registration_preserves_full_ids_and_checks_names() {
    for replaces in [None, Some(DeviceId(0)), Some(DeviceId(u64::MAX))] {
        for (name, valid) in [
            ("Phone", true),
            ("电话", true),
            (&"x".repeat(1024), true),
            ("", false),
            ("bad\0name", false),
            (&"x".repeat(1025), false),
        ] {
            let entry = StoreChange::AddDevice { name: name.into(), replaces, keeps: None };
            let object = Object::Admin(entry.clone());
            let encoded = object.encode();
            let decoded = Object::decode(&encode_frame(4, &entry).unwrap());
            if valid {
                assert_eq!(decoded.unwrap(), object);
                assert_eq!(Object::decode(&encoded.unwrap()).unwrap(), object);
            } else {
                assert!(encoded.is_err());
                assert!(decoded.is_err());
            }
        }
    }
}

#[test]
fn device_registration_rejects_malformed_replacement_payloads() {
    for replaces in [None, Some(DeviceId(3))] {
        let bytes = frame(StoreChange::AddDevice { name: "D".into(), replaces, keeps: None })
            .encode()
            .unwrap();
        // Tag and length-prefixed name precede the D2 option tag.
        let option = HEADER + 1 + 4 + 1;
        for tag in 2..=u8::MAX {
            let mut malformed = bytes.clone();
            malformed[option] = tag;
            assert_eq!(Object::decode(&malformed), Err(Error::UnknownTag { field: "option", tag }));
        }
        for end in option..bytes.len() {
            let mut truncated = bytes[..end].to_vec();
            set_length(&mut truncated);
            assert_eq!(Object::decode(&truncated), Err(Error::Truncated));
        }
        for extra in [1, 8, 16] {
            let mut extended = bytes.clone();
            extended.extend(vec![0; extra]);
            set_length(&mut extended);
            assert_eq!(Object::decode(&extended), Err(Error::TrailingBytes));
        }
    }
}

#[test]
fn removal_payloads_contain_only_their_targets() {
    let member = test_utils::other_member_id();
    for (tag, target) in [
        (2, member.0.as_bytes().to_vec()),
        (
            10,
            // The replacement key and its hash follow the circle and member.
            [circle(1).0.as_bytes().as_slice(), member.0.as_bytes(), &[7; 16], &[8; 32]].concat(),
        ),
    ] {
        let mut bytes = Object::Admin(test_utils::creation_change()).encode().unwrap();
        bytes.truncate(HEADER);
        bytes.push(tag);
        bytes.extend(target);
        let length = (bytes.len() - crate::FRAME_PREFIX_LEN) as u32;
        bytes[3..7].copy_from_slice(&length.to_be_bytes());
        let decoded = Object::decode(&bytes).expect("D6 removal carries only its target and key");
        assert_eq!(decoded.encode().unwrap(), bytes);
    }
}

fn circle(number: u128) -> CircleId {
    CircleId(uuid::Uuid::from_u128(number))
}

fn frame(change: StoreChange) -> Object {
    Object::Admin(change)
}

fn set_length(bytes: &mut [u8]) {
    let length = (bytes.len() - crate::FRAME_PREFIX_LEN) as u32;
    bytes[3..7].copy_from_slice(&length.to_be_bytes());
}

#[test]
fn introduction_layouts_preserve_exact_key_ids_and_hashes() {
    for key_bytes in [[0; 16], std::array::from_fn(|i| i as u8)] {
        for key_hash in [[0; 32], std::array::from_fn(|i| i as u8), [255; 32]] {
            let key = KeyId(uuid::Uuid::from_bytes(key_bytes));
            let changes = [
                StoreChange::CreateStore {
                    store: StoreId(uuid::Uuid::from_bytes([0x10; 16])),
                    name: "S".into(),
                    admin: test_utils::member(),
                    device_name: "D".into(),
                    key,
                    key_hash,
                    person: "A".into(),
                    circle: test_utils::created_circle(),
                    circles: vec![],
                },
                StoreChange::CreateCircle {
                    circle: circle(1),
                    name: "C".into(),
                    key,
                    key_hash,
                    breaking_version: 0,
                },
                StoreChange::RotateKey { audience: Audience::Store, key, key_hash },
                StoreChange::RotateKey { audience: Audience::Circle(circle(1)), key, key_hash },
            ];
            let admin = test_utils::member();
            let creation = [
                vec![0],
                vec![0x10; 16],
                b"\0\0\0\x01S".to_vec(),
                admin.signing.as_bytes().to_vec(),
                admin.sealing.as_bytes().to_vec(),
                b"\0\0\0\x01D".to_vec(),
            ]
            .concat();
            let prefixes = [
                creation,
                [vec![6], circle(1).0.as_bytes().to_vec(), b"\0\0\0\x01C\0\0\0\0".to_vec()]
                    .concat(),
                vec![15, 0],
                [vec![15, 1], circle(1).0.as_bytes().to_vec()].concat(),
            ];
            // Creation's person and private circle follow its key, then its
            // circles: none here.
            let own = test_utils::created_circle();
            let creation_suffix = [
                b"\0\0\0\x01A".to_vec(),
                own.circle.0.as_bytes().to_vec(),
                b"\0\0\0\x01A\0\0\0\x02".to_vec(),
                own.key.0.as_bytes().to_vec(),
                own.key_hash.to_vec(),
                b"\0\0\0\0".to_vec(),
            ]
            .concat();
            let suffixes = [creation_suffix, vec![], vec![], vec![]];
            for ((change, prefix), suffix) in changes.into_iter().zip(prefixes).zip(suffixes) {
                let object = frame(change);
                let bytes = object.encode().unwrap();
                let expected = [prefix, key_bytes.to_vec(), key_hash.to_vec(), suffix].concat();
                assert_eq!(&bytes[HEADER..], expected);
                assert_eq!(Object::decode(&bytes).unwrap(), object);
                for hash_length in 0..32 {
                    let mut shortened = bytes[..bytes.len() - 32 + hash_length].to_vec();
                    set_length(&mut shortened);
                    assert_eq!(Object::decode(&shortened), Err(Error::Truncated));
                }
                let mut overlong = bytes.clone();
                overlong.push(0);
                set_length(&mut overlong);
                assert_eq!(Object::decode(&overlong), Err(Error::TrailingBytes));
            }
        }
    }
}

#[test]
fn store_changes_keep_their_tags_and_reject_truncated_or_extended_payloads() {
    let tags = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15, 15, 16, 17, 18, 19, 20, 21];
    let changes = test_utils::store_changes();
    assert_eq!(changes.len(), tags.len());
    for (change, tag) in changes.into_iter().zip(tags) {
        let bytes = frame(change).encode().unwrap();
        assert_eq!(bytes[HEADER], tag);
        for end in HEADER + 1..bytes.len() {
            let mut truncated = bytes[..end].to_vec();
            set_length(&mut truncated);
            assert!(Object::decode(&truncated).is_err(), "tag {tag}, end {end}");
        }
        let mut extended = bytes.clone();
        extended.push(0);
        set_length(&mut extended);
        assert_eq!(Object::decode(&extended), Err(Error::TrailingBytes));
        if matches!(tag, 2 | 10) {
            let mut key_payload = bytes;
            key_payload.extend([0; 20]);
            set_length(&mut key_payload);
            assert_eq!(Object::decode(&key_payload), Err(Error::TrailingBytes));
        }
    }
}

#[test]
fn rotation_rejects_unknown_audiences_and_member_ids_need_no_key_validation() {
    let mut rotation = frame(StoreChange::RotateKey {
        audience: Audience::Store,
        key: KeyId(uuid::Uuid::nil()),
        key_hash: [0; 32],
    })
    .encode()
    .unwrap();
    rotation[HEADER + 1] = 2;
    assert!(matches!(Object::decode(&rotation), Err(Error::UnknownTag { tag: 2, .. })));
    // A member id is a UUID, not a key: the nil id decodes.
    let mut removal = frame(test_utils::member_removal()).encode().unwrap();
    removal[HEADER + 1..].fill(0);
    assert_eq!(
        Object::decode(&removal).unwrap(),
        frame(StoreChange::RemoveMember { member: MemberId(uuid::Uuid::nil()) })
    );
}

/// Creation names the circles its first write asked for, each with its first
/// key, and checks their names as a circle entry's (D6).
#[test]
fn creation_carries_its_circles_in_order() {
    let circles: Vec<_> = (1..=2)
        .map(|n| crate::admin::NewCircle {
            circle: circle(n),
            name: format!("Circle {n}"),
            breaking_version: n as u32,
            key: KeyId(uuid::Uuid::from_bytes([n as u8; 16])),
            key_hash: [n as u8; 32],
        })
        .collect();
    let mut entry = test_utils::creation_change();
    let StoreChange::CreateStore { circles: asked, .. } = &mut entry else { unreachable!() };
    *asked = circles;
    let object = Object::Admin(entry.clone());
    assert_eq!(Object::decode(&object.encode().unwrap()).unwrap(), object);
    assert_eq!(Object::decode(&encode_frame(4, &entry).unwrap()).unwrap(), object);
    let StoreChange::CreateStore { circles: asked, .. } = &mut entry else { unreachable!() };
    asked[1].name = "bad\0name".into();
    assert!(Object::Admin(entry).encode().is_err());
}

#[test]
fn creation_names_its_writing_device() {
    for device_name in ["Ana’s phone", "", "bad\0name", &"x".repeat(1025)] {
        let mut entry = test_utils::creation_change();
        let StoreChange::CreateStore { device_name: name, .. } = &mut entry else { unreachable!() };
        *name = device_name.into();
        let encoded = Object::Admin(entry.clone()).encode();
        let decoded = Object::decode(&encode_frame(4, &entry).unwrap());
        if device_name == "Ana’s phone" {
            let object = Object::Admin(entry);
            assert_eq!(Object::decode(&encoded.unwrap()).unwrap(), object);
            assert_eq!(decoded.unwrap(), object);
        } else {
            assert!(encoded.is_err());
            assert!(decoded.is_err());
        }
    }
}

#[test]
fn set_up_storage_carries_only_its_access_at_tag_21() {
    let computer = coven_crypto::ComputerKeys::generate().unwrap().public();
    for (access, payload) in [
        (crate::MemberAccess::ProviderAccount("a".into()), b"\0\0\0\0\x01a".to_vec()),
        (
            crate::MemberAccess::S3AccessKey { access_key_id: "k".into() },
            b"\x01\0\0\0\x01k".to_vec(),
        ),
        (
            crate::MemberAccess::KeepingComputer { key: computer },
            [&[2][..], computer.as_bytes()].concat(),
        ),
    ] {
        let object = frame(StoreChange::SetUpStorage { access });
        let bytes = object.encode().unwrap();
        assert_eq!(bytes[HEADER], 21);
        assert_eq!(bytes[HEADER + 1..], payload);
        assert_eq!(Object::decode(&bytes).unwrap(), object);
    }
}

#[test]
fn unused_tag_12_is_rejected() {
    let entry = StoreChange::Reset { announcement: slot(7) };
    let mut bytes = Object::Admin(entry).encode().unwrap();
    bytes[HEADER] = 12;
    bytes.splice(HEADER + 1..HEADER + 1, 1u16.to_be_bytes());
    let length = (bytes.len() - crate::FRAME_PREFIX_LEN) as u32;
    bytes[3..7].copy_from_slice(&length.to_be_bytes());
    assert_eq!(Object::decode(&bytes), Err(Error::UnknownTag { field: "store change", tag: 12 }));
}

#[test]
fn every_change_fits_one_request_at_its_field_bounds() {
    for mut change in test_utils::store_changes() {
        match &mut change {
            StoreChange::CreateStore { name, device_name, .. } => {
                *name = "n".repeat(1024);
                *device_name = "d".repeat(1024);
            }
            StoreChange::SetUpStorage { access } => {
                *access = crate::MemberAccess::ProviderAccount("a".repeat(1024));
            }
            StoreChange::AdmitMember { access, device_name, person, circle, .. } => {
                *access = crate::MemberAccess::S3AccessKey { access_key_id: "a".repeat(1024) };
                *device_name = "d".repeat(1024);
                *person = "p".repeat(1024);
                circle.name = "c".repeat(1024);
            }
            StoreChange::SetAccess { access, .. } => {
                *access = crate::MemberAccess::S3AccessKey { access_key_id: "a".repeat(1024) };
            }
            StoreChange::RecoverMember { device_name, circle, .. } => {
                *device_name = "d".repeat(1024);
                circle.name = "c".repeat(1024);
            }
            StoreChange::AddInviteShare { account, .. } => *account = "a".repeat(1024),
            StoreChange::RenameStore { name }
            | StoreChange::AddDevice { name, .. }
            | StoreChange::CreateCircle { name, .. }
            | StoreChange::RenameCircle { name, .. } => *name = "n".repeat(1024),
            _ => (),
        }
        let object = Object::Admin(change);
        let frame = object.encode().unwrap();
        let size = frame.len() + 47 + 21 + 4 + coven_crypto::SEALED_OBJECT_CHUNK_OVERHEAD + 64;
        assert!(size <= crate::sequence::MAX_BOUNDED_SLOT);
        assert_eq!(Object::decode(&frame).unwrap(), object);
    }
}

#[test]
fn member_access_bound_applies_before_decoding_its_declared_bytes() {
    for tag in [0, 1] {
        let access = if tag == 0 {
            crate::MemberAccess::ProviderAccount("a".repeat(1025))
        } else {
            crate::MemberAccess::S3AccessKey { access_key_id: "a".repeat(1025) }
        };
        assert!(matches!(
            frame(StoreChange::SetAccess { member: test_utils::member_id(), access }).encode(),
            Err(Error::Limit { field: "member access", actual: 1025, maximum: 1024 })
        ));
        let mut bytes = frame(StoreChange::SetAccess {
            member: test_utils::member_id(),
            access: crate::MemberAccess::ProviderAccount(String::new()),
        })
        .encode()
        .unwrap();
        // The empty account is the frame's last field: its tag and zero length.
        let at = bytes.len() - 5;
        bytes[at] = tag;
        bytes[at + 1..].copy_from_slice(&1025u32.to_be_bytes());
        assert!(matches!(
            Object::decode(&bytes),
            Err(Error::Limit { field: "member access", actual: 1025, maximum: 1024 })
        ));
    }
}

#[test]
fn member_key_changes_pin_ids_pairs_and_tag_order() {
    let ana = test_utils::member_id();
    let ben = test_utils::other_member_id();
    let pair = |keys: MemberPublicKeys| {
        [keys.signing.as_bytes().as_slice(), keys.sealing.as_bytes().as_slice()].concat()
    };
    let add = frame(StoreChange::AdmitMember {
        member: ben,
        keys: test_utils::other_member(),
        role: MemberRole::Member,
        access: crate::MemberAccess::ProviderAccount("b".into()),
        device: coven_foundation::id_source::DeviceId(7),
        device_name: "p".into(),
        person: "q".into(),
        circle: test_utils::admitted_circle(),
    })
    .encode()
    .unwrap();
    // The person's name follows the device name, then the circle: its id,
    // name, base version, key and the key's commitment.
    let circle = test_utils::admitted_circle();
    assert_eq!(
        add[HEADER..],
        [
            vec![1],
            ben.0.as_bytes().to_vec(),
            pair(test_utils::other_member()),
            vec![1, 0, 0, 0, 0, 1, b'b'],
            7u64.to_be_bytes().to_vec(),
            vec![0, 0, 0, 1, b'p'],
            vec![0, 0, 0, 1, b'q'],
            circle.circle.0.as_bytes().to_vec(),
            vec![0, 0, 0, 1, b'B'],
            2u32.to_be_bytes().to_vec(),
            circle.key.0.as_bytes().to_vec(),
            circle.key_hash.to_vec(),
        ]
        .concat()
    );
    let replace = frame(StoreChange::ReplaceMemberKeys {
        member: ana,
        expected: test_utils::member(),
        keys: test_utils::replacement(),
    })
    .encode()
    .unwrap();
    assert_eq!(
        replace[HEADER..],
        [
            vec![16],
            ana.0.as_bytes().to_vec(),
            pair(test_utils::member()),
            pair(test_utils::replacement())
        ]
        .concat()
    );
    assert_eq!(replace.len(), HEADER + 1 + 16 + 128);
    // Every pair field refuses invalid and weak signing points; a sealing key
    // has no point check in the frame.
    let mut weak = [0; 32];
    weak[0] = 1;
    let mut invalid = [0; 32];
    invalid[0] = 2;
    for (bytes, signing) in [(&add, HEADER + 1 + 16), (&replace, HEADER + 1 + 16)] {
        for bad in [weak, invalid] {
            let mut changed = bytes.clone();
            changed[signing..signing + 32].copy_from_slice(&bad);
            assert_eq!(Object::decode(&changed), Err(Error::InvalidSigningKey));
        }
        let mut sealing = bytes.clone();
        sealing[signing + 32..signing + 64].fill(0);
        assert!(Object::decode(&sealing).is_ok());
    }
    let creation = Object::Admin(test_utils::creation_change()).encode().unwrap();
    // Creation's admin pair follows its tag, store id and one-byte name "S".
    let signing = HEADER + 1 + 16 + 5;
    assert_eq!(creation[signing..signing + 64], pair(test_utils::member())[..]);
    let mut changed = creation.clone();
    changed[signing..signing + 32].copy_from_slice(&weak);
    assert_eq!(Object::decode(&changed), Err(Error::InvalidSigningKey));
}

#[test]
fn store_rename_uses_tag_17_and_the_name_bounds() {
    for (name, valid) in [
        ("Family", true),
        ("家", true),
        (&"x".repeat(1024), true),
        ("", false),
        ("bad\0name", false),
        (&"x".repeat(1025), false),
    ] {
        let change = StoreChange::RenameStore { name: name.into() };
        let encoded = change.encode();
        let decoded = StoreChange::decode(&encode_frame(4, &change).unwrap());
        if valid {
            let bytes = encoded.unwrap();
            assert_eq!(bytes[HEADER], 17);
            assert_eq!(&bytes[HEADER + 5..], name.as_bytes());
            assert_eq!(decoded.unwrap(), change);
            assert_eq!(StoreChange::decode(&bytes).unwrap(), change);
        } else {
            assert!(encoded.is_err());
            assert!(decoded.is_err());
        }
    }
}

#[test]
fn an_invite_share_names_an_account_within_its_bound() {
    let invite = coven_foundation::id_source::InviteId(uuid::Uuid::from_bytes([0x55; 16]));
    for (account, valid) in [("dan@example.org", true), ("", false), (" ", false)] {
        let change = StoreChange::AddInviteShare { invite, account: account.into() };
        assert_eq!(Object::Admin(change).encode().is_ok(), valid, "{account:?}");
    }
    let overlong = StoreChange::AddInviteShare { invite, account: "a".repeat(1025) };
    assert!(Object::Admin(overlong.clone()).encode().is_err());
    // A decoder refuses what an encoder would: here, an empty account.
    let bytes =
        encode_frame(4, &StoreChange::AddInviteShare { invite, account: String::new() }).unwrap();
    assert!(Object::decode(&bytes).is_err());
}

#[test]
fn an_admission_names_its_person() {
    let mut admission = test_utils::store_changes()
        .into_iter()
        .find(|change| matches!(change, StoreChange::AdmitMember { .. }))
        .unwrap();
    assert!(Object::Admin(admission.clone()).encode().is_ok());
    let StoreChange::AdmitMember { person, .. } = &mut admission else { unreachable!() };
    person.clear();
    assert!(Object::Admin(admission.clone()).encode().is_err());
    let StoreChange::AdmitMember { person, .. } = &mut admission else { unreachable!() };
    *person = "a\0b".into();
    assert!(Object::Admin(admission).encode().is_err());
}

/// A role binds to SQL and reads back as the name `coven_members.role`
/// holds, and parses from that same name.
#[test]
fn a_role_reads_as_the_name_its_column_holds() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    for (role, name) in [(MemberRole::Admin, "admin"), (MemberRole::Member, "member")] {
        assert_eq!(role.name(), name);
        assert_eq!(name.parse::<MemberRole>(), Ok(role));
        let read: MemberRole = db.query_row("SELECT ?1", [role], |r| r.get(0)).unwrap();
        assert_eq!(read, role);
    }
    assert!("Admin".parse::<MemberRole>().is_err());
}
