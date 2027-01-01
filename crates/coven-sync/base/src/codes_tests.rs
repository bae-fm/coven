use super::*;
use coven_crypto::{InviteSecret, SecretBytes, SecretText};
use coven_format::codes::PairingCode;
use coven_foundation::id_source::{DeviceId, InviteId, KeyId};
use coven_storage::{RestoreStorage, S3Credentials, StorageConfig, StorageInvitation};

fn location() -> StorageConfig {
    StorageConfig::S3 {
        bucket: "bucket".into(),
        region: "region".into(),
        endpoint: Some("https://s3.us-east-1.amazonaws.com".parse().unwrap()),
        profile: None,
    }
}

fn credentials() -> S3Credentials {
    S3Credentials {
        access_key_id: "access".into(),
        secret_access_key: SecretText::new("secret".into()),
    }
}

fn invite(storage: InviteStorage) -> InviteCode {
    InviteCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        name: "Household".into(),
        inviter: "Ana".into(),
        admits: InviteAdmits::NewPerson,
        expires_at: 86_400,
        invite: InviteId(uuid::Uuid::from_u128(2)),
        // The admin's chosen id for the invited person, not the inviter's.
        member: MemberId(uuid::Uuid::from_u128(2)),
        secret: InviteSecret::generate().unwrap(),
        initial_key: KeyId(uuid::Uuid::from_u128(3)),
        inviting_writer: DeviceId(4),
        read_through: 12,
        storage: storage.encode().unwrap(),
    }
}

fn pairing(storage: RestoreStorage) -> PairingCode {
    PairingCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        expires_at: 1_800,
        pairing: InviteId(uuid::Uuid::from_u128(5)),
        member: MemberId(uuid::Uuid::from_u128(6)),
        secret: InviteSecret::generate().unwrap(),
        showing: DeviceId(4),
        storage: storage.encode().unwrap(),
    }
}

#[test]
fn a_pairing_code_says_whether_it_carries_the_s3_key() {
    let qr = pairing(RestoreStorage::with_s3_key(location(), Some(credentials())));
    let shared = pairing(RestoreStorage::location_only(location()));
    let info = decode_code_info(&qr.to_text().unwrap()).unwrap();
    assert!(info.metadata().carries_s3_key);
    assert_eq!(info.metadata().location, location());
    assert_eq!(info.metadata().member, qr.member);
    assert_eq!(info.metadata().store_id, qr.store);
    assert!(!format!("{info:?}").contains("secret"));
    let info = decode_code_info(&shared.to_text().unwrap()).unwrap();
    assert!(!info.metadata().carries_s3_key);
    assert_eq!(info.metadata().cloud_provider, CloudProvider::S3);
    assert!(matches!(info, CodeInfo::Pairing(_)), "reported as a pairing: {info:?}");
}

#[test]
fn a_pairing_code_reports_its_end_and_a_dropbox_location_with_its_sign_in() {
    let dropbox = StorageConfig::Dropbox {
        account_label: Some("ana@example.com".into()),
        location: coven_storage::DropboxLocation::AppFolder,
        folder_label: None,
    };
    let code = pairing(RestoreStorage::location_only(dropbox.clone()));
    let info = decode_code_info(&code.to_text().unwrap()).unwrap();
    assert_eq!(info.metadata().location, dropbox);
    assert_eq!(
        info.metadata().oauth_access,
        Some(OAuthAccess::Dropbox(coven_storage::DropboxAccess::AppFolder))
    );
    assert!(!info.metadata().carries_s3_key);
    let CodeInfo::Pairing(info) = info else { panic!("not a pairing") };
    assert_eq!(info.expires_at, std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800));
}

#[test]
fn a_pairing_code_is_neither_a_restore_nor_an_invite_code() {
    let text = pairing(RestoreStorage::location_only(location())).to_text().unwrap();
    let Err(CodeError::WrongKind { expected: CodeKind::Restore, actual }) =
        read_restore_code(&text)
    else {
        panic!("a pairing code read as a restore code")
    };
    assert_eq!(actual, CodeKind::Pairing);
    let Err(CodeError::WrongKind { expected: CodeKind::Invite, actual }) = read_invite_code(&text)
    else {
        panic!("a pairing code read as an invite code")
    };
    assert_eq!(actual, CodeKind::Pairing);
    let pairing_read = read_pairing_code(&text).unwrap();
    assert_eq!(pairing_read.showing, DeviceId(4));
    let restore = RestoreCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        member: MemberId(uuid::Uuid::from_u128(1)),
        member_keys: coven_crypto::MemberKeys::generate().unwrap(),
        storage: RestoreStorage::location_only(location()).encode().unwrap(),
    }
    .to_text()
    .unwrap();
    assert!(matches!(
        read_pairing_code(&restore),
        Err(CodeError::WrongKind { expected: CodeKind::Pairing, actual: CodeKind::Restore })
    ));
    let truncated = &text[..text.len() - 1];
    assert!(matches!(decode_code_info(truncated), Err(CodeError::Invalid)));
}

#[test]
fn restore_metadata_retains_each_location_and_its_sign_in_requirement() {
    for (location, access) in [
        (location(), None),
        (
            StorageConfig::Dropbox {
                account_label: Some("ana@example.com".into()),
                location: coven_storage::DropboxLocation::AppFolder,
                folder_label: None,
            },
            Some(OAuthAccess::Dropbox(coven_storage::DropboxAccess::AppFolder)),
        ),
        (
            StorageConfig::Dropbox {
                account_label: Some("ana@work.example".into()),
                location: coven_storage::DropboxLocation::SharedFolder {
                    namespace_id: "namespace".into(),
                },
                folder_label: None,
            },
            Some(OAuthAccess::Dropbox(coven_storage::DropboxAccess::FullDropbox)),
        ),
        (
            StorageConfig::OneDrive {
                account_label: Some("ana@work.example".into()),
                drive_id: "drive".into(),
                folder_id: "household".into(),
                folder_label: None,
            },
            Some(OAuthAccess::OneDrive),
        ),
        (
            StorageConfig::CloudKit {
                container: "iCloud.notes".into(),
                owner: "owner-record".into(),
                zone: "household".into(),
            },
            None,
        ),
    ] {
        let code = RestoreCode {
            store: StoreId(uuid::Uuid::from_u128(1)),
            member: coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(1)),
            member_keys: coven_crypto::MemberKeys::generate().unwrap(),
            storage: RestoreStorage::location_only(location.clone()).encode().unwrap(),
        }
        .to_text()
        .unwrap();
        let CodeInfo::Restore(metadata) = decode_code_info(&code).unwrap() else {
            panic!("restore metadata");
        };
        assert_eq!(metadata.oauth_access, access);
        assert_eq!(metadata.cloud_provider, location.provider());
        assert_eq!(metadata.location, location);
        assert!(!metadata.carries_s3_key);
        let decoded = read_restore_code(&code).unwrap();
        let storage = RestoreStorage::decode(decoded.storage.as_bytes()).unwrap();
        assert_eq!(storage.location, location);
        assert!(storage.s3_key().is_none());
    }
}

#[test]
fn a_restore_code_carrying_the_s3_key_says_so_and_gives_it_back() {
    let code = RestoreCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        member: MemberId(uuid::Uuid::from_u128(1)),
        member_keys: coven_crypto::MemberKeys::generate().unwrap(),
        storage: RestoreStorage::with_s3_key(location(), Some(credentials())).encode().unwrap(),
    }
    .to_text()
    .unwrap();
    let info = decode_code_info(&code).unwrap();
    assert!(info.metadata().carries_s3_key);
    assert_eq!(info.metadata().location, location());
    assert!(!format!("{info:?}").contains("secret"));
    let decoded = read_restore_code(&code).unwrap();
    let storage = RestoreStorage::decode(decoded.storage.as_bytes()).unwrap();
    let key = storage.s3_key().unwrap();
    assert_eq!(key.access_key_id, "access");
    assert_eq!(key.secret_access_key.as_str(), "secret");
}

#[test]
fn a_restore_in_place_reads_its_sign_in_and_refuses_another_store_or_kind_of_code() {
    let store = StoreId(uuid::Uuid::from_u128(1));
    let dropbox = StorageConfig::Dropbox {
        account_label: Some("ana@example.com".into()),
        location: coven_storage::DropboxLocation::AppFolder,
        folder_label: None,
    };
    let restore = |store, location| {
        RestoreCode {
            store,
            member: MemberId(uuid::Uuid::from_u128(1)),
            member_keys: coven_crypto::MemberKeys::generate().unwrap(),
            storage: RestoreStorage::location_only(location).encode().unwrap(),
        }
        .to_text()
        .unwrap()
    };
    assert_eq!(
        restore_sign_in(store, &restore(store, dropbox)).unwrap(),
        Some(OAuthAccess::Dropbox(coven_storage::DropboxAccess::AppFolder))
    );
    assert_eq!(restore_sign_in(store, &restore(store, location())).unwrap(), None);
    let other = StoreId(uuid::Uuid::from_u128(9));
    let Err(CodeError::WrongStore { expected, actual }) =
        restore_sign_in(store, &restore(other, location()))
    else {
        panic!("another store's restore code read as this store's")
    };
    assert_eq!((expected, actual), (store, other));
    let invite = invite(InviteStorage::S3 {
        invitation: StorageInvitation::for_account(location()).unwrap(),
        credentials: credentials(),
    });
    assert!(matches!(
        restore_sign_in(store, &invite.to_text().unwrap()),
        Err(CodeError::WrongKind { expected: CodeKind::Restore, actual: CodeKind::Invite })
    ));
    let pairing = pairing(RestoreStorage::location_only(location())).to_text().unwrap();
    assert!(matches!(
        restore_sign_in(store, &pairing),
        Err(CodeError::WrongKind { expected: CodeKind::Restore, actual: CodeKind::Pairing })
    ));
    let text = restore(store, location());
    assert!(matches!(restore_sign_in(store, &text[..text.len() - 1]), Err(CodeError::Invalid)));
}

#[test]
fn metadata_validates_kind_checksum_and_storage_without_exposing_secrets() {
    let restore = RestoreCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        member: coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(1)),
        member_keys: coven_crypto::MemberKeys::generate().unwrap(),
        storage: RestoreStorage::location_only(location()).encode().unwrap(),
    };
    let restore_text = restore.to_text().unwrap();
    let invite = invite(InviteStorage::S3 {
        invitation: StorageInvitation::for_account(location()).unwrap(),
        credentials: credentials(),
    });
    let invite_text = invite.to_text().unwrap();
    let decoded = read_invite_code(&invite_text).unwrap();
    assert_eq!(decoded.initial_key, invite.initial_key);
    assert_eq!(decoded.inviting_writer, invite.inviting_writer);
    assert_eq!(decoded.read_through, invite.read_through);
    for (text, kind, member) in [
        (&restore_text, CodeKind::Restore, restore.member),
        (&invite_text, CodeKind::Invite, invite.member),
    ] {
        assert_eq!(decode_code_info(text).unwrap(), {
            let metadata = CodeMetadata {
                store_id: restore.store,
                member,
                cloud_provider: CloudProvider::S3,
                location: location(),
                oauth_access: None,
                // The S3 invite carries the member's key; this restore code doesn't.
                carries_s3_key: kind == CodeKind::Invite,
            };
            match kind {
                CodeKind::Restore => CodeInfo::Restore(metadata),
                CodeKind::Invite => CodeInfo::Invite(InviteInfo {
                    metadata,
                    store_name: "Household".into(),
                    inviter: "Ana".into(),
                    admits: InviteAdmits::NewPerson,
                    expires_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(86_400),
                    shared_with: None,
                }),
                CodeKind::Pairing => unreachable!("this loop reads a restore and an invite"),
            }
        });
        assert!(!format!("{:?}", decode_code_info(text).unwrap()).contains("secret"));
        let truncated = &text[..text.len() - 1];
        assert!(matches!(decode_code_info(truncated), Err(CodeError::Invalid)));
    }
    assert!(matches!(
        read_invite_code(&restore_text),
        Err(CodeError::WrongKind { expected: CodeKind::Invite, actual: CodeKind::Restore })
    ));
    assert!(matches!(
        read_restore_code(&invite_text),
        Err(CodeError::WrongKind { expected: CodeKind::Restore, actual: CodeKind::Invite })
    ));
    let mut invalid = restore;
    invalid.storage = SecretBytes::new(b"invalid payload".to_vec());
    assert!(matches!(decode_code_info(&invalid.to_text().unwrap()), Err(CodeError::Invalid)));
    // An invite's storage part in a restore code: the key where a restore
    // code says whether one follows.
    invalid.storage = SecretBytes::new(invite.storage.as_bytes().to_vec());
    assert!(matches!(read_restore_code(&invalid.to_text().unwrap()), Err(CodeError::Invalid)));
    // An S3 invite whose key is missing.
    let mut invalid = invite;
    invalid.storage = RestoreStorage::location_only(location()).encode().unwrap();
    assert!(matches!(decode_code_info(&invalid.to_text().unwrap()), Err(CodeError::Invalid)));
}

#[test]
fn invite_metadata_exposes_locations_without_provider_admission_secrets() {
    use serde_json::json;
    for (location, acceptance, shared_with) in [
        (
            StorageConfig::OneDrive {
                drive_id: "drive".into(),
                folder_id: "household".into(),
                account_label: Some("ana@example.com".into()),
                folder_label: None,
            },
            json!({"OneDriveShare":{"token":"provider-admission-secret"}}),
            json!({"address":"dan@example.com","id":"graph:dan"}),
        ),
        (
            StorageConfig::CloudKit {
                container: "iCloud.notes".into(),
                owner: "owner-record".into(),
                zone: "household".into(),
            },
            json!({"CloudKitShare":{"url":"https://www.icloud.com/share/provider-admission-secret"}}),
            serde_json::Value::Null,
        ),
    ] {
        let invitation = StorageInvitation::decode(
            &serde_json::to_vec(
                &json!({"location":location,"acceptance":acceptance,"shared_with":shared_with}),
            )
            .unwrap(),
        )
        .unwrap();
        let code = invite(InviteStorage::Account(invitation));
        let info = decode_code_info(&code.to_text().unwrap()).unwrap();
        assert_eq!(info.metadata().location, location);
        assert!(!info.metadata().carries_s3_key);
        assert!(!format!("{info:?}").contains("provider-admission-secret"));
    }
}

/// Typical stores of each provider, as setup records them, with the key or
/// share an invite for each carries.
fn typical() -> Vec<(&'static str, StorageConfig, InviteStorage)> {
    let s3_key = || S3Credentials {
        access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
        secret_access_key: SecretText::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
    };
    let s3 = |location: StorageConfig, key: S3Credentials| {
        let invite = InviteStorage::S3 {
            invitation: StorageInvitation::for_account(location.clone()).unwrap(),
            credentials: key,
        };
        (location, invite)
    };
    let (aws, aws_invite) = s3(
        StorageConfig::S3 {
            bucket: "ana-music-library".into(),
            region: "us-east-1".into(),
            endpoint: None,
            profile: None,
        },
        s3_key(),
    );
    let (detected, detected_invite) = s3(
        StorageConfig::S3 {
            bucket: "ana-music-library".into(),
            region: "us-west-004".into(),
            endpoint: Some("https://s3.us-west-004.backblazeb2.com".parse().unwrap()),
            profile: Some(coven_storage::S3Profile::Custom(coven_storage::S3Settings {
                signing: coven_storage::S3Signing::AwsSigV4,
                single_put: coven_storage::S3SinglePut::IfNoneMatch,
                copy_publication: coven_storage::S3CopyPublication::Never,
                multipart_timestamp: coven_storage::S3MultipartTimestamp::Completion,
                checksums: coven_storage::S3Checksums::UnstatedIgnored,
                listing: coven_storage::S3Listing::V2,
                revision: coven_storage::S3Revision::ETag,
                response_headers: coven_storage::S3ResponseHeaders::S3,
                request_checksums: false,
            })),
        },
        S3Credentials {
            access_key_id: "0040123456789ab0000000001".into(),
            secret_access_key: SecretText::new("K004abcdefghijklmnopqrstuvwxyz01234".into()),
        },
    );
    let (gcs, gcs_invite) = s3(
        StorageConfig::S3 {
            bucket: "ana-music-library".into(),
            region: "auto".into(),
            endpoint: Some("https://storage.googleapis.com".parse().unwrap()),
            profile: None,
        },
        S3Credentials {
            access_key_id: "GOOG1EABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ABCDEFGHIJKLMNOPQRS".into(),
            secret_access_key: SecretText::new("bGoa+V7g/yqDXvKRqq+JTFn4uQZbPiQJo4pf9RzJ".into()),
        },
    );
    let dropbox = StorageConfig::Dropbox {
        location: coven_storage::DropboxLocation::SharedFolder {
            namespace_id: "12345678901".into(),
        },
        account_label: Some("ana@example.com".into()),
        folder_label: None,
    };
    let onedrive = StorageConfig::OneDrive {
        drive_id: "0123456789abcdef".into(),
        folder_id: "0123456789ABCDEF!1234".into(),
        account_label: Some("ana@example.com".into()),
        folder_label: None,
    };
    let icloud = StorageConfig::CloudKit {
        container: "iCloud.fm.bae.desktop".into(),
        owner: "_0123456789abcdef0123456789abcdef".into(),
        zone: "coven-5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5".into(),
    };
    let account = |location: &StorageConfig,
                   acceptance: serde_json::Value,
                   shared_with: serde_json::Value| {
        InviteStorage::Account(
            StorageInvitation::decode(
                &serde_json::to_vec(&serde_json::json!({
                    "location": location,
                    "acceptance": acceptance,
                    "shared_with": shared_with,
                }))
                .unwrap(),
            )
            .unwrap(),
        )
    };
    vec![
        ("S3", aws, aws_invite),
        ("S3, detected settings", detected, detected_invite),
        ("Google Cloud Storage", gcs, gcs_invite),
        (
            "Dropbox",
            dropbox.clone(),
            account(
                &dropbox,
                serde_json::json!("DropboxMount"),
                serde_json::json!({"address":"dan@example.com","id":"dbid:5d0c8e2a7b1f4c3e9a64"}),
            ),
        ),
        (
            "OneDrive",
            onedrive.clone(),
            account(
                &onedrive,
                serde_json::json!({"OneDriveShare": {"token":
                    "u!aHR0cHM6Ly8xZHJ2Lm1zL2YvYy8wMTIzNDU2Nzg5YWJjZGVmL0VhQmNEZUZnSGlKa0xtTm9QcVJzVHVW"}}),
                serde_json::json!({"address":"dan@example.com","id":"0123456789abcdef"}),
            ),
        ),
        (
            "iCloud",
            icloud.clone(),
            account(
                &icloud,
                serde_json::json!({"CloudKitShare": {"url":
                    "https://www.icloud.com/share/0AbCdEfGhIjKlMnOpQrStUvWx#Household"}}),
                serde_json::Value::Null,
            ),
        ),
    ]
}

/// The text lengths of typical codes, which set the size of the QR code a
/// phone's camera has to read: the restore code to write down, the one with
/// the S3 key the person's own device shows, and an invite for Dan.
#[test]
fn typical_codes_keep_their_lengths() {
    let mut lengths = Vec::new();
    for (provider, location, invite_storage) in typical() {
        let restore = |s3_key| {
            RestoreCode {
                store: StoreId(uuid::Uuid::from_u128(1)),
                member: MemberId(uuid::Uuid::from_u128(1)),
                member_keys: coven_crypto::MemberKeys::generate().unwrap(),
                storage: RestoreStorage::with_s3_key(location.clone(), s3_key).encode().unwrap(),
            }
            .to_text()
            .unwrap()
            .len()
        };
        let key = match &invite_storage {
            InviteStorage::S3 { credentials, .. } => Some(credentials.clone()),
            InviteStorage::Account(_) | InviteStorage::OwnComputer { .. } => None,
        };
        let keyed = key.map(|key| restore(Some(key)));
        let invite = invite(invite_storage).to_text().unwrap();
        decode_code_info(&invite).unwrap();
        lengths.push((provider, restore(None), keyed, invite.len()));
    }
    assert_eq!(
        lengths,
        vec![
            ("S3", 258, Some(367), 423),
            ("S3, detected settings", 335, Some(444), 500),
            ("Google Cloud Storage", 306, Some(481), 537),
            ("Dropbox", 257, None, 393),
            ("OneDrive", 303, None, 564),
            ("iCloud", 372, None, 538),
        ]
    );
}

/// The text lengths of the codes of a store that a computer keeps: a restore
/// code, an invite and a pairing code, each with the computer's name and
/// addresses. The second computer fills the room that a code has for both.
#[test]
fn codes_for_a_computer_that_keeps_the_store_keep_their_lengths() {
    let lengths = |list: coven_storage::AddressList| {
        let key = coven_crypto::ComputerKeys::generate().unwrap().public();
        let location = StorageConfig::OwnComputer { key, addresses: Some(list) }.for_code();
        let maker = MemberId(uuid::Uuid::from_u128(6));
        let signature = coven_crypto::CodeStatement::sign(
            &coven_crypto::MemberKeys::generate().unwrap(),
            StoreId(uuid::Uuid::from_u128(1)),
            &key,
            maker,
            DeviceId(4),
            InviteId(uuid::Uuid::from_u128(5)),
            1_800,
        )
        .signature()
        .clone();
        let restore = RestoreCode {
            store: StoreId(uuid::Uuid::from_u128(1)),
            member: maker,
            member_keys: coven_crypto::MemberKeys::generate().unwrap(),
            storage: RestoreStorage::location_only(location.clone()).encode().unwrap(),
        };
        let invite = invite(InviteStorage::OwnComputer {
            invitation: StorageInvitation::for_account(location.clone()).unwrap(),
            maker,
            signature: signature.clone(),
        });
        let pairing = pairing(RestoreStorage {
            location,
            grant: coven_storage::CodeGrant::Statement(signature),
        });
        [restore.to_text(), invite.to_text(), pairing.to_text()].map(|text| {
            let text = text.unwrap();
            decode_code_info(&text).unwrap();
            text.len()
        })
    };
    let typical = coven_storage::AddressList::for_test(
        3,
        Some("household.example.net:4710"),
        &["192.168.1.20:4710", "[fd12:3456:789a:1::20]:4710"],
    );
    assert_eq!(lengths(typical), [380, 564, 468]);
    // Each packs to 64 bytes, so five fill the room that a code has.
    let host = |at: usize| format!("{at}{}.example.net:4710", "a".repeat(44));
    let most = serde_json::from_value(serde_json::json!({
        "number": u64::MAX,
        "full": true,
        "name": "n".repeat(255),
        "external": host(0),
        "local": (1..10).map(host).collect::<Vec<_>>(),
        "relay": true,
    }))
    .unwrap();
    assert_eq!(lengths(most), [1199, 1383, 1287]);
}

#[test]
fn each_kind_of_code_reads_its_info_and_refuses_the_other_kinds() {
    let restore = RestoreCode {
        store: StoreId(uuid::Uuid::from_u128(1)),
        member: MemberId(uuid::Uuid::from_u128(1)),
        member_keys: coven_crypto::MemberKeys::generate().unwrap(),
        storage: RestoreStorage::location_only(location()).encode().unwrap(),
    }
    .to_text()
    .unwrap();
    let invite = invite(InviteStorage::S3 {
        invitation: StorageInvitation::for_account(location()).unwrap(),
        credentials: credentials(),
    })
    .to_text()
    .unwrap();
    let pairing = pairing(RestoreStorage::location_only(location())).to_text().unwrap();
    let CodeInfo::Restore(metadata) = decode_code_info(&restore).unwrap() else {
        panic!("a restore code")
    };
    assert_eq!(decode_restore_info(&restore).unwrap(), metadata);
    let CodeInfo::Invite(info) = decode_code_info(&invite).unwrap() else {
        panic!("an invite code")
    };
    assert_eq!(decode_invite_info(&invite).unwrap(), info);
    let CodeInfo::Pairing(info) = decode_code_info(&pairing).unwrap() else {
        panic!("a pairing code")
    };
    assert_eq!(decode_pairing_info(&pairing).unwrap(), info);
    let wrong = |result: Result<(), CodeError>| match result {
        Err(CodeError::WrongKind { expected, actual }) => (expected, actual),
        other => panic!("not refused as another kind: {other:?}"),
    };
    let restore_info = |code: &str| decode_restore_info(code).map(drop);
    let invite_info = |code: &str| decode_invite_info(code).map(drop);
    let pairing_info = |code: &str| decode_pairing_info(code).map(drop);
    assert_eq!(wrong(restore_info(&invite)), (CodeKind::Restore, CodeKind::Invite));
    assert_eq!(wrong(restore_info(&pairing)), (CodeKind::Restore, CodeKind::Pairing));
    assert_eq!(wrong(invite_info(&restore)), (CodeKind::Invite, CodeKind::Restore));
    assert_eq!(wrong(invite_info(&pairing)), (CodeKind::Invite, CodeKind::Pairing));
    assert_eq!(wrong(pairing_info(&restore)), (CodeKind::Pairing, CodeKind::Restore));
    assert_eq!(wrong(pairing_info(&invite)), (CodeKind::Pairing, CodeKind::Invite));
    for (text, read) in [
        (&restore, &restore_info as &dyn Fn(&str) -> Result<(), CodeError>),
        (&invite, &invite_info),
        (&pairing, &pairing_info),
    ] {
        assert!(matches!(read(&text[..text.len() - 1]), Err(CodeError::Invalid)));
    }
}
