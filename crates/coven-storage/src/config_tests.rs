use super::*;
use crate::*;

/// A provider binds to SQL and reads back as its own name, the text
/// `coven_sync_status.provider` holds, and parses from that same name.
#[test]
fn a_provider_reads_as_the_name_its_column_holds() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    for (provider, name) in [
        (CloudProvider::S3, "S3"),
        (CloudProvider::Dropbox, "Dropbox"),
        (CloudProvider::OneDrive, "OneDrive"),
        (CloudProvider::CloudKit, "CloudKit"),
        (CloudProvider::OwnComputer, "OwnComputer"),
    ] {
        assert_eq!(provider.name(), name);
        assert_eq!(name.parse::<CloudProvider>(), Ok(provider));
        let read: CloudProvider = db.query_row("SELECT ?1", [provider], |r| r.get(0)).unwrap();
        assert_eq!(read, provider);
    }
    assert!("dropbox".parse::<CloudProvider>().is_err());
}

#[test]
fn sign_out_instructions_depend_only_on_the_provider() {
    // The member's other devices share their S3 key: one device has
    // nothing to sign out of (§14.2).
    assert_eq!(CloudProvider::S3.sign_out(), None);
    assert_eq!(CloudProvider::OwnComputer.sign_out(), None);
    assert_eq!(CloudProvider::CloudKit.sign_out(), Some(ProviderSignOut::RemoveFromAppleAccount));
    for provider in [CloudProvider::Dropbox, CloudProvider::OneDrive] {
        assert_eq!(provider.sign_out(), Some(ProviderSignOut::RemoveAppAccess { provider }));
    }
}

#[test]
fn endpoints_allow_http_but_refuse_credentials_queries_and_fragments() {
    for (url, accepted) in [
        ("http://localhost:9000", true),
        ("https://storage.example/base", true),
        ("https://user@storage.example", false),
        ("https://user:secret@storage.example", false),
        ("https://storage.example?query", false),
        ("https://storage.example#fragment", false),
        ("file:///storage", false),
    ] {
        let config = StorageConfig::S3 {
            bucket: "bucket".into(),
            region: "region".into(),
            endpoint: Some(url.parse().unwrap()),
            profile: None,
        };
        assert_eq!(config.validate().is_ok(), accepted, "{url}");
    }
}

#[test]
fn catalogued_hosts_require_https_and_their_own_profile_name() {
    use S3ProfileName::{Aws, Gcs, R2};
    let custom = Some(S3Profile::Custom(S3Settings {
        signing: S3Signing::AwsSigV4,
        single_put: S3SinglePut::IfNoneMatch,
        copy_publication: S3CopyPublication::Never,
        multipart_timestamp: S3MultipartTimestamp::Completion,
        checksums: S3Checksums::Absent,
        listing: S3Listing::V1,
        revision: S3Revision::ETag,
        response_headers: S3ResponseHeaders::S3,
        request_checksums: false,
    }));
    let named = |name| Some(S3Profile::Named(name));
    for (endpoint, profile, accepted) in [
        (None, None, true),
        (None, named(Aws), true),
        (None, named(Gcs), false),
        (None, named(R2), false),
        (Some("http://s3.us-east-1.amazonaws.com"), None, false),
        (Some("http://storage.googleapis.com"), named(Gcs), false),
        (Some("http://account.r2.cloudflarestorage.com"), None, false),
        (Some("https://s3.us-east-1.amazonaws.com"), named(Aws), true),
        (Some("https://s3.us-east-1.amazonaws.com"), named(R2), false),
        (Some("https://storage.googleapis.com"), named(Gcs), true),
        (Some("https://storage.googleapis.com"), named(Aws), false),
        (Some("https://account.r2.cloudflarestorage.com"), named(R2), true),
        (Some("https://account.r2.cloudflarestorage.com"), named(Gcs), false),
        (Some("http://localhost:3900"), None, true),
        (Some("http://localhost:3900"), named(Aws), true),
        (Some("https://storage-private.p.googleapis.com"), named(Gcs), true),
        (Some("http://192.168.1.20:9000"), named(R2), true),
        (Some("http://192.168.1.20:9000"), custom, true),
        (Some("https://storage.googleapis.com"), custom, false),
        (None, custom, false),
    ] {
        let config = StorageConfig::S3 {
            bucket: "bucket".into(),
            region: "region".into(),
            endpoint: endpoint.map(|url| url.parse().unwrap()),
            profile,
        };
        let result = config.validate();
        assert_eq!(result.is_ok(), accepted, "{endpoint:?} {profile:?}");
        if let Err(error) = result {
            assert_eq!(error.failure(), crate::StorageFailure::InvalidConfiguration);
        }
    }
}

#[test]
fn locations_select_the_required_initial_access() {
    use crate::{DropboxAccess, DropboxLocation, OAuthAccess};
    for (config, expected) in [
        (
            StorageConfig::Dropbox {
                account_label: None,
                location: DropboxLocation::AppFolder,
                folder_label: None,
            },
            Some(OAuthAccess::Dropbox(DropboxAccess::AppFolder)),
        ),
        (
            StorageConfig::Dropbox {
                account_label: None,
                location: DropboxLocation::SharedFolder { namespace_id: "namespace".into() },
                folder_label: None,
            },
            Some(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)),
        ),
        (
            StorageConfig::OneDrive {
                account_label: None,
                drive_id: "drive".into(),
                folder_id: "folder".into(),
                folder_label: None,
            },
            Some(OAuthAccess::OneDrive),
        ),
        (
            StorageConfig::S3 {
                bucket: "bucket".into(),
                region: "region".into(),
                endpoint: None,
                profile: None,
            },
            None,
        ),
        (
            StorageConfig::CloudKit {
                container: "container".into(),
                owner: "owner".into(),
                zone: "zone".into(),
            },
            None,
        ),
        (StorageConfig::kept_by(coven_crypto::ComputerKeys::generate().unwrap().public()), None),
    ] {
        config.validate().unwrap();
        assert_eq!(config.oauth_access(), expected);
        if let Some(access) = expected {
            assert_eq!(config.provider(), access.provider());
        }
    }
}

#[test]
fn every_native_location_identifier_is_required() {
    use serde_json::json;
    for (location, field) in [
        (json!({"S3":{"bucket":"bucket","region":"region","endpoint":null}}), "bucket"),
        (json!({"S3":{"bucket":"bucket","region":"region","endpoint":null}}), "region"),
        (json!({"OneDrive":{"drive_id":"drive","folder_id":"folder"}}), "drive_id"),
        (json!({"OneDrive":{"drive_id":"drive","folder_id":"folder"}}), "folder_id"),
        (json!({"CloudKit":{"container":"container","owner":"owner","zone":"zone"}}), "container"),
        (json!({"CloudKit":{"container":"container","owner":"owner","zone":"zone"}}), "owner"),
        (json!({"CloudKit":{"container":"container","owner":"owner","zone":"zone"}}), "zone"),
    ] {
        let config: StorageConfig = serde_json::from_value(location.clone()).unwrap();
        config.validate().unwrap();
        for invalid in ["", "  ", "identifier\n"] {
            let mut location = location.clone();
            let fields = location.as_object_mut().unwrap().values_mut().next().unwrap();
            fields[field] = json!(invalid);
            let config: StorageConfig = serde_json::from_value(location).unwrap();
            assert_eq!(
                config.validate().unwrap_err().failure(),
                crate::StorageFailure::InvalidConfiguration
            );
        }
    }
    for invalid in ["", "  ", "namespace\n"] {
        let config = StorageConfig::Dropbox {
            account_label: None,
            location: crate::DropboxLocation::SharedFolder { namespace_id: invalid.into() },
            folder_label: None,
        };
        assert_eq!(
            config.validate().unwrap_err().failure(),
            crate::StorageFailure::InvalidConfiguration
        );
    }
}

/// The computer's key is the location: its name and its addresses change
/// while it keeps the store.
#[test]
fn a_computer_is_the_same_location_by_its_key_alone() {
    let key = || coven_crypto::ComputerKeys::generate().unwrap().public();
    let (first, second) = (key(), key());
    let named = StorageConfig::OwnComputer {
        key: first,
        name: Some("Ana's Mac".into()),
        addresses: vec!["192.168.1.20:4710".parse().unwrap()],
    };
    named.validate().unwrap();
    assert!(named.same_location(&StorageConfig::kept_by(first)));
    assert!(!named.same_location(&StorageConfig::kept_by(second)));
    for name in ["", " ", "Ana's\nMac"] {
        let named =
            StorageConfig::OwnComputer { key: first, name: Some(name.into()), addresses: vec![] };
        assert_eq!(named.validate().unwrap_err().failure(), StorageFailure::InvalidConfiguration);
    }
}
