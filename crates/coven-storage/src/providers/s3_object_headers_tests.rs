use super::*;
use crate::providers::s3::profile;
use crate::S3ProfileName;

fn read(settings: &S3Settings, stated: &[(&'static str, &'static str)]) -> ObjectHeaders {
    let required = [
        ("content-length", "5"),
        ("last-modified", "Tue, 06 Oct 2026 00:00:00 GMT"),
        ("etag", "e"),
    ];
    let mut headers = HeaderMap::new();
    for (name, value) in required.iter().chain(stated) {
        headers.append(*name, value.parse().unwrap());
    }
    ObjectHeaders::read(&headers, settings).unwrap()
}

fn settings(name: S3ProfileName) -> S3Settings {
    profile::CataloguedProfile::named(name).settings
}

#[test]
fn googles_generation_markers_and_hash_are_read_under_its_settings_alone() {
    let stated = [
        ("x-goog-generation", "12"),
        ("x-goog-meta-coven-upload", "u"),
        ("x-goog-meta-coven-revision", "r"),
        ("x-goog-hash", "md5=ignored, crc32c=AAAAAA=="),
        ("x-amz-version-id", "other"),
    ];
    let google = read(&settings(S3ProfileName::Gcs), &stated);
    assert_eq!(google.version.as_deref(), Some("12"));
    assert_eq!(google.upload_marker.as_deref(), Some("u"));
    assert_eq!(google.revision_marker.as_deref(), Some("r"));
    let crc32c = StatedChecksum {
        header: "x-goog-hash",
        algorithm: ChecksumAlgorithm::Crc32c,
        value: "AAAAAA==".into(),
    };
    assert_eq!(google.checksums, [crc32c]);
    assert_eq!(google.checksum_scope.as_deref(), Some("FULL_OBJECT"));

    let plain = read(&profile::PLAIN, &stated);
    assert_eq!(plain.version.as_deref(), Some("other"));
    assert_eq!((plain.upload_marker, plain.checksums), (None, Vec::new()));
    // Detection reads what the service sent whatever settings it starts from.
    assert_eq!(plain.native, google.native);
    assert!(plain.native.google_hash && plain.native.google_generation);
}

#[test]
fn a_checksum_without_its_scope_is_left_out_where_the_service_states_none() {
    let stated = [("x-amz-checksum-sha256", "digest")];
    let r2 = read(&settings(S3ProfileName::R2), &stated);
    assert!(r2.checksums.is_empty());
    assert!(r2.native.checksum && r2.native.unstated_scope);
    let scoped = [stated[0], ("x-amz-checksum-type", "FULL_OBJECT")];
    let r2 = read(&settings(S3ProfileName::R2), &scoped);
    let sha256 = StatedChecksum {
        header: "x-amz-checksum-sha256",
        algorithm: ChecksumAlgorithm::Sha256,
        value: "digest".into(),
    };
    assert_eq!(r2.checksums, [sha256]);
    assert!(!r2.native.unstated_scope);
}

/// The location's settings say which header states a version, so another one
/// never stands in for it.
#[test]
fn a_version_id_is_never_read_as_a_generation() {
    let google = read(&settings(S3ProfileName::Gcs), &[("x-amz-version-id", "other")]);
    assert_eq!(google.version, None);
}
