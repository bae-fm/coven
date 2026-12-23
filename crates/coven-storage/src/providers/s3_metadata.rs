//! S3's ETag, replacement revision and checksum are separate facts.
use super::object_headers::StatedChecksum;
use super::ObjectHeaders;
use crate::*;
use coven_crypto::ChecksumAlgorithm;

/// The object at `path` as a HEAD or GET reply describes it: `size` is the
/// whole object's, which a ranged GET states apart from its length.
pub(super) fn observation(
    settings: &S3Settings,
    path: &ObjectPath,
    object: ObjectHeaders,
    size: u64,
) -> Result<StoredObject, StorageError> {
    Ok(StoredObject {
        path: path.clone(),
        size,
        stored_at: object.last_modified,
        time_resolution: std::time::Duration::from_secs(1),
        object_id: path.as_str().to_owned(),
        revision: revision(settings, path, &object)?,
        checksum: checksum(settings.checksums, &object)?,
        replace_token: match settings.revision {
            S3Revision::ETag => object.etag,
            S3Revision::Generation => required(object.version, "GCS omitted generation")?,
        },
    })
}

fn required(value: Option<String>, reason: &'static str) -> Result<String, StorageError> {
    value.filter(|value| !value.is_empty()).ok_or(StorageFailure::Protocol.with_source(reason))
}

fn revision(
    settings: &S3Settings,
    path: &ObjectPath,
    object: &ObjectHeaders,
) -> Result<String, StorageError> {
    if !path.is_replaceable() {
        return Ok(object.etag.clone());
    }
    let version = object.version.clone();
    match settings.revision {
        S3Revision::Generation => required(version, "GCS omitted generation"),
        S3Revision::ETag => match version.filter(|version| version != "null") {
            Some(version) => {
                Ok(format!("version:{}", required(Some(version), "S3 omitted version")?))
            }
            None => Ok(format!(
                "coven:{}",
                required(object.revision_marker.clone(), "S3 omitted replacement revision")?
            )),
        },
    }
}

fn checksum(
    policy: S3Checksums,
    object: &ObjectHeaders,
) -> Result<Option<ObjectChecksum>, StorageError> {
    // Among several, the strongest: SHA-256, then the CRCs by width.
    let value = [
        ChecksumAlgorithm::Sha256,
        ChecksumAlgorithm::Crc64Nvme,
        ChecksumAlgorithm::Crc32c,
        ChecksumAlgorithm::Crc32,
        ChecksumAlgorithm::Sha1,
    ]
    .into_iter()
    .find_map(|wanted| object.checksums.iter().find(|stated| stated.algorithm == wanted));
    let Some(StatedChecksum { algorithm, value, .. }) = value else {
        return Ok(None);
    };
    let value = value.clone();
    let value = match algorithm {
        ChecksumAlgorithm::Sha256 => ChecksumValue::Sha256Base64(value),
        ChecksumAlgorithm::Crc64Nvme => ChecksumValue::Crc64NvmeBase64(value),
        ChecksumAlgorithm::Crc32c => ChecksumValue::Crc32cBase64(value),
        ChecksumAlgorithm::Crc32 => ChecksumValue::Crc32Base64(value),
        ChecksumAlgorithm::Sha1 => ChecksumValue::Sha1Base64(value),
    };
    if policy == S3Checksums::Absent {
        return Err(
            StorageFailure::Protocol.with_source("S3 returned a checksum its profile lacks")
        );
    }
    match object.checksum_scope.as_deref() {
        Some("FULL_OBJECT") => Ok(Some(ObjectChecksum::FullObject(value))),
        Some("COMPOSITE") => Ok(Some(ObjectChecksum::Composite(value))),
        _ => Err(StorageFailure::Protocol.with_source("S3 omitted checksum scope")),
    }
}
