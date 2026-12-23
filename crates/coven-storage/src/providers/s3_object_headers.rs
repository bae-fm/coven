//! What an object's HEAD or GET reply states about it in its headers, for the
//! services whose headers differ (§20.7, Appendix E.3).
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/protocol_serde/shape_head_object.rs`,
//! `shape_get_object.rs` and `src/http_response_checksum.rs`). Changed for
//! coven: HEAD and GET share one type, and Google's headers and a checksum
//! without its scope are read as the location's settings say.

use super::reply::{header, header_date, required_header, stated, ReplyError};
use crate::{S3Checksums, S3ResponseHeaders, S3Revision, S3Settings};
use coven_crypto::ChecksumAlgorithm;
use coven_format::value::StorageTime;
use http::HeaderMap;

/// The headers S3 states a checksum in. Among several, the SDK checks a body
/// against the first here.
const CHECKSUMS: [(&str, ChecksumAlgorithm); 5] = [
    ("x-amz-checksum-crc64nvme", ChecksumAlgorithm::Crc64Nvme),
    ("x-amz-checksum-crc32c", ChecksumAlgorithm::Crc32c),
    ("x-amz-checksum-crc32", ChecksumAlgorithm::Crc32),
    ("x-amz-checksum-sha1", ChecksumAlgorithm::Sha1),
    ("x-amz-checksum-sha256", ChecksumAlgorithm::Sha256),
];

pub(super) struct ObjectHeaders {
    /// The length of the reply's body, or for HEAD of the object.
    pub(super) length: u64,
    pub(super) last_modified: StorageTime,
    pub(super) etag: String,
    /// The object's native version: S3's version id, or Google's generation.
    pub(super) version: Option<String>,
    /// The bytes a ranged GET answers with, and the object's size.
    pub(super) content_range: Option<String>,
    /// The `coven-upload` marker the object was written with.
    pub(super) upload_marker: Option<String>,
    /// The `coven-revision` marker the object was written with.
    pub(super) revision_marker: Option<String>,
    /// In `CHECKSUMS` order.
    pub(super) checksums: Vec<StatedChecksum>,
    /// What the checksums cover: `FULL_OBJECT` or `COMPOSITE`.
    pub(super) checksum_scope: Option<String>,
    pub(super) native: NativeHeaders,
}

/// A checksum as the service encoded it, and the header that states it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct StatedChecksum {
    pub(super) header: &'static str,
    pub(super) algorithm: ChecksumAlgorithm,
    pub(super) value: String,
}

/// Which headers the service itself sent, however coven's settings read them:
/// what detection derives those settings from (Appendix E.7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct NativeHeaders {
    /// A checksum, S3's or Google's.
    pub(super) checksum: bool,
    /// An S3 checksum without the scope it covers.
    pub(super) unstated_scope: bool,
    pub(super) google_hash: bool,
    pub(super) google_generation: bool,
}

impl ObjectHeaders {
    pub(super) fn read(headers: &HeaderMap, settings: &S3Settings) -> Result<Self, ReplyError> {
        let native = NativeHeaders::read(headers);
        let google = settings.response_headers == S3ResponseHeaders::Google;
        let mut checksums = Vec::new();
        let mut checksum_scope = header(headers, "x-amz-checksum-type")?.map(str::to_owned);
        // R2 states no scope. Such a checksum says nothing of the object, and
        // checking a body against a part's would refuse good bytes.
        if checksum_scope.is_some() || settings.checksums != S3Checksums::UnstatedIgnored {
            for (name, algorithm) in CHECKSUMS {
                if let Some(value) = header(headers, name)? {
                    let value = stated(Some(value), name)?.to_owned();
                    checksums.push(StatedChecksum { header: name, algorithm, value });
                }
            }
        }
        if google {
            if let Some(value) = google_crc32c(headers)? {
                let algorithm = ChecksumAlgorithm::Crc32c;
                checksums = vec![StatedChecksum { header: "x-goog-hash", algorithm, value }];
                checksum_scope = Some("FULL_OBJECT".to_owned());
            }
        }
        // Google's own form wins where it sends both.
        let either = |google_name, name| {
            let native = if google { header(headers, google_name)? } else { None };
            Ok(match native {
                Some(value) => Some(value),
                None => header(headers, name)?,
            }
            .map(str::to_owned))
        };
        let Ok(length) = required_header(headers, "content-length")?.parse() else {
            return Err(ReplyError::Malformed("content-length"));
        };
        Ok(Self {
            length,
            last_modified: header_date(headers, "last-modified")?,
            etag: required_header(headers, "etag")?.to_owned(),
            version: match settings.revision {
                S3Revision::Generation => header(headers, "x-goog-generation")?,
                S3Revision::ETag => header(headers, "x-amz-version-id")?,
            }
            .map(str::to_owned),
            content_range: header(headers, "content-range")?.map(str::to_owned),
            upload_marker: either("x-goog-meta-coven-upload", "x-amz-meta-coven-upload")?,
            revision_marker: either("x-goog-meta-coven-revision", "x-amz-meta-coven-revision")?,
            checksums,
            checksum_scope,
            native,
        })
    }
}

impl NativeHeaders {
    fn read(headers: &HeaderMap) -> Self {
        let checksum = CHECKSUMS.iter().any(|(name, _)| headers.contains_key(*name));
        let google_hash = headers.contains_key("x-goog-hash");
        Self {
            checksum: checksum || google_hash,
            unstated_scope: checksum && !headers.contains_key("x-amz-checksum-type"),
            google_hash,
            google_generation: headers.contains_key("x-goog-generation"),
        }
    }

    /// What either reply stated.
    pub(super) fn or(self, other: Self) -> Self {
        Self {
            checksum: self.checksum || other.checksum,
            unstated_scope: self.unstated_scope || other.unstated_scope,
            google_hash: self.google_hash || other.google_hash,
            google_generation: self.google_generation || other.google_generation,
        }
    }
}

/// The CRC-32C among the hashes Google states, in one `x-goog-hash` header or
/// several.
fn google_crc32c(headers: &HeaderMap) -> Result<Option<String>, ReplyError> {
    let mut found = None;
    for value in headers.get_all("x-goog-hash") {
        let Ok(value) = std::str::from_utf8(value.as_bytes()) else {
            return Err(ReplyError::Malformed("x-goog-hash"));
        };
        for hash in value.split(',') {
            if let Some(crc32c) = hash.trim().strip_prefix("crc32c=") {
                found = Some(stated(Some(crc32c), "x-goog-hash")?.to_owned());
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
#[path = "s3_object_headers_tests.rs"]
mod tests;
