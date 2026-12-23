//! Where a location's requests go: its own endpoint, or Amazon's for its
//! region, with the bucket in the path.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/config/endpoint.rs`,
//! `src/endpoint_lib.rs` and `src/endpoint_lib/host.rs`). Changed
//! for coven: the rules it needs are written out, those of a path-style bucket
//! with neither FIPS nor dual-stack hosts.

use super::request::{Request, RequestError};
use crate::{StorageError, StorageFailure};
use coven_crypto::s3_query_encoded;
use url::{Position, Url};

pub(super) struct Endpoint {
    /// The scheme and the host.
    origin: String,
    /// The host as a signature covers it, with a port that isn't the scheme's.
    pub(super) host: String,
    /// The path before a key, which ends in the bucket and a slash.
    bucket_path: String,
}

impl Endpoint {
    /// Requests to `bucket` at `endpoint`, or at Amazon in `region`.
    pub(super) fn new(
        endpoint: Option<&Url>,
        region: &str,
        bucket: &str,
    ) -> Result<Self, StorageError> {
        let amazon;
        let url = match endpoint {
            Some(endpoint) => endpoint,
            None => {
                amazon = amazon_endpoint(region)?;
                &amazon
            }
        };
        let host = url[Position::BeforeHost..Position::AfterPort].to_owned();
        let base = url.path().trim_end_matches('/');
        Ok(Self {
            origin: format!("{}://{host}", url.scheme()),
            host,
            bucket_path: format!("{base}/{}/", s3_query_encoded(bucket)),
        })
    }

    /// The path of `request`, as it is signed.
    pub(super) fn path(&self, request: &Request) -> String {
        format!("{}{}", self.bucket_path, request.key)
    }

    /// The URL of `request` at `path`, which must keep that path.
    pub(super) fn url(&self, request: &Request, path: &str) -> Result<Url, RequestError> {
        let question = if request.query.is_empty() { "" } else { "?" };
        match Url::parse(&format!("{}{path}{question}{}", self.origin, request.query)) {
            Ok(url) if url.path() == path => Ok(url),
            _ => Err(RequestError::Path),
        }
    }
}

/// Amazon's S3 endpoint in `region`. Each of its partitions has a domain, and
/// a region that names none of the others is in the first. The SDK also takes
/// `aws-global`, a name for no region; a location records its bucket's own.
fn amazon_endpoint(region: &str) -> Result<Url, StorageError> {
    // One label of a host name: other text could name another host.
    let label = (1..=63).contains(&region.len())
        && !region.starts_with('-')
        && region.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !label {
        return Err(StorageFailure::InvalidConfiguration.with_source("the S3 region is not a name"));
    }
    let domain = match region {
        _ if region.starts_with("cn-") => "amazonaws.com.cn",
        _ if region.starts_with("eusc-") => "amazonaws.eu",
        _ if region.starts_with("us-iso-") => "c2s.ic.gov",
        _ if region.starts_with("us-isob-") => "sc2s.sgov.gov",
        _ if region.starts_with("eu-isoe-") => "cloud.adc-e.uk",
        _ if region.starts_with("us-isof-") => "csp.hci.ic.gov",
        _ => "amazonaws.com",
    };
    Url::parse(&format!("https://s3.{region}.{domain}"))
        .map_err(|error| StorageFailure::InvalidConfiguration.with_source(error))
}

#[cfg(test)]
#[path = "s3_endpoint_tests.rs"]
mod tests;
