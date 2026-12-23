//! An object's bytes as S3 sends them, checked at their end against the
//! checksum the reply stated. The HTTP connection fails a body that ends short
//! of its `Content-Length`, so nothing here counts its bytes.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-smithy-checksums 0.65.0 (`src/body/validate.rs`) and
//! aws-sdk-s3 1.152.0 (`src/http_response_checksum.rs`). Changed for coven:
//! the check runs as the bytes are read.

use super::object_headers::{ObjectHeaders, StatedChecksum};
use super::reply::ReplyError;
use crate::providers::http_body::HttpBody;
use crate::{CloudProvider, ObjectBody, StorageError, StorageFailure};
use base64::Engine as _;
use coven_crypto::{ChecksumAlgorithm, ChecksumHasher};

pub(super) struct S3Body {
    body: HttpBody,
    /// Taken once the body has ended.
    check: Option<Check>,
}

/// The check of a body against the checksum its reply stated.
pub(super) struct Check {
    algorithm: ChecksumAlgorithm,
    hasher: ChecksumHasher,
    stated: Vec<u8>,
}

/// The bytes that arrived are not the ones the service stated.
#[derive(Debug, thiserror::Error)]
#[error("the body does not match the {algorithm:?} checksum S3 stated")]
pub(super) struct ChecksumMismatch {
    algorithm: ChecksumAlgorithm,
}

impl Check {
    /// The check of a body whose reply stated `headers`, when they state a
    /// checksum that a body has.
    pub(super) fn of(headers: &ObjectHeaders) -> Result<Option<Self>, ReplyError> {
        let Some(StatedChecksum { header, algorithm, value }) = headers.checksums.first() else {
            return Ok(None);
        };
        let algorithm = *algorithm;
        if is_of_parts(value) {
            tracing::debug!(?algorithm, value, "S3 stated a checksum that covers no whole body");
            return Ok(None);
        }
        let Ok(stated) = base64::engine::general_purpose::STANDARD.decode(value) else {
            return Err(ReplyError::Malformed(header));
        };
        Ok(Some(Self { algorithm, hasher: ChecksumHasher::new(algorithm), stated }))
    }
}

/// Whether `checksum` is a multipart object's: the checksum of its parts'
/// checksums and their count, such as `Bz9m8A==-3`. No body has it.
fn is_of_parts(checksum: &str) -> bool {
    checksum.rsplit_once('-').is_some_and(|(_, count)| {
        !count.is_empty() && count.bytes().all(|digit| digit.is_ascii_digit())
    })
}

impl S3Body {
    /// The body of `response`, checked by `check` once it has ended.
    pub(super) fn new(response: reqwest::Response, check: Option<Check>) -> Self {
        Self { body: HttpBody::new(CloudProvider::S3, response), check }
    }

    /// Every byte of the body.
    pub(super) async fn read_to_end(mut self) -> Result<Vec<u8>, StorageError> {
        let mut bytes = Vec::new();
        let mut chunk = vec![0; 16 * 1024];
        loop {
            match self.read(&mut chunk).await? {
                0 => return Ok(bytes),
                count => bytes.extend_from_slice(&chunk[..count]),
            }
        }
    }
}

#[async_trait::async_trait]
impl ObjectBody for S3Body {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        let count = self.body.read(output).await?;
        if count > 0 {
            if let Some(check) = &mut self.check {
                check.hasher.update(&output[..count]);
            }
        } else if !output.is_empty() {
            if let Some(Check { algorithm, hasher, stated }) = self.check.take() {
                if hasher.finish() != stated {
                    return Err(StorageError::Provider {
                        provider: CloudProvider::S3,
                        failure: StorageFailure::Network,
                        source: Box::new(ChecksumMismatch { algorithm }),
                    });
                }
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
#[path = "s3_body_tests.rs"]
mod tests;
