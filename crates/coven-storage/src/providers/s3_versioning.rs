//! Bucket versioning is owner-controlled state, not a detected adapter setting.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! `GetBucketVersioning` is adapted from aws-sdk-s3 1.152.0
//! (`src/operation/get_bucket_versioning.rs` and its `src/protocol_serde`
//! file). Changed for coven: a status it doesn't know is an error.
use super::client::Operation;
use super::reply::{root, text, xml, ReplyError};
use super::request::{Request, RequestError};
use super::*;
use crate::providers::http::ProviderResponse;
use std::sync::Arc;

struct GetBucketVersioning;

impl Operation for GetBucketVersioning {
    type Reply = S3BucketVersioning;

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::bucket(http::Method::GET).flag("versioning"))
    }

    fn read(
        &self,
        reply: &ProviderResponse,
        _: &S3Settings,
    ) -> Result<S3BucketVersioning, ReplyError> {
        let document = xml(reply)?;
        match text(root(&document, "VersioningConfiguration")?, "Status") {
            // S3 states no status for a bucket that never had versioning.
            None => Ok(S3BucketVersioning::Disabled),
            Some("Enabled") => Ok(S3BucketVersioning::Enabled),
            Some("Suspended") => Ok(S3BucketVersioning::Suspended),
            Some(_) => Err(ReplyError::Malformed("Status")),
        }
    }
}

/// A refused or unimplemented read leaves the state unknown. Transport and
/// malformed-response errors fail detection instead of producing an observation.
pub(super) fn unknown(error: &StorageError) -> bool {
    matches!(error.failure(), StorageFailure::PermissionDenied | StorageFailure::Refused)
        || unimplemented(error)
}

fn unimplemented(error: &StorageError) -> bool {
    // A malformed 501 reply is a protocol error, not an API observation.
    error.failure() == StorageFailure::Network && error::native_status(error) == Some(501)
}

impl S3Storage {
    pub(super) async fn bucket_versioning(&self) -> Result<S3BucketVersioning, StorageError> {
        let error = match self.client.send(&GetBucketVersioning, None).await {
            Ok(state) => return Ok(state),
            Err(error) => error,
        };
        // R2 has no object versioning and no GetBucketVersioning API.
        // Only its authoritative hosted endpoint establishes that fact;
        // selecting its name at an arbitrary endpoint does not.
        let StorageConfig::S3 { endpoint, .. } = &self.config else { unreachable!() };
        let hosted_r2 = endpoint
            .as_ref()
            .and_then(profile::CataloguedProfile::hosting)
            .is_some_and(|profile| profile.name == S3ProfileName::R2);
        if hosted_r2
            && (error.failure() == StorageFailure::PermissionDenied || unimplemented(&error))
        {
            tracing::debug!(cause = %error, "R2 has no object-versioning API");
            Ok(S3BucketVersioning::Unavailable)
        } else {
            Err(error)
        }
    }
}

/// Whether the selected profile holds certification with versioning enabled,
/// which lets setup proceed when the versioning read is refused.
pub(super) fn certified(
    endpoint: Option<&url::Url>,
    profile: Option<&S3Profile>,
) -> Result<bool, StorageError> {
    Ok(matches!(
        profile::select(endpoint, profile)?,
        profile::Selected::Catalogued(profile::CataloguedProfile {
            versioned_buckets: profile::Certification::Passed { .. },
            ..
        })
    ))
}

pub(crate) fn check(
    endpoint: Option<&url::Url>,
    profile: Option<&S3Profile>,
    versioning: &Result<S3BucketVersioning, Arc<StorageError>>,
) -> Result<(), StorageCheckError> {
    let certified = certified(endpoint, profile)?;
    match versioning {
        Ok(S3BucketVersioning::Disabled | S3BucketVersioning::Unavailable) => Ok(()),
        Ok(state) if !certified => {
            Err(StorageCheckError::S3VersioningUnsupported { state: *state })
        }
        Err(source) if !certified => {
            Err(StorageCheckError::S3VersioningUnknown { source: source.clone() })
        }
        Err(source) => {
            tracing::warn!(cause = %source, "S3 versioning unknown; profile certified with versioning enabled");
            Ok(())
        }
        Ok(_) => Ok(()),
    }
}
