//! What an S3 failure means for coven, by the code and status S3 answered
//! with. The shared schedule retries `Network` and `RateLimited` (§6.7).
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! The codes and statuses that invite a retry are those of aws-runtime 1.10.0
//! (`src/retries/classifiers.rs`), aws-smithy-runtime 1.16.0
//! (`src/client/retries/classifiers.rs`) and the errors aws-sdk-s3 1.152.0
//! marks. Changed for coven: they classify a failure, and coven's own schedule
//! decides the wait.

use super::reply::{error_code, ReplyError};
use crate::providers::http::{fixed_word, ProviderResponse};
use crate::{CloudProvider, RetryAfter, StorageError, StorageFailure};
use std::{fmt, time::Duration};

/// S3's refusal of a request, as `reply` states it.
pub(super) fn refused(reply: ProviderResponse) -> StorageError {
    match error_code(&reply) {
        Ok(code) => {
            let failure = service_failure(code.as_deref(), reply.status());
            answered(failure, S3ResponseError { reply, code, unread: None })
        }
        // A body that isn't S3's XML, such as a load balancer's or proxy's
        // page, still says what happened when its status does by itself.
        Err(unread) => {
            let failure = status_answer(reply.status()).unwrap_or(StorageFailure::Protocol);
            failed(reply, failure, unread)
        }
    }
}

/// S3's refusal of this device's clock, which a corrected signing time did
/// not settle (§20.7). HEAD's has no body, so no code names it.
pub(super) fn clock_refused(reply: ProviderResponse) -> StorageError {
    let code = error_code(&reply).ok().flatten();
    answered(StorageFailure::ClockSkew, S3ResponseError { reply, code, unread: None })
}

/// `failure`: `unread` says what of `reply` can't be read.
pub(super) fn failed(
    reply: ProviderResponse,
    failure: StorageFailure,
    unread: ReplyError,
) -> StorageError {
    answered(failure, S3ResponseError { reply, code: None, unread: Some(unread) })
}

fn answered(failure: StorageFailure, source: S3ResponseError) -> StorageError {
    StorageError::Provider { provider: CloudProvider::S3, failure, source: Box::new(source) }
}

/// The reply behind an S3 adapter error, when one arrived.
fn response<'a>(source: &'a (dyn std::error::Error + 'static)) -> Option<&'a S3ResponseError> {
    source.downcast_ref()
}

fn native(error: &StorageError) -> Option<&S3ResponseError> {
    match error {
        StorageError::Provider { source, .. } => response(source.as_ref()),
        _ => None,
    }
}

/// The native HTTP status behind an S3 adapter error, when a reply arrived.
pub(super) fn native_status(error: &StorageError) -> Option<u16> {
    native(error).map(|error| error.reply.status())
}

/// The code S3 refused the request with, when it stated one.
pub(super) fn native_code(error: &StorageError) -> Option<&str> {
    native(error)?.code.as_deref()
}

/// The status of the reply behind an S3 failure's native cause, if one arrived.
pub(crate) fn response_status(source: &(dyn std::error::Error + 'static)) -> Option<u16> {
    response(source).map(|error| error.reply.status())
}

/// The wait an S3 reply asked for: Amazon's own header in milliseconds, which
/// the SDK reads, or the standard one.
pub(crate) fn response_retry_after(
    source: &(dyn std::error::Error + 'static),
) -> Option<RetryAfter> {
    let reply = &response(source)?.reply;
    let standard = reply.retry_after(CloudProvider::S3);
    let Some(value) = reply.headers().get("x-amz-retry-after") else {
        return standard;
    };
    match value.to_str().map(|value| value.trim().parse()) {
        Ok(Ok(milliseconds)) => Some(RetryAfter::Wait(Duration::from_millis(milliseconds))),
        _ => {
            // Without the value: a reply can echo credentials.
            tracing::warn!("S3 asked for a wait in x-amz-retry-after that can't be read");
            // The service still asked for a wait.
            standard.or(Some(RetryAfter::NoTimeBasis))
        }
    }
}

fn service_failure(code: Option<&str>, status: u16) -> StorageFailure {
    match code {
        Some(
            "InvalidAccessKeyId"
            | "SignatureDoesNotMatch"
            | "InvalidToken"
            | "ExpiredToken"
            | "InvalidClientTokenId",
        ) => StorageFailure::Authentication,
        Some("AccessDenied" | "AllAccessDisabled" | "AccountProblem") => {
            StorageFailure::PermissionDenied
        }
        Some("RequestTimeTooSkewed") => StorageFailure::ClockSkew,
        Some("NoSuchBucket") => StorageFailure::ContainerNotFound,
        Some("NoSuchKey" | "NotFound") => StorageFailure::NotFound,
        Some("NoSuchUpload") => StorageFailure::SessionExpired,
        Some("PreconditionFailed") => StorageFailure::AlreadyExists,
        Some("ConditionalRequestConflict" | "OperationAborted" | "ConcurrentModification") => {
            StorageFailure::Conflict
        }
        // The SDK's throttling codes.
        Some(
            "Throttling"
            | "ThrottlingException"
            | "ThrottledException"
            | "RequestThrottledException"
            | "TooManyRequestsException"
            | "ProvisionedThroughputExceededException"
            | "TransactionInProgressException"
            | "RequestLimitExceeded"
            | "BandwidthLimitExceeded"
            | "LimitExceededException"
            | "RequestThrottled"
            | "SlowDown"
            | "PriorRequestNotComplete"
            | "EC2ThrottledException",
        ) => StorageFailure::RateLimited,
        Some(
            "PermanentRedirect"
            | "AuthorizationHeaderMalformed"
            | "IncorrectEndpoint"
            | "IllegalLocationConstraintException",
        ) => StorageFailure::RegionMismatch,
        Some("OverQuota" | "QuotaExceeded" | "InsufficientStorage") => {
            StorageFailure::QuotaExceeded
        }
        // The SDK's transient codes, and the 503 S3 names. S3 can answer a
        // copy or a multipart completion with status 200 and one of these,
        // once it has begun replying: the code says what the status would
        // have (§20.6).
        Some(
            "RequestTimeout" | "RequestTimeoutException" | "InternalError" | "ServiceUnavailable",
        ) => StorageFailure::Network,
        Some("InvalidObjectState") => StorageFailure::Refused,
        Some("InvalidRange") => StorageFailure::InvalidRange,
        _ => status_answer(status).unwrap_or(match status {
            401 => StorageFailure::Authentication,
            403 => StorageFailure::PermissionDenied,
            404 => StorageFailure::NotFound,
            412 => StorageFailure::AlreadyExists,
            500..=599 => StorageFailure::Network,
            _ => StorageFailure::Refused,
        }),
    }
}

/// What a reply's status says by itself, whatever its body: the server
/// failed or timed out, asks for a later retry, or has no space left. Any
/// other status, such as a 501 naming an API the service lacks (E.9), means
/// something only in a body S3 wrote.
pub(super) fn status_answer(status: u16) -> Option<StorageFailure> {
    match status {
        429 => Some(StorageFailure::RateLimited),
        507 => Some(StorageFailure::QuotaExceeded),
        408 | 500 | 502..=504 => Some(StorageFailure::Network),
        _ => None,
    }
}

/// An S3 failure that got a reply. The reply can echo credentials in its
/// message or body, so this prints its HTTP status, a code of S3's fixed
/// vocabulary and what of it can't be read; `reply` keeps the bytes.
pub(super) struct S3ResponseError {
    reply: ProviderResponse,
    code: Option<String>,
    unread: Option<ReplyError>,
}

impl fmt::Debug for S3ResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("S3ResponseError").field(&format_args!("{self}")).finish()
    }
}

impl fmt::Display for S3ResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "S3 answered HTTP {}", self.reply.status())?;
        if let Some(code) = self.code.as_deref().and_then(fixed_word) {
            write!(f, " ({code})")?;
        }
        if let Some(unread) = &self.unread {
            write!(f, ", but {unread}")?;
        }
        Ok(())
    }
}

impl std::error::Error for S3ResponseError {
    /// The provider's original reply, as another provider's failure has it.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.reply)
    }
}
