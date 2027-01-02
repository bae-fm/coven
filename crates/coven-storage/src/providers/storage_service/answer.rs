//! What a storage service, or its storage supplier, answered in place of what a
//! request asked for.

use crate::{CloudProvider, RetryAfter, StorageError, StorageFailure};
use coven_service::protocol::{Failed, RateLimit, Refusal};
use std::time::Duration;

/// The service's refusal or failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServiceAnswer {
    Refused(Refusal),
    Failed(Failed),
}

impl std::fmt::Display for ServiceAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => write!(f, "the storage service refused: {refusal:?}"),
            Self::Failed(failed) => write!(f, "the storage service failed: {failed:?}"),
        }
    }
}

impl std::error::Error for ServiceAnswer {}

impl ServiceAnswer {
    /// The wait for each request to the service. A limit of the downloads is
    /// none: the other requests go on.
    pub(crate) fn retry_after(&self) -> Option<RetryAfter> {
        match self {
            Self::Failed(Failed::Limited { limit: RateLimit::Requests, seconds }) => {
                Some(RetryAfter::Wait(Duration::from_secs(u64::from(*seconds))))
            }
            _ => None,
        }
    }
}

impl From<ServiceAnswer> for StorageError {
    fn from(answer: ServiceAnswer) -> Self {
        let failure = match answer {
            ServiceAnswer::Refused(refusal) => match refusal {
                // This device's requests are ones of the protocol, and it signs
                // them: the location's address is another service's.
                Refusal::Malformed | Refusal::NotProven => StorageFailure::Refused,
                Refusal::ClockSkew { .. } => StorageFailure::ClockSkew,
                Refusal::NoLibrary => StorageFailure::ContainerNotFound,
                Refusal::Permit(refusal) => StorageFailure::PermitRefused(refusal),
                Refusal::LibraryExists => StorageFailure::StoreExists,
                Refusal::Stopped(stop) => StorageFailure::Stopped(stop),
                Refusal::NotAdmitted { ended } => StorageFailure::NotAdmitted { ended },
                Refusal::InviteEnded => StorageFailure::InviteEnded,
                Refusal::NotAllowed => StorageFailure::PermissionDenied,
            },
            ServiceAnswer::Failed(failed) => match failed {
                Failed::AlreadyExists => StorageFailure::AlreadyExists,
                Failed::Conflict => StorageFailure::Conflict,
                Failed::NotFound => StorageFailure::NotFound,
                Failed::InvalidRange => StorageFailure::InvalidRange,
                Failed::SessionExpired => StorageFailure::SessionExpired,
                Failed::InvalidPart => StorageFailure::InvalidPart,
                Failed::Full(full) => StorageFailure::StorageFull(full),
                Failed::Limited { .. } => StorageFailure::RateLimited,
                Failed::Unavailable => StorageFailure::Network,
            },
        };
        provider_error(failure, answer)
    }
}

/// A failure of this provider, with its cause.
pub(crate) fn provider_error(
    failure: StorageFailure,
    source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> StorageError {
    StorageError::Provider {
        provider: CloudProvider::StorageService,
        failure,
        source: source.into(),
    }
}

/// The supplier's answer to a request by a signed link, with the code that it
/// names, such as `NoSuchUpload`. Its text stays out of errors.
#[derive(Debug, thiserror::Error)]
#[error("the storage supplier answered {status} {code}")]
pub(crate) struct SupplierAnswer {
    status: u16,
    code: String,
}

impl SupplierAnswer {
    /// Read what `response`, which isn't a success, says.
    pub(crate) async fn of(response: reqwest::Response) -> Result<Self, StorageError> {
        let status = response.status().as_u16();
        let body = response
            .text()
            .await
            .map_err(|error| super::transport(CloudProvider::StorageService, error))?;
        let code = roxmltree::Document::parse(&body)
            .ok()
            .and_then(|answer| {
                let code = answer.descendants().find(|node| node.has_tag_name("Code"))?;
                code.text().map(str::to_owned)
            })
            .filter(|code| code.chars().all(|letter| letter.is_ascii_alphanumeric()))
            .unwrap_or_else(|| String::from("with no code"));
        Ok(Self { status, code })
    }

    pub(crate) fn code(&self) -> &str {
        &self.code
    }

    pub(crate) fn error(self, failure: StorageFailure) -> StorageError {
        provider_error(failure, self)
    }
}
