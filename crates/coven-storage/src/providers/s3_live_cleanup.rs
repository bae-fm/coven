#![cfg(test)]

//! Cleanup of the certification namespace, including retained versions.
use super::client::Operation;
use super::reply::{each, required, root, value, xml, ReplyError};
use super::request::{Request, RequestError};
use super::uploads::UploadMarker;
use super::*;
use crate::providers::http::ProviderResponse;
use coven_foundation::id_source::StoreId;
use http::Method;

/// Use native listings so completed temporaries and incomplete uploads are both
/// removed, including after an assertion or a provider operation fails.
pub(super) async fn cleanup(storage: &S3Storage, store: StoreId) -> Result<(), StorageError> {
    let prefix = ObjectPrefix::all(store);
    // V1 is probed before writes, so cleanup does not depend on V2 support.
    storage.empty_under(prefix.as_str(), S3Listing::V1).await?;
    match storage.bucket_versioning().await? {
        S3BucketVersioning::Enabled | S3BucketVersioning::Suspended => {
            cleanup_versions(storage, prefix.as_str()).await
        }
        S3BucketVersioning::Disabled | S3BucketVersioning::Unavailable => Ok(()),
    }
}

/// Versioned cleanup must remove both historical bytes and deletion markers.
/// List the entire namespace before deleting so pagination markers stay valid.
pub(super) async fn cleanup_versions(
    storage: &S3Storage,
    prefix: &str,
) -> Result<(), StorageError> {
    let google = storage.client.settings().response_headers == S3ResponseHeaders::Google;
    let mut after = None;
    let mut pages = Pagination::new();
    let mut versions = Vec::new();
    loop {
        let page = storage
            .client
            .send(
                &ListObjectVersions { prefix, after: after.as_ref(), max_keys: None, google },
                None,
            )
            .await?;
        for version in page.versions {
            crate::object_listing::listed_within(&version.key, prefix)?;
            versions.push(version);
        }
        let Some(next) = page.next else {
            break;
        };
        pages.check(&format!("{}/{}", next.key, next.id))?;
        after = Some(next);
    }
    let mut result = Ok(());
    for version in &versions {
        result = crate::transfer::with_cleanup(result, storage.client.send(version, None).await);
    }
    result?;
    let first = ListObjectVersions { prefix, after: None, max_keys: Some("1"), google };
    if !storage.client.send(&first, None).await?.versions.is_empty() {
        return Err(
            StorageFailure::Protocol.with_source("certification left object versions behind")
        );
    }
    Ok(())
}

/// One page of the object versions and deletion markers under `prefix`.
struct ListObjectVersions<'a> {
    prefix: &'a str,
    after: Option<&'a UploadMarker>,
    max_keys: Option<&'static str>,
    /// Ask GCS for its answer in S3's form.
    google: bool,
}

struct VersionsPage {
    versions: Vec<Version>,
    next: Option<UploadMarker>,
}

/// A version of an object, or the marker of its deletion. Sending it deletes it.
struct Version {
    key: String,
    id: String,
}

impl Operation for ListObjectVersions<'_> {
    type Reply = VersionsPage;

    fn request(&self) -> Result<Request, RequestError> {
        Request::bucket(Method::GET)
            .flag("versions")
            .maybe_query("key-marker", self.after.map(|after| after.key.as_str()))
            .maybe_query("max-keys", self.max_keys)
            .query("prefix", self.prefix)
            .maybe_query("version-id-marker", self.after.map(|after| after.id.as_str()))
            .headers(self.google.then_some(("x-goog-interop-list-objects-format", "enabled")))
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<VersionsPage, ReplyError> {
        let document = xml(reply)?;
        let result = root(&document, "ListVersionsResult")?;
        let versions = each(result, "Version")
            .chain(each(result, "DeleteMarker"))
            .map(|version| {
                Ok(Version { key: required(version, "Key")?, id: required(version, "VersionId")? })
            })
            .collect::<Result<_, _>>()?;
        let next = match value(result, "IsTruncated")? {
            true => Some(UploadMarker {
                key: required(result, "NextKeyMarker")?,
                id: required(result, "NextVersionIdMarker")?,
            }),
            false => None,
        };
        Ok(VersionsPage { versions, next })
    }
}

impl Operation for Version {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::object(Method::DELETE, &self.key)?
            .query("x-id", "DeleteObject")
            .query("versionId", &self.id))
    }

    fn read(&self, _: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "s3_live_cleanup_tests.rs"]
mod tests;
