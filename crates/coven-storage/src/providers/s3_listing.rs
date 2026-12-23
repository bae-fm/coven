//! One page representation for the two S3 listing protocols.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! `ListObjects` is adapted from aws-sdk-s3 1.152.0
//! (`src/operation/{list_objects,list_objects_v2}.rs` and their
//! `src/protocol_serde` files). Changed for coven: one type sends either
//! protocol, because coven reads the same page from both.
use super::client::Operation;
use super::reply::{date, each, required, root, value, xml, ReplyError};
use super::request::{Request, RequestError};
use super::*;
use crate::providers::http::ProviderResponse;
use coven_format::value::StorageTime;

struct ListObjects<'a> {
    protocol: S3Listing,
    prefix: &'a str,
    delimiter: Option<&'a str>,
    marker: Option<&'a str>,
    max_keys: Option<u32>,
}

pub(super) struct Page {
    pub(super) contents: Vec<ListedObject>,
    pub(super) folders: Vec<String>,
    pub(super) next: Option<String>,
}

pub(super) struct ListedObject {
    pub(super) key: String,
    pub(super) size: u64,
    /// At whole seconds, as HEAD and GET state it. GCS's listings include a
    /// fraction, and listing an immutable object must not change its
    /// publication time.
    pub(super) stored_at: StorageTime,
    pub(super) etag: String,
}

impl Operation for ListObjects<'_> {
    type Reply = Page;

    fn request(&self) -> Result<Request, RequestError> {
        let max_keys = self.max_keys.map(|count| count.to_string());
        let request = Request::bucket(http::Method::GET);
        Ok(match self.protocol {
            S3Listing::V1 => request
                .maybe_query("delimiter", self.delimiter)
                .maybe_query("marker", self.marker)
                .maybe_query("max-keys", max_keys.as_deref())
                .query("prefix", self.prefix),
            S3Listing::V2 => request
                .query("list-type", "2")
                .maybe_query("delimiter", self.delimiter)
                .maybe_query("max-keys", max_keys.as_deref())
                .query("prefix", self.prefix)
                .maybe_query("continuation-token", self.marker),
        })
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<Page, ReplyError> {
        let document = xml(reply)?;
        let result = root(&document, "ListBucketResult")?;
        let contents = each(result, "Contents")
            .map(|object| {
                let stored_at = date(object, "LastModified")?;
                Ok(ListedObject {
                    key: required(object, "Key")?,
                    size: value(object, "Size")?,
                    stored_at: StorageTime::new(stored_at.seconds(), 0)
                        .expect("whole seconds are a storage time"),
                    etag: required(object, "ETag")?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let folders = each(result, "CommonPrefixes")
            .map(|folder| required(folder, "Prefix"))
            .collect::<Result<_, _>>()?;
        let next = if !value(result, "IsTruncated")? {
            None
        } else if self.protocol == S3Listing::V2 {
            Some(required(result, "NextContinuationToken")?)
        } else if self.delimiter.is_some() {
            Some(required(result, "NextMarker")?)
        } else {
            // V1 only promises NextMarker with a delimiter. Otherwise the
            // final object key is the specified continuation marker.
            let last = contents.last().ok_or(ReplyError::Omitted("Contents"))?;
            Some(last.key.clone())
        };
        Ok(Page { contents, folders, next })
    }
}

impl S3Storage {
    pub(super) async fn list_page(
        &self,
        protocol: S3Listing,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<Page, StorageError> {
        let list = ListObjects { protocol, prefix, delimiter, marker, max_keys };
        self.client.send(&list, None).await
    }
}

#[cfg(test)]
#[path = "s3_listing_tests.rs"]
mod tests;
