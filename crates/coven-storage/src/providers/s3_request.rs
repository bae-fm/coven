//! One S3 request before it is signed: its method, the object or bucket it is
//! about, its query, its headers and its body.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/operation/*.rs`, the parts that write
//! a request's path, query and headers). Changed for coven: one type that each
//! operation fills, in place of a builder for each. The SDK's own headers
//! (`x-amz-user-agent`, `amz-sdk-invocation-id` and `amz-sdk-request`) are
//! left out, because they report Amazon's client and its retries, and this is
//! neither.

use crate::{ByteProgress, StorageError, StorageFailure};
use bytes::Bytes;
use coven_crypto::{s3_path_encoded, s3_query_encoded};
use http::{header::CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, Method};

/// Why a request can't be sent as it was asked for.
#[derive(Debug, thiserror::Error)]
pub(super) enum RequestError {
    /// The SDK refuses an empty key or upload id too: without it the path or
    /// query names the bucket, and the request does something else.
    #[error("the S3 request names no {0}")]
    Empty(&'static str),
    #[error("the S3 request's {0} header has characters a header can't carry")]
    Header(&'static str),
    /// A `.` or `..` segment, which every URL parser folds away: the request
    /// would name another object than the one signed.
    #[error("the S3 request's path can't be sent as it is written")]
    Path,
    #[error("the S3 request can't be signed: {0}")]
    Time(#[from] coven_crypto::UnsignableTime),
}

impl From<RequestError> for StorageError {
    fn from(error: RequestError) -> Self {
        StorageFailure::InvalidConfiguration.with_source(error)
    }
}

pub(super) struct Request {
    pub(super) method: Method,
    /// The object's key, encoded; empty for a request about the bucket.
    pub(super) key: String,
    pub(super) query: String,
    pub(super) headers: HeaderMap,
    pub(super) body: Bytes,
    /// Hears the body's bytes as the connection takes them.
    pub(super) sent: ByteProgress,
}

impl Request {
    /// A request about the bucket.
    pub(super) fn bucket(method: Method) -> Self {
        Self {
            method,
            key: String::new(),
            query: String::new(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
            sent: ByteProgress::unread(),
        }
    }

    /// A request about the object at `key`.
    pub(super) fn object(method: Method, key: &str) -> Result<Self, RequestError> {
        if key.is_empty() {
            return Err(RequestError::Empty("object key"));
        }
        Ok(Self { key: s3_path_encoded(key), ..Self::bucket(method) })
    }

    /// Add a query name that takes no value, such as `uploads`.
    pub(super) fn flag(mut self, name: &'static str) -> Self {
        if !self.query.is_empty() {
            self.query.push('&');
        }
        self.query.push_str(name);
        self
    }

    /// Add a query name with its value.
    pub(super) fn query(self, name: &'static str, value: &str) -> Self {
        let mut request = self.flag(name);
        request.query.push('=');
        request.query.push_str(&s3_query_encoded(value));
        request
    }

    /// Add a query name when it has a value.
    pub(super) fn maybe_query(self, name: &'static str, value: Option<&str>) -> Self {
        match value {
            Some(value) => self.query(name, value),
            None => self,
        }
    }

    /// Name the multipart upload the request is about.
    pub(super) fn upload(self, id: &str) -> Result<Self, RequestError> {
        if id.is_empty() {
            return Err(RequestError::Empty("upload id"));
        }
        Ok(self.query("uploadId", id))
    }

    /// Set a header, by its lowercase name. The signature covers a header as
    /// text, so a value outside ASCII is refused too.
    pub(super) fn header(mut self, name: &'static str, value: &str) -> Result<Self, RequestError> {
        let value = match HeaderValue::from_str(value) {
            Ok(value) if value.to_str().is_ok() => value,
            _ => return Err(RequestError::Header(name)),
        };
        self.headers.insert(HeaderName::from_static(name), value);
        Ok(self)
    }

    /// Set each of `headers`.
    pub(super) fn headers<'a>(
        self,
        headers: impl IntoIterator<Item = (&'static str, &'a str)>,
    ) -> Result<Self, RequestError> {
        headers.into_iter().try_fold(self, |request, (name, value)| request.header(name, value))
    }

    /// Ask for the object's checksums in the reply.
    pub(super) fn checksums(self, asked: bool) -> Result<Self, RequestError> {
        self.headers(asked.then_some(("x-amz-checksum-mode", "ENABLED")))
    }

    /// Send `body` as `content_type`.
    pub(super) fn body(mut self, content_type: &'static str, body: Bytes) -> Self {
        self.headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        self.body = body;
        self
    }

    /// Send an object's bytes, which `sent` hears go.
    pub(super) fn object_bytes(self, bytes: &[u8], sent: &ByteProgress) -> Self {
        let mut request = self.body("application/octet-stream", Bytes::copy_from_slice(bytes));
        request.sent = sent.clone();
        request
    }
}

#[cfg(test)]
#[path = "s3_request_tests.rs"]
mod tests;
