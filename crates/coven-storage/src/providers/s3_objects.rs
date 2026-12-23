//! The operations on one object: GET, PUT, HEAD, DELETE and copy.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/operation/{get_object,put_object,
//! head_object,delete_object,copy_object}.rs` and their `src/protocol_serde`
//! files). Changed for coven: each operation is one type with the fields coven
//! sets, and HEAD and GET share the reply they have in common.

use super::client::Operation;
use super::object_headers::ObjectHeaders;
use super::reply::{root, whole, xml, ReplyError};
use super::request::{Request, RequestError};
use crate::providers::http::ProviderResponse;
use crate::{ByteProgress, ByteRange, S3Settings};
use http::Method;

/// GetObject. `S3Client::get` sends it, because its body is the object's and
/// arrives as it is read.
pub(super) struct GetObject<'a> {
    pub(super) key: &'a str,
    pub(super) range: Option<ByteRange>,
    pub(super) checksums: bool,
}

impl GetObject<'_> {
    pub(super) fn request(&self) -> Result<Request, RequestError> {
        let range = self.range.map(ByteRange::header);
        Request::object(Method::GET, self.key)?
            .query("x-id", "GetObject")
            .headers(range.as_deref().map(|range| ("range", range)))?
            .checksums(self.checksums)
    }
}

pub(super) struct HeadObject<'a> {
    pub(super) key: &'a str,
    pub(super) checksums: bool,
}

impl Operation for HeadObject<'_> {
    type Reply = ObjectHeaders;

    fn request(&self) -> Result<Request, RequestError> {
        Request::object(Method::HEAD, self.key)?.checksums(self.checksums)
    }

    fn read(
        &self,
        reply: &ProviderResponse,
        settings: &S3Settings,
    ) -> Result<ObjectHeaders, ReplyError> {
        ObjectHeaders::read(reply.headers(), settings)
    }
}

pub(super) struct PutObject<'a> {
    pub(super) key: &'a str,
    pub(super) bytes: &'a [u8],
    pub(super) markers: Markers<'a>,
    /// The service's header for a conditional write, with its value.
    pub(super) condition: Option<(&'static str, &'a str)>,
    pub(super) sent: &'a ByteProgress,
}

/// The markers coven stores with an object, as its user metadata.
#[derive(Clone, Copy, Default)]
pub(super) struct Markers<'a> {
    /// Names the upload that wrote the object, which settles a lost reply.
    pub(super) upload: Option<&'a str>,
    /// The revision of a replaceable object without a native one.
    pub(super) revision: Option<&'a str>,
}

impl<'a> Markers<'a> {
    pub(super) fn headers(self) -> impl Iterator<Item = (&'static str, &'a str)> {
        [("x-amz-meta-coven-upload", self.upload), ("x-amz-meta-coven-revision", self.revision)]
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?)))
    }
}

impl Operation for PutObject<'_> {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::object(Method::PUT, self.key)?
            .query("x-id", "PutObject")
            .headers(self.markers.headers())?
            .headers(self.condition)?
            .object_bytes(self.bytes, self.sent))
    }

    fn read(&self, _: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        Ok(())
    }
}

/// DeleteObject. S3 answers success for an object that isn't there.
pub(super) struct DeleteObject<'a> {
    pub(super) key: &'a str,
}

impl Operation for DeleteObject<'_> {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::object(Method::DELETE, self.key)?.query("x-id", "DeleteObject"))
    }

    fn read(&self, _: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        Ok(())
    }
}

/// CopyObject, within the bucket.
pub(super) struct CopyObject<'a> {
    pub(super) bucket: &'a str,
    pub(super) source: &'a str,
    pub(super) key: &'a str,
    /// The service's header for a condition on the destination, with its value.
    pub(super) condition: (&'static str, &'a str),
}

impl Operation for CopyObject<'_> {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        Request::object(Method::PUT, self.key)?
            .query("x-id", "CopyObject")
            .header("x-amz-copy-source", &format!("/{}/{}", self.bucket, self.source))?
            .headers([self.condition])
    }

    /// A success can come without a body, as in the SDK. A body that isn't a
    /// copy's result, such as a proxy's page, is an error.
    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        if whole(reply)?.is_empty() {
            return Ok(());
        }
        root(&xml(reply)?, "CopyObjectResult").map(drop)
    }
}

#[cfg(test)]
#[path = "s3_objects_tests.rs"]
mod tests;
