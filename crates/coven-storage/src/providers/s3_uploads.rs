//! The operations of a multipart upload: starting it, sending and listing its
//! parts, completing and aborting it, and listing a bucket's unfinished ones.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/operation/{create_multipart_upload,
//! upload_part,complete_multipart_upload,abort_multipart_upload,list_parts,
//! list_multipart_uploads}.rs` and their `src/protocol_serde` files) and
//! aws-smithy-xml 0.62.1 (`src/escape.rs`). Changed for coven: each operation
//! is one type with the fields coven sets and reads.

use super::client::Operation;
use super::objects::Markers;
use super::reply::{each, required, required_header, root, value, xml, ReplyError};
use super::request::{Request, RequestError};
use crate::providers::http::ProviderResponse;
use crate::session::S3Part;
use crate::{ByteProgress, S3Settings};
use bytes::Bytes;
use http::Method;

pub(super) struct CreateMultipartUpload<'a> {
    pub(super) key: &'a str,
    pub(super) markers: Markers<'a>,
}

impl Operation for CreateMultipartUpload<'_> {
    /// The upload's id.
    type Reply = String;

    fn request(&self) -> Result<Request, RequestError> {
        Request::object(Method::POST, self.key)?.flag("uploads").headers(self.markers.headers())
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<String, ReplyError> {
        required(root(&xml(reply)?, "InitiateMultipartUploadResult")?, "UploadId")
    }
}

pub(super) struct UploadPart<'a> {
    pub(super) key: &'a str,
    pub(super) upload: &'a str,
    pub(super) number: i32,
    pub(super) bytes: &'a [u8],
    pub(super) sent: &'a ByteProgress,
}

impl Operation for UploadPart<'_> {
    /// The part's ETag, which completes the upload.
    type Reply = String;

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::object(Method::PUT, self.key)?
            .query("x-id", "UploadPart")
            .query("partNumber", &self.number.to_string())
            .upload(self.upload)?
            .object_bytes(self.bytes, self.sent))
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<String, ReplyError> {
        required_header(reply.headers(), "etag").map(str::to_owned)
    }
}

pub(super) struct CompleteMultipartUpload<'a> {
    pub(super) key: &'a str,
    pub(super) upload: &'a str,
    pub(super) parts: &'a [S3Part],
    /// Refuse a destination that already has an object.
    pub(super) create_once: bool,
}

impl Operation for CompleteMultipartUpload<'_> {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        let parts: String = self
            .parts
            .iter()
            .map(|part| {
                format!(
                    "<Part><ETag>{}</ETag><PartNumber>{}</PartNumber></Part>",
                    escaped(&part.etag),
                    part.number
                )
            })
            .collect();
        let body = format!(
            "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             {parts}</CompleteMultipartUpload>"
        );
        Ok(Request::object(Method::POST, self.key)?
            .upload(self.upload)?
            .headers(self.create_once.then_some(("if-none-match", "*")))?
            .body("application/xml", Bytes::from(body)))
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        root(&xml(reply)?, "CompleteMultipartUploadResult").map(drop)
    }
}

/// `text` as an element's text.
fn escaped(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '\'' => escaped.push_str("&apos;"),
            '"' => escaped.push_str("&quot;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            // A reader folds these to a line feed unless they are escaped.
            '\r' | '\n' | '\u{85}' | '\u{2028}' => {
                escaped.push_str(&format!("&#x{:X};", u32::from(character)));
            }
            _ => escaped.push(character),
        }
    }
    escaped
}

pub(super) struct AbortMultipartUpload<'a> {
    pub(super) key: &'a str,
    pub(super) upload: &'a str,
}

impl Operation for AbortMultipartUpload<'_> {
    type Reply = ();

    fn request(&self) -> Result<Request, RequestError> {
        Request::object(Method::DELETE, self.key)?
            .query("x-id", "AbortMultipartUpload")
            .upload(self.upload)
    }

    fn read(&self, _: &ProviderResponse, _: &S3Settings) -> Result<(), ReplyError> {
        Ok(())
    }
}

/// One page of the parts an upload has, by number.
pub(super) struct ListParts<'a> {
    pub(super) key: &'a str,
    pub(super) upload: &'a str,
    pub(super) marker: Option<&'a str>,
}

pub(super) struct PartsPage {
    pub(super) parts: Vec<S3Part>,
    /// Where the next page starts, when one follows.
    pub(super) next: Option<String>,
}

impl Operation for ListParts<'_> {
    type Reply = PartsPage;

    fn request(&self) -> Result<Request, RequestError> {
        Request::object(Method::GET, self.key)?
            .query("x-id", "ListParts")
            .maybe_query("part-number-marker", self.marker)
            .upload(self.upload)
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<PartsPage, ReplyError> {
        let document = xml(reply)?;
        let result = root(&document, "ListPartsResult")?;
        let parts = each(result, "Part")
            .map(|part| {
                Ok(S3Part {
                    number: value(part, "PartNumber")?,
                    size: value(part, "Size")?,
                    etag: required(part, "ETag")?,
                })
            })
            .collect::<Result<_, _>>()?;
        let next = match value(result, "IsTruncated")? {
            true => Some(required(result, "NextPartNumberMarker")?),
            false => None,
        };
        Ok(PartsPage { parts, next })
    }
}

/// One page of the bucket's unfinished uploads whose keys start with `prefix`.
pub(super) struct ListMultipartUploads<'a> {
    pub(super) prefix: &'a str,
    pub(super) after: Option<&'a UploadMarker>,
}

/// Where a page of unfinished uploads starts: after this upload.
pub(super) struct UploadMarker {
    pub(super) key: String,
    pub(super) id: String,
}

pub(super) struct UploadsPage {
    /// Each upload's key and id.
    pub(super) uploads: Vec<(String, String)>,
    /// Where the next page starts, when one follows.
    pub(super) next: Option<UploadMarker>,
}

impl Operation for ListMultipartUploads<'_> {
    type Reply = UploadsPage;

    fn request(&self) -> Result<Request, RequestError> {
        Ok(Request::bucket(Method::GET)
            .flag("uploads")
            .maybe_query("key-marker", self.after.map(|after| after.key.as_str()))
            .query("prefix", self.prefix)
            .maybe_query("upload-id-marker", self.after.map(|after| after.id.as_str())))
    }

    fn read(&self, reply: &ProviderResponse, _: &S3Settings) -> Result<UploadsPage, ReplyError> {
        let document = xml(reply)?;
        let result = root(&document, "ListMultipartUploadsResult")?;
        let uploads = each(result, "Upload")
            .map(|upload| Ok((required(upload, "Key")?, required(upload, "UploadId")?)))
            .collect::<Result<_, _>>()?;
        let next = match value(result, "IsTruncated")? {
            true => Some(UploadMarker {
                key: required(result, "NextKeyMarker")?,
                id: required(result, "NextUploadIdMarker")?,
            }),
            false => None,
        };
        Ok(UploadsPage { uploads, next })
    }
}

#[cfg(test)]
#[path = "s3_uploads_tests.rs"]
mod tests;
