//! Reading an S3 reply: its XML body and its headers. A field that is missing
//! or can't be read is an error that names it.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sdk-s3 1.152.0 (`src/protocol_serde/*.rs` and
//! `src/rest_xml_unwrapped_errors.rs`). Changed for coven: roxmltree reads the
//! XML, one set of functions serves each reply, and a field coven needs is
//! required where the SDK leaves it out of the reply's type.

use crate::providers::http::{http_date, ProviderResponse};
use coven_format::value::StorageTime;
use http::HeaderMap;
use roxmltree::{Document, Node};

/// Why a reply S3 sent can't be used. No variant carries the reply's own text,
/// which can echo credentials.
#[derive(Debug, thiserror::Error)]
pub(super) enum ReplyError {
    #[error("the reply is not text")]
    NotText,
    #[error("the reply is not XML at {0}")]
    NotXml(roxmltree::TextPos),
    #[error("the reply is not a {0}")]
    OtherReply(&'static str),
    #[error("the reply omitted {0}")]
    Omitted(&'static str),
    #[error("the reply's {0} is malformed")]
    Malformed(&'static str),
    #[error("the reply broke off: {0}")]
    BrokeOff(#[source] crate::providers::error_text::WithCauses<reqwest::Error>),
}

/// The reply's body, which must have arrived whole.
pub(super) fn whole(reply: &ProviderResponse) -> Result<&[u8], ReplyError> {
    reply.body().ok_or(ReplyError::Omitted("body"))
}

/// The reply's body as XML.
pub(super) fn xml(reply: &ProviderResponse) -> Result<Document<'_>, ReplyError> {
    let Ok(text) = std::str::from_utf8(whole(reply)?) else {
        return Err(ReplyError::NotText);
    };
    Document::parse(text).map_err(|error| ReplyError::NotXml(error.pos()))
}

/// The root of `document`, which must be named `name`.
pub(super) fn root<'a>(
    document: &'a Document<'_>,
    name: &'static str,
) -> Result<Node<'a, 'a>, ReplyError> {
    let root = document.root_element();
    if root.has_tag_name(name) {
        Ok(root)
    } else {
        Err(ReplyError::OtherReply(name))
    }
}

/// Every element named `name` directly in `node`.
pub(super) fn each<'a>(
    node: Node<'a, 'a>,
    name: &'static str,
) -> impl DoubleEndedIterator<Item = Node<'a, 'a>> {
    node.children().filter(move |child| child.has_tag_name(name))
}

/// The text of the element named `name` in `node`, empty for an empty
/// element. Of several, the last counts, as in the SDK.
pub(super) fn text<'a>(node: Node<'a, 'a>, name: &'static str) -> Option<&'a str> {
    each(node, name).next_back().map(|element| element.text().unwrap_or_default())
}

/// `value`, which must be stated and not empty.
pub(super) fn stated<T: AsRef<str>>(value: Option<T>, name: &'static str) -> Result<T, ReplyError> {
    value.filter(|value| !value.as_ref().is_empty()).ok_or(ReplyError::Omitted(name))
}

/// The text that the element named `name` must have.
pub(super) fn required<'a>(node: Node<'a, 'a>, name: &'static str) -> Result<String, ReplyError> {
    stated(text(node, name), name).map(str::to_owned)
}

/// The value that the element named `name` must have, such as a size.
pub(super) fn value<'a, T: std::str::FromStr>(
    node: Node<'a, 'a>,
    name: &'static str,
) -> Result<T, ReplyError> {
    required(node, name)?.parse().ok().ok_or(ReplyError::Malformed(name))
}

/// The date that the element named `name` must have.
pub(super) fn date<'a>(node: Node<'a, 'a>, name: &'static str) -> Result<StorageTime, ReplyError> {
    crate::providers::http::rfc3339(&required(node, name)?).ok().ok_or(ReplyError::Malformed(name))
}

/// The header `name`, when the reply states it.
pub(super) fn header<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<Option<&'a str>, ReplyError> {
    match headers.get(name) {
        Some(value) => match std::str::from_utf8(value.as_bytes()) {
            Ok(value) => Ok(Some(value)),
            Err(_) => Err(ReplyError::Malformed(name)),
        },
        None => Ok(None),
    }
}

/// The header `name`, which the reply must state.
pub(super) fn required_header<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<&'a str, ReplyError> {
    stated(header(headers, name)?, name)
}

/// The HTTP date that the header `name` must state.
pub(super) fn header_date(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<StorageTime, ReplyError> {
    http_date(required_header(headers, name)?).ok().ok_or(ReplyError::Malformed(name))
}

/// The error a reply states. S3 answers HEAD without a body, so a bodyless
/// 404 has the code its status means.
pub(super) fn error_code(reply: &ProviderResponse) -> Result<Option<String>, ReplyError> {
    if whole(reply)?.is_empty() {
        return Ok((reply.status() == 404).then(|| "NotFound".to_owned()));
    }
    let document = xml(reply)?;
    Ok(text(document.root_element(), "Code").map(str::to_owned))
}

/// Whether a reply of status 200 is an error document. S3 can begin replying
/// before a copy or a completion ends, and find only then that it failed.
pub(super) fn is_error(reply: &ProviderResponse) -> bool {
    reply.body().is_some_and(|body| !body.is_empty())
        && xml(reply).is_ok_and(|document| document.root_element().has_tag_name("Error"))
}

#[cfg(test)]
#[path = "s3_reply_tests.rs"]
mod tests;
