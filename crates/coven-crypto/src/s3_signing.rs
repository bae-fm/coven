//! The V4 signature that authenticates an S3 request (§20.7): Amazon's, and
//! Google's for its XML API. The two build one canonical request, chain one
//! signing key and state one `authorization` header; they differ in names and
//! in which headers they sign.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-sigv4 1.6.0 (`src/http_request/canonical_request.rs`,
//! `src/http_request/sign.rs` and `src/sign/v4.rs`) and aws-smithy-http 0.64.1
//! (`src/label.rs`, `src/query.rs` and `src/urlencode.rs`). Changed for coven:
//! S3's settings are fixed (paths encoded once and never normalized, the
//! payload hash sent as a header), Google's signature shares the code, a signed
//! link (`sign_s3_link`) is Amazon's alone, and session tokens and streamed
//! payloads are left out.

use crate::SecretText;
use hmac::{Hmac, KeyInit, Mac};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

/// The characters V4 percent-encodes in a query's names and values.
const QUERY: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'/')
    .add(b':')
    .add(b',')
    .add(b'?')
    .add(b'#')
    .add(b'[')
    .add(b']')
    .add(b'{')
    .add(b'}')
    .add(b'|')
    .add(b'@')
    .add(b'!')
    .add(b'$')
    .add(b'&')
    .add(b'\'')
    .add(b'(')
    .add(b')')
    .add(b'*')
    .add(b'+')
    .add(b';')
    .add(b'=')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'"')
    .add(b'^')
    .add(b'`')
    .add(b'\\');

/// The characters V4 percent-encodes in a path: a query's, less the slash
/// between its segments.
const PATH: &AsciiSet = &QUERY.remove(b'/');

/// `text` as one name or value of a signed request's query.
pub fn s3_query_encoded(text: &str) -> String {
    utf8_percent_encode(text, QUERY).to_string()
}

/// `text` as a signed request's path, its slashes kept.
pub fn s3_path_encoded(text: &str) -> String {
    utf8_percent_encode(text, PATH).to_string()
}

/// Whose V4 signature a service checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3Signature {
    /// Amazon's `AWS4-HMAC-SHA256`, which signs each header but the user agent.
    Amazon,
    /// Google's `GOOG4-HMAC-SHA256` for interoperability keys, which signs the
    /// host, the content headers and Google's extension headers.
    Google,
}

/// The access key and region a request is signed with.
pub struct S3SigningKey<'a> {
    /// The public access key id.
    pub access_key_id: &'a str,
    /// The secret of that key.
    pub secret: &'a SecretText,
    /// The bucket's region.
    pub region: &'a str,
}

/// A request as its signature covers it, exactly as it is sent.
pub struct S3SignedRequest<'a> {
    /// The HTTP method.
    pub method: &'a str,
    /// The host, with its port unless that is the scheme's own.
    pub host: &'a str,
    /// The path, encoded by `s3_path_encoded`.
    pub path: &'a str,
    /// The query, its names and values encoded by `s3_query_encoded`.
    pub query: &'a str,
    /// Every header set so far, by its lowercase name, without the host.
    pub headers: Vec<(&'a str, &'a str)>,
    /// The body.
    pub body: &'a [u8],
}

/// The signing time has no four-digit year, which a V4 date needs.
#[derive(Debug, thiserror::Error)]
#[error("the device's clock is outside the years a signature can state")]
pub struct UnsignableTime;

/// The three headers that authenticate `request` when sent with it: its date,
/// its payload's SHA-256 and its authorization.
pub fn sign_s3_request(
    signature: S3Signature,
    key: &S3SigningKey<'_>,
    time: SystemTime,
    request: &S3SignedRequest<'_>,
) -> Result<[(&'static str, String); 3], UnsignableTime> {
    let scheme = signature.scheme();
    let date = date_time(time).ok_or(UnsignableTime)?;
    let payload = hex::encode(Sha256::digest(request.body));
    let mut headers = request.headers.clone();
    headers.extend([
        ("host", request.host),
        (scheme.date_header, &date),
        (scheme.payload_header, &payload),
    ]);
    let canonical = CanonicalRequest::new(scheme, request, &headers, &payload);
    let authorization = scheme.authorization(key, &date, &canonical);
    Ok([
        (scheme.date_header, date),
        (scheme.payload_header, payload),
        ("authorization", authorization),
    ])
}

/// A request that whoever has its link can send until the link ends (§20.11).
pub struct S3Link<'a> {
    /// The HTTP method.
    pub method: &'a str,
    /// The host, with its port unless that is the scheme's own.
    pub host: &'a str,
    /// The path, encoded by `s3_path_encoded`.
    pub path: &'a str,
    /// The query, its names and values encoded by `s3_query_encoded`.
    pub query: &'a str,
    /// The headers, by lowercase name, without the host, that the request has
    /// to send with exactly these values.
    pub headers: Vec<(&'a str, &'a str)>,
    /// How many seconds after its signing the link ends.
    pub seconds: u32,
}

/// The query, `link`'s own included, that makes `link` a signed request: a
/// request with another method, path, query or value of a header it names is
/// refused. The body is not in it: a link states a body's content by naming
/// the header with the content's checksum.
pub fn sign_s3_link(
    key: &S3SigningKey<'_>,
    time: SystemTime,
    link: &S3Link<'_>,
) -> Result<String, UnsignableTime> {
    let date = date_time(time).ok_or(UnsignableTime)?;
    let mut headers = link.headers.clone();
    headers.push(("host", link.host));
    let mut names: Vec<&str> = headers.iter().map(|(name, _)| *name).collect();
    names.sort_unstable();
    let credential = format!("{}/{}", key.access_key_id, AMAZON.scope(key, &date));
    let mut query = link.query.to_owned();
    for (name, value) in [
        ("X-Amz-Algorithm", AMAZON.algorithm),
        ("X-Amz-Credential", &credential),
        ("X-Amz-Date", &date),
        ("X-Amz-Expires", &link.seconds.to_string()),
        ("X-Amz-SignedHeaders", &names.join(";")),
    ] {
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str(&format!("{name}={}", s3_query_encoded(value)));
    }
    let request = S3SignedRequest {
        method: link.method,
        host: link.host,
        path: link.path,
        query: &query,
        headers: Vec::new(),
        body: &[],
    };
    let canonical = CanonicalRequest::new(&AMAZON, &request, &headers, "UNSIGNED-PAYLOAD");
    let signature = AMAZON.signature(key, &date, &canonical);
    Ok(format!("{query}&X-Amz-Signature={signature}"))
}

/// What tells one V4 signature from another.
struct Scheme {
    algorithm: &'static str,
    /// Put before the secret to make the first signing key.
    secret_prefix: &'static str,
    service: &'static str,
    /// The credential scope's last part.
    terminator: &'static str,
    date_header: &'static str,
    payload_header: &'static str,
    signs: fn(&str) -> bool,
}

const AMAZON: Scheme = Scheme {
    algorithm: "AWS4-HMAC-SHA256",
    secret_prefix: "AWS4",
    service: "s3",
    terminator: "aws4_request",
    date_header: "x-amz-date",
    payload_header: "x-amz-content-sha256",
    // A proxy may change it.
    signs: |name| name != "user-agent",
};

const GOOGLE: Scheme = Scheme {
    algorithm: "GOOG4-HMAC-SHA256",
    secret_prefix: "GOOG4",
    service: "storage",
    terminator: "goog4_request",
    date_header: "x-goog-date",
    payload_header: "x-goog-content-sha256",
    signs: |name| {
        matches!(name, "host" | "content-type" | "content-md5") || name.starts_with("x-goog-")
    },
};

impl S3Signature {
    fn scheme(self) -> &'static Scheme {
        match self {
            Self::Amazon => &AMAZON,
            Self::Google => &GOOGLE,
        }
    }
}

impl Scheme {
    /// The `authorization` header of a request signed at `date`.
    fn authorization(
        &self,
        key: &S3SigningKey<'_>,
        date: &str,
        request: &CanonicalRequest,
    ) -> String {
        format!(
            "{} Credential={}/{}, SignedHeaders={}, Signature={}",
            self.algorithm,
            key.access_key_id,
            self.scope(key, date),
            request.signed_headers,
            self.signature(key, date, request)
        )
    }

    /// The credential's scope on the day of `date`.
    fn scope(&self, key: &S3SigningKey<'_>, date: &str) -> String {
        format!("{}/{}/{}/{}", &date[..8], key.region, self.service, self.terminator)
    }

    /// The signature of a request signed at `date`.
    fn signature(&self, key: &S3SigningKey<'_>, date: &str, request: &CanonicalRequest) -> String {
        let to_sign = format!(
            "{}\n{date}\n{}\n{}",
            self.algorithm,
            self.scope(key, date),
            hex::encode(Sha256::digest(request.text.as_bytes()))
        );
        let secret = Zeroizing::new(format!("{}{}", self.secret_prefix, key.secret.as_str()));
        // The signing key: an HMAC chained through each part of the scope.
        // Every key of the chain is erased on drop.
        let mut signing = hmac(secret.as_bytes(), &date.as_bytes()[..8]);
        for part in [key.region, self.service, self.terminator] {
            signing = hmac(signing.as_ref(), part.as_bytes());
        }
        hex::encode(hmac(signing.as_ref(), to_sign.as_bytes()).as_ref())
    }
}

fn hmac(key: &[u8], bytes: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(bytes);
    Zeroizing::new(mac.finalize().into_bytes().into())
}

/// A request in the one form both sides hash.
struct CanonicalRequest {
    text: String,
    /// The names of the headers in it, joined by semicolons.
    signed_headers: String,
}

impl CanonicalRequest {
    fn new(
        scheme: &Scheme,
        request: &S3SignedRequest<'_>,
        headers: &[(&str, &str)],
        payload_hash: &str,
    ) -> Self {
        // Headers sort by name; one sent more than once is one entry, its
        // values joined in the order they are sent.
        let mut signed = BTreeMap::<&str, String>::new();
        for (name, value) in headers.iter().filter(|(name, _)| (scheme.signs)(name)) {
            let value = trimmed(value);
            signed
                .entry(name)
                .and_modify(|values| {
                    values.push(',');
                    values.push_str(&value);
                })
                .or_insert(value);
        }
        let signed_headers = signed.keys().copied().collect::<Vec<_>>().join(";");
        let headers: String =
            signed.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
        // A name sent without a value is signed with an empty one.
        let mut query: Vec<(&str, &str)> = request
            .query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
            .collect();
        query.sort_unstable();
        let query = query.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>();
        let text = format!(
            "{}\n{}\n{}\n{headers}\n{signed_headers}\n{payload_hash}",
            request.method,
            request.path,
            query.join("&"),
        );
        Self { text, signed_headers }
    }
}

/// A header's value without the spaces around it, and with one space for each
/// run of them. V4 changes no other white space.
fn trimmed(value: &str) -> String {
    let mut trimmed = String::with_capacity(value.len());
    for word in value.split(' ').filter(|word| !word.is_empty()) {
        if !trimmed.is_empty() {
            trimmed.push(' ');
        }
        trimmed.push_str(word);
    }
    trimmed
}

/// `time` as V4 states it, such as `20150830T123600Z`.
fn date_time(time: SystemTime) -> Option<String> {
    let seconds = match time.duration_since(UNIX_EPOCH) {
        Ok(since) => i64::try_from(since.as_secs()).ok()?,
        Err(before) => -i64::try_from(before.duration().as_secs()).ok()?,
    };
    let time = time::OffsetDateTime::from_unix_timestamp(seconds).ok()?;
    if !(0..=9999).contains(&time.year()) {
        return None;
    }
    let (year, month, day) = (time.year(), u8::from(time.month()), time.day());
    let (hour, minute, second) = time.to_hms();
    Some(format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z"))
}

#[cfg(test)]
#[path = "s3_signing_tests.rs"]
mod tests;
