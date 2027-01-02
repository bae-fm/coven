//! A storage supplier in memory. It answers as Backblaze's S3 interface did in
//! January 2027 (notes/providers.md): it checks a link's signature, its end and
//! the headers that it signs, and keeps each version of an object.

use crate::bucket::BucketSettings;
use crate::host::BucketResponse;
use base64::Engine;
use coven_crypto::{sign_s3_link, S3Link, S3SigningKey, SecretText};
use coven_foundation::clock::ClockRef;
use coven_foundation::locks::lock_unpoisoned;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// One bucket with its key.
pub struct Supplier {
    settings: BucketSettings,
    clock: ClockRef,
    stored: Mutex<Stored>,
}

/// How the supplier fails one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupplierFault {
    /// It does what was asked, and its answer is lost.
    LosesAnswer,
    /// It answers that it is too busy, and does nothing.
    Busy,
}

#[derive(Default)]
struct Stored {
    made: u64,
    /// Versions, oldest first, by the object's path.
    versions: Vec<(String, String, Vec<u8>)>,
    uploads: BTreeMap<String, Upload>,
    faults: Vec<(&'static str, SupplierFault)>,
}

struct Upload {
    name: String,
    parts: BTreeMap<u32, (String, Vec<u8>)>,
}

/// The query of a request, without the signature's own parameters.
type Query<'a> = BTreeMap<&'a str, String>;

impl Supplier {
    /// An empty bucket at `endpoint`.
    pub fn new(endpoint: String, clock: ClockRef) -> Self {
        let settings = BucketSettings {
            endpoint,
            region: "test-region".into(),
            bucket: "test-bucket".into(),
            access_key_id: "test-key".into(),
            secret: SecretText::new("test-secret".into()),
        };
        Self { settings, clock, stored: Mutex::default() }
    }

    /// How a service reaches the bucket.
    pub fn settings(&self) -> &BucketSettings {
        &self.settings
    }

    /// Fail the next request of this kind: `begin`, `put`, `part`,
    /// `parts`, `complete`, `find`, `read`, `list` or `remove`.
    pub fn fail_next(&self, request: &'static str, fault: SupplierFault) {
        lock_unpoisoned(&self.stored).faults.push((request, fault));
    }

    /// The sizes of the versions that the bucket has.
    pub fn version_sizes(&self) -> Vec<usize> {
        lock_unpoisoned(&self.stored).versions.iter().map(|(_, _, bytes)| bytes.len()).collect()
    }

    /// How many unfinished uploads the bucket has.
    pub fn upload_count(&self) -> usize {
        lock_unpoisoned(&self.stored).uploads.len()
    }

    /// Answer a request with these headers, by lowercase name. `None` is an
    /// answer that got lost.
    pub fn answer(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Option<BucketResponse> {
        let refused = match self.signed(method, url, headers) {
            Ok((path, query)) => {
                let mut stored = lock_unpoisoned(&self.stored);
                let kind = kind(method, &query);
                let fault = stored.faults.iter().position(|(request, _)| *request == kind);
                let fault = fault.map(|index| stored.faults.remove(index).1);
                if fault == Some(SupplierFault::Busy) {
                    return Some(error(503, "SlowDown"));
                }
                let name = path.strip_prefix(&format!("/{}", self.settings.bucket))?;
                let name = name.trim_start_matches('/');
                let answer = stored.answer(kind, name, &query, headers, body);
                return (fault != Some(SupplierFault::LosesAnswer)).then_some(answer);
            }
            Err(refused) => refused,
        };
        Some(refused)
    }

    /// Check a link's signature. Answers its path and its own query.
    fn signed<'a>(
        &self,
        method: &str,
        url: &'a str,
        headers: &[(String, String)],
    ) -> Result<(&'a str, Query<'a>), BucketResponse> {
        let denied = || error(403, "SignatureDoesNotMatch");
        let rest = url.strip_prefix(&self.settings.endpoint).ok_or_else(denied)?;
        let (path, query) = rest.split_once('?').ok_or_else(denied)?;
        let pairs: Vec<(&str, String)> = query
            .split('&')
            .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
            .map(|(name, value)| (name, decoded(value)))
            .collect();
        let of =
            |name: &str| pairs.iter().find(|(key, _)| *key == name).map(|(_, value)| value.clone());
        let (Some(date), Some(seconds), Some(signed)) =
            (of("X-Amz-Date"), of("X-Amz-Expires"), of("X-Amz-SignedHeaders"))
        else {
            return Err(denied());
        };
        let signed: Vec<(&str, &str)> = signed
            .split(';')
            .filter(|name| *name != "host")
            .map(|name| {
                let header = headers.iter().find(|(header, _)| header == name);
                header.map(|(name, value)| (name.as_str(), value.as_str())).ok_or_else(denied)
            })
            .collect::<Result<_, _>>()?;
        let own = query.split_once("X-Amz-Algorithm").map_or("", |(own, _)| own);
        let (time, seconds) = (signed_at(&date), seconds.parse().ok().ok_or_else(denied)?);
        let host = self.settings.endpoint.split_once("://").expect("a scheme").1;
        let BucketSettings { region, access_key_id, secret, .. } = &self.settings;
        let expected = sign_s3_link(
            &S3SigningKey { access_key_id, secret, region },
            time,
            &S3Link {
                method,
                host,
                path,
                query: own.trim_end_matches('&'),
                headers: signed,
                seconds,
            },
        );
        if expected.is_ok_and(|expected| expected != query) {
            return Err(denied());
        }
        if self.clock.now() > time + Duration::from_secs(u64::from(seconds)) {
            return Err(error(401, "UnauthorizedAccess"));
        }
        let own = pairs.into_iter().filter(|(name, _)| !name.starts_with("X-Amz-"));
        Ok((path, own.collect()))
    }
}

/// Which request of an S3 interface this is.
fn kind(method: &str, query: &Query<'_>) -> &'static str {
    let has = |name| query.contains_key(name);
    match method {
        "POST" if has("uploads") => "begin",
        "POST" => "complete",
        "PUT" if has("partNumber") => "part",
        "PUT" => "put",
        "HEAD" => "find",
        "DELETE" => "remove",
        _ if has("uploadId") => "parts",
        _ if has("prefix") => "list",
        _ => "read",
    }
}

impl Stored {
    fn id(&mut self, kind: &str) -> String {
        self.made += 1;
        format!("{kind}-{}", self.made)
    }

    fn answer(
        &mut self,
        kind: &str,
        name: &str,
        query: &Query<'_>,
        headers: &[(String, String)],
        body: &[u8],
    ) -> BucketResponse {
        let no_upload = || error(404, "NoSuchUpload");
        let upload = query.get("uploadId").cloned().unwrap_or_default();
        match kind {
            "begin" => {
                let id = self.id("upload");
                self.uploads
                    .insert(id.clone(), Upload { name: name.into(), parts: BTreeMap::new() });
                xml(format!(
                    "<InitiateMultipartUploadResult \
                     xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                     <UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                ))
            }
            "part" => {
                let sum = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(body));
                if header(headers, "x-amz-checksum-sha256").is_none_or(|stated| stated != sum) {
                    return error(400, "BadDigest");
                }
                let etag = format!("\"{}\"", hex::encode(&Sha256::digest(body)[..16]));
                let Some(upload) = self.uploads.get_mut(&upload).filter(|u| u.name == name) else {
                    return no_upload();
                };
                let number = query["partNumber"].parse().expect("a part's number");
                upload.parts.insert(number, (etag.clone(), body.to_vec()));
                BucketResponse {
                    status: 200,
                    headers: vec![("etag".into(), etag)],
                    body: Vec::new(),
                }
            }
            "put" => {
                let version = self.id("version");
                self.versions.push((name.into(), version.clone(), body.to_vec()));
                let headers = vec![("x-amz-version-id".into(), version)];
                BucketResponse { status: 200, headers, body: Vec::new() }
            }
            "parts" => {
                let Some(upload) = self.uploads.get(&upload) else { return no_upload() };
                let after: u32 = query["part-number-marker"].parse().expect("a marker");
                // Pages of two show that the service follows them.
                let left = upload.parts.range(after + 1..);
                let (count, page) = (left.clone().count(), left.take(2).collect::<Vec<_>>());
                let next = page.last().map_or(after, |(number, _)| **number);
                let parts: String = page
                    .iter()
                    .map(|(number, (etag, bytes))| {
                        format!(
                            "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag>\
                             <Size>{}</Size></Part>",
                            etag.replace('"', "&quot;"),
                            bytes.len()
                        )
                    })
                    .collect();
                xml(format!(
                    "<ListPartsResult><IsTruncated>{}</IsTruncated>\
                     <NextPartNumberMarker>{next}</NextPartNumberMarker>{parts}</ListPartsResult>",
                    count > page.len()
                ))
            }
            "complete" => {
                let Some(complete) = self.uploads.remove(&upload) else { return no_upload() };
                let asked = String::from_utf8_lossy(body);
                if complete.parts.values().any(|(etag, _)| !asked.contains(etag.as_str())) {
                    self.uploads.insert(upload, complete);
                    return error(400, "InvalidPart");
                }
                let bytes = complete.parts.into_values().flat_map(|(_, bytes)| bytes).collect();
                let version = self.id("version");
                self.versions.push((name.into(), version.clone(), bytes));
                let mut answer = xml("<CompleteMultipartUploadResult/>".into());
                answer.headers.push(("x-amz-version-id".into(), version));
                answer
            }
            "find" => match self.versions.iter().rfind(|(path, _, _)| path == name) {
                Some((_, version, bytes)) => BucketResponse {
                    status: 200,
                    headers: vec![
                        ("x-amz-version-id".into(), version.clone()),
                        ("content-length".into(), bytes.len().to_string()),
                    ],
                    body: Vec::new(),
                },
                None => error(404, "NoSuchKey"),
            },
            "list" => {
                let prefix = &query["prefix"];
                let uploads = query.contains_key("uploads");
                let named = |kind: &str, id: &str, path: &str, of: &str| {
                    format!("<{kind}><Key>{path}</Key><{id}>{of}</{id}></{kind}>")
                };
                let listed: String = if uploads {
                    let under = self.uploads.iter().filter(|(_, u)| u.name.starts_with(prefix));
                    under.map(|(id, u)| named("Upload", "UploadId", &u.name, id)).collect()
                } else {
                    let under = self.versions.iter().filter(|(path, ..)| path.starts_with(prefix));
                    under.map(|(path, id, _)| named("Version", "VersionId", path, id)).collect()
                };
                xml(format!("<List>{listed}</List>"))
            }
            "remove" => {
                if query.contains_key("uploadId") {
                    if self.uploads.remove(&upload).is_none() {
                        return no_upload();
                    }
                } else {
                    let version = &query["versionId"];
                    self.versions.retain(|(path, id, _)| path != name || id != version);
                }
                BucketResponse { status: 204, headers: Vec::new(), body: Vec::new() }
            }
            _ => {
                let version = query.get("versionId");
                let found = self
                    .versions
                    .iter()
                    .rfind(|(path, id, _)| path == name && version.is_none_or(|v| v == id));
                let Some((_, _, bytes)) = found else { return error(404, "NoSuchKey") };
                let range = header(headers, "range").map(|range| {
                    let (start, end) =
                        range.trim_start_matches("bytes=").split_once('-').expect("two offsets");
                    let offset = |text: &str| text.parse::<usize>().expect("an offset");
                    (offset(start), offset(end).min(bytes.len() - 1))
                });
                match range {
                    Some((start, end)) => BucketResponse {
                        status: 206,
                        headers: vec![(
                            "content-range".into(),
                            format!("bytes {start}-{end}/{}", bytes.len()),
                        )],
                        body: bytes[start..=end].to_vec(),
                    },
                    None => {
                        BucketResponse { status: 200, headers: Vec::new(), body: bytes.clone() }
                    }
                }
            }
        }
    }
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers.iter().find(|(header, _)| header == name).map(|(_, value)| value.as_str())
}

fn xml(body: String) -> BucketResponse {
    BucketResponse { status: 200, headers: Vec::new(), body: body.into_bytes() }
}

fn error(status: u16, code: &str) -> BucketResponse {
    let body = format!("<Error><Code>{code}</Code></Error>").into_bytes();
    BucketResponse { status, headers: Vec::new(), body }
}

/// A query's value without its percent-encoding.
fn decoded(value: &str) -> String {
    let mut bytes = Vec::with_capacity(value.len());
    let mut rest = value.as_bytes();
    while let [first, after @ ..] = rest {
        match (first, after) {
            (b'%', [high, low, after @ ..]) => {
                let digit = |digit: u8| (digit as char).to_digit(16).expect("a digit") as u8;
                bytes.push(digit(*high) * 16 + digit(*low));
                rest = after;
            }
            _ => {
                bytes.push(*first);
                rest = after;
            }
        }
    }
    String::from_utf8(bytes).expect("text")
}

/// The time that a link's date, such as `20150830T123600Z`, names.
fn signed_at(date: &str) -> SystemTime {
    let number = |from: usize, to: usize| date[from..to].parse::<i64>().expect("digits");
    let (year, month, day) = (number(0, 4), number(4, 6), number(6, 8));
    // Days since 1970, with years that begin in March.
    let (year, month) = if month > 2 { (year, month - 3) } else { (year - 1, month + 9) };
    let days =
        365 * year + year / 4 - year / 100 + year / 400 + (153 * month + 2) / 5 + day - 1 - 719_468;
    let seconds = days * 86_400 + number(9, 11) * 3_600 + number(11, 13) * 60 + number(13, 15);
    UNIX_EPOCH + Duration::from_secs(seconds as u64)
}
