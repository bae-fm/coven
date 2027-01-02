//! The storage supplier of files and of large objects: a bucket with an S3 interface, as
//! Backblaze has one. No other part of the service knows the supplier.
//!
//! The service puts each object under a name of its own that it uses once. A
//! device sends an object as a multipart upload also when one part is enough:
//! once the upload is complete, no link to a part of it works, so a link that
//! is used twice stores nothing.

use crate::host::{BucketRequest, BucketResponse, Host};
use coven_crypto::{
    s3_path_encoded, s3_query_encoded, sign_s3_link, S3Link, S3SigningKey, SecretText,
    UnsignableTime,
};
use roxmltree::{Document, Node};
use std::ops::Range;

/// How long a link by which a device sends one part works.
const PART_LINK_SECONDS: u32 = 10 * 60;

/// How long a link by which a device reads works. A read that started goes on
/// after the link ends.
const READ_LINK_SECONDS: u32 = 5 * 60;

/// How long the service's own requests work.
const OWN_LINK_SECONDS: u32 = 5 * 60;

/// A bucket at a storage supplier, and the key to it, which no device gets.
#[derive(Clone)]
pub struct BucketSettings {
    /// The supplier's address, with its scheme and without a slash at its end.
    pub endpoint: String,
    /// The region that the signatures name.
    pub region: String,
    /// The bucket.
    pub bucket: String,
    /// The public id of the key.
    pub access_key_id: String,
    /// The key's secret.
    pub secret: SecretText,
}

/// The supplier answered what it doesn't answer to such a request.
#[derive(Debug, thiserror::Error)]
pub(crate) enum BucketError<E: std::error::Error + 'static> {
    /// The request failed on its way.
    #[error("asking the storage supplier")]
    Host(#[source] E),
    /// The service's clock can't be signed.
    #[error(transparent)]
    Time(#[from] UnsignableTime),
    /// The supplier refused the request, with its error's code.
    #[error("the storage supplier answered {status} {code} to {doing}")]
    Refused {
        /// What the request was for.
        doing: &'static str,
        /// The HTTP status.
        status: u16,
        /// The code in the error's body.
        code: String,
    },
    /// The answer lacks what such an answer has.
    #[error("the storage supplier's answer to {0} is no such answer")]
    Answer(&'static str),
}

/// What is known of a multipart upload at the supplier.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Parts {
    /// The parts that arrived, by number.
    Arrived(Vec<Part>),
    /// The supplier has no such upload: it is complete, or it was ended.
    NoUpload,
}

/// A part that arrived.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Part {
    pub(crate) number: u32,
    pub(crate) size: u64,
    etag: String,
}

/// One bucket, as one library's rules use it.
pub(crate) struct Bucket<'a, H: Host> {
    settings: &'a BucketSettings,
    host: &'a H,
}

impl<'a, H: Host> Bucket<'a, H> {
    pub(crate) fn new(settings: &'a BucketSettings, host: &'a H) -> Self {
        Self { settings, host }
    }

    /// A signed URL for a request about the object `name`, or about the bucket
    /// where there is none.
    fn link(
        &self,
        method: &str,
        name: Option<&str>,
        query: &[(&str, &str)],
        headers: Vec<(&str, &str)>,
        seconds: u32,
    ) -> Result<String, UnsignableTime> {
        let BucketSettings { endpoint, region, bucket, access_key_id, secret } = self.settings;
        let path = match name {
            Some(name) => s3_path_encoded(&format!("/{bucket}/{name}")),
            None => s3_path_encoded(&format!("/{bucket}")),
        };
        let query: Vec<String> = query
            .iter()
            .map(|(name, value)| format!("{name}={}", s3_query_encoded(value)))
            .collect();
        let host = endpoint.split_once("://").map_or(endpoint.as_str(), |(_, host)| host);
        let signed = sign_s3_link(
            &S3SigningKey { access_key_id, secret, region },
            self.host.now(),
            &S3Link { method, host, path: &path, query: &query.join("&"), headers, seconds },
        )?;
        Ok(format!("{endpoint}{path}?{signed}"))
    }

    async fn ask(
        &self,
        method: &'static str,
        name: Option<&str>,
        query: &[(&str, &str)],
        body: Vec<u8>,
    ) -> Result<BucketResponse, BucketError<H::Error>> {
        let url = self.link(method, name, query, Vec::new(), OWN_LINK_SECONDS)?;
        self.host.send(BucketRequest { method, url, body }).await.map_err(BucketError::Host)
    }

    /// Store an object at `name` in one request. Returns its version.
    pub(crate) async fn put(
        &self,
        name: &str,
        bytes: &[u8],
    ) -> Result<String, BucketError<H::Error>> {
        const DOING: &str = "storing an object";
        let response = self.ask("PUT", Some(name), &[], bytes.to_vec()).await?;
        succeeded(DOING, &response)?;
        version(&response).ok_or(BucketError::Answer(DOING))
    }

    /// The bytes of one version of `name`, or none where it is gone.
    pub(crate) async fn get(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Option<Vec<u8>>, BucketError<H::Error>> {
        let response = self.ask("GET", Some(name), &[("versionId", version)], Vec::new()).await?;
        if response.status == 404 {
            return Ok(None);
        }
        succeeded("reading an object", &response)?;
        Ok(Some(response.body))
    }

    /// Begin an upload to `name`. Returns the supplier's id of it.
    pub(crate) async fn begin(&self, name: &str) -> Result<String, BucketError<H::Error>> {
        const DOING: &str = "beginning an upload";
        let response = self.ask("POST", Some(name), &[("uploads", "")], Vec::new()).await?;
        let answer = Answer::read(DOING, &response)?;
        answer.text("UploadId")
    }

    /// The link by which a device sends part `number`, of `size` bytes with
    /// this SHA-256, and no other bytes.
    pub(crate) fn part_link(
        &self,
        name: &str,
        upload: &str,
        number: u32,
        size: u64,
        sha256: &[u8; 32],
    ) -> Result<String, UnsignableTime> {
        use base64::Engine;
        let sum = base64::engine::general_purpose::STANDARD.encode(sha256);
        self.link(
            "PUT",
            Some(name),
            &[("partNumber", &number.to_string()), ("uploadId", upload)],
            vec![("content-length", &size.to_string()), ("x-amz-checksum-sha256", &sum)],
            PART_LINK_SECONDS,
        )
    }

    /// The link by which a device reads these bytes of one version of `name`.
    pub(crate) fn read_link(
        &self,
        name: &str,
        version: &str,
        range: Range<u64>,
    ) -> Result<String, UnsignableTime> {
        let range = format!("bytes={}-{}", range.start, range.end - 1);
        self.link(
            "GET",
            Some(name),
            &[("versionId", version)],
            vec![("range", &range)],
            READ_LINK_SECONDS,
        )
    }

    /// The parts of an upload that arrived.
    pub(crate) async fn parts(
        &self,
        name: &str,
        upload: &str,
    ) -> Result<Parts, BucketError<H::Error>> {
        const DOING: &str = "listing an upload's parts";
        let mut parts = Vec::new();
        let mut after = String::from("0");
        loop {
            let query = [("part-number-marker", after.as_str()), ("uploadId", upload)];
            let response = self.ask("GET", Some(name), &query, Vec::new()).await?;
            let answer = match Answer::read(DOING, &response) {
                Err(BucketError::Refused { status: 404, .. }) => return Ok(Parts::NoUpload),
                answer => answer?,
            };
            for part in answer.each("Part") {
                let [Some(number), Some(etag), Some(size)] =
                    ["PartNumber", "ETag", "Size"].map(|name| child(part, name))
                else {
                    return Err(BucketError::Answer(DOING));
                };
                parts.push(Part {
                    number: answer.number(number)?,
                    size: answer.number(size)?,
                    etag: etag.to_owned(),
                });
            }
            if !answer.truncated() {
                return Ok(Parts::Arrived(parts));
            }
            after = answer.text("NextPartNumberMarker")?;
        }
    }

    /// Complete an upload from `parts`. Returns the version that the object
    /// has, or none where the supplier has no such upload.
    pub(crate) async fn complete(
        &self,
        name: &str,
        upload: &str,
        parts: &[Part],
    ) -> Result<Option<String>, BucketError<H::Error>> {
        const DOING: &str = "completing an upload";
        let mut body = String::from("<CompleteMultipartUpload>");
        for Part { number, etag, .. } in parts {
            let etag = etag.replace('&', "&amp;").replace('<', "&lt;");
            body.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>"
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let query = [("uploadId", upload)];
        let response = self.ask("POST", Some(name), &query, body.into_bytes()).await?;
        match Answer::read(DOING, &response) {
            Err(BucketError::Refused { status: 404, .. }) => Ok(None),
            Err(error) => Err(error),
            Ok(_) => version(&response).ok_or(BucketError::Answer(DOING)).map(Some),
        }
    }

    /// The version and the size of the object at `name`, which an upload whose
    /// completion lost its answer has there.
    pub(crate) async fn find(
        &self,
        name: &str,
    ) -> Result<Option<(String, u64)>, BucketError<H::Error>> {
        const DOING: &str = "looking for an object";
        let response = self.ask("HEAD", Some(name), &[], Vec::new()).await?;
        if response.status == 404 {
            return Ok(None);
        }
        succeeded(DOING, &response)?;
        let size = header(&response, "content-length").and_then(|size| size.parse().ok());
        version(&response).zip(size).ok_or(BucketError::Answer(DOING)).map(Some)
    }

    /// Delete each version of the object at `name`, and end each upload to it.
    /// Where there is nothing, nothing is left to do.
    pub(crate) async fn remove(&self, name: &str) -> Result<(), BucketError<H::Error>> {
        // An upload ends first: what it completed before that is a version.
        self.end_uploads(name).await?;
        self.clear(name, ["versions", "Version", "VersionId", "versionId"]).await
    }

    /// End each upload to `name`.
    pub(crate) async fn end_uploads(&self, name: &str) -> Result<(), BucketError<H::Error>> {
        self.clear(name, ["uploads", "Upload", "UploadId", "uploadId"]).await
    }

    /// Delete each item that `listing` has under `name`.
    async fn clear(
        &self,
        name: &str,
        [listing, item, id, parameter]: [&'static str; 4],
    ) -> Result<(), BucketError<H::Error>> {
        const DOING: &str = "listing what is left of an object";
        let query = [("prefix", name), (listing, "")];
        let response = self.ask("GET", None, &query, Vec::new()).await?;
        for left in Answer::read(DOING, &response)?.each(item) {
            let (Some(key), Some(id)) = (child(left, "Key"), child(left, id)) else {
                return Err(BucketError::Answer(DOING));
            };
            if key != name {
                return Err(BucketError::Answer(DOING));
            }
            let response = self.ask("DELETE", Some(name), &[(parameter, id)], Vec::new()).await?;
            if response.status != 404 {
                succeeded("deleting what is left of an object", &response)?;
            }
        }
        Ok(())
    }
}

/// A supplier's answer whose body is XML.
struct Answer<'a> {
    doing: &'static str,
    document: Document<'a>,
}

impl<'a> Answer<'a> {
    /// Read a request's answer. An error can come with the status of a success,
    /// as it does when a completion fails late.
    fn read<E: std::error::Error + 'static>(
        doing: &'static str,
        response: &'a BucketResponse,
    ) -> Result<Self, BucketError<E>> {
        succeeded(doing, response)?;
        let document = document(&response.body).ok_or(BucketError::Answer(doing))?;
        if document.root_element().has_tag_name("Error") {
            return Err(refused(doing, response));
        }
        Ok(Self { doing, document })
    }

    fn each(&self, name: &'static str) -> impl Iterator<Item = Node<'_, 'a>> {
        self.document.root_element().children().filter(move |node| node.tag_name().name() == name)
    }

    fn text<E: std::error::Error + 'static>(&self, name: &str) -> Result<String, BucketError<E>> {
        child(self.document.root_element(), name)
            .map(str::to_owned)
            .ok_or(BucketError::Answer(self.doing))
    }

    #[expect(clippy::map_err_ignore, reason = "text that is no number is no such answer")]
    fn number<T: std::str::FromStr, E: std::error::Error + 'static>(
        &self,
        text: &str,
    ) -> Result<T, BucketError<E>> {
        text.parse().map_err(|_| BucketError::Answer(self.doing))
    }

    fn truncated(&self) -> bool {
        child(self.document.root_element(), "IsTruncated") == Some("true")
    }
}

fn document(body: &[u8]) -> Option<Document<'_>> {
    Document::parse(std::str::from_utf8(body).ok()?).ok()
}

/// The text of `node`'s element `name`, by its local name: the suppliers put
/// their answers in Amazon's namespace.
fn child<'a>(node: Node<'a, '_>, name: &str) -> Option<&'a str> {
    node.children().find(|child| child.tag_name().name() == name)?.text()
}

fn header<'a>(response: &'a BucketResponse, name: &str) -> Option<&'a str> {
    response.headers.iter().find(|(header, _)| header == name).map(|(_, value)| value.as_str())
}

fn version(response: &BucketResponse) -> Option<String> {
    header(response, "x-amz-version-id").map(str::to_owned)
}

fn succeeded<E: std::error::Error + 'static>(
    doing: &'static str,
    response: &BucketResponse,
) -> Result<(), BucketError<E>> {
    match response.status {
        200..=299 => Ok(()),
        _ => Err(refused(doing, response)),
    }
}

fn refused<E: std::error::Error + 'static>(
    doing: &'static str,
    response: &BucketResponse,
) -> BucketError<E> {
    let code = document(&response.body)
        .and_then(|error| child(error.root_element(), "Code").map(str::to_owned));
    BucketError::Refused {
        doing,
        status: response.status,
        code: code.unwrap_or_else(|| "with no code".to_owned()),
    }
}
