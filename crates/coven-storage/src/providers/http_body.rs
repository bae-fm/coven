//! Incremental HTTP bodies. Provider metadata checks run at EOF when required.

use super::http::{checked, transport, validate_content_range};
use crate::{
    ByteRange, CloudProvider, ObjectBody, ObjectStream, StorageError, StorageFailure, StoredObject,
};
use std::io::{Cursor, Read};

/// A response's body, read as it arrives.
pub(super) struct HttpBody {
    provider: CloudProvider,
    response: reqwest::Response,
    chunk: Cursor<Vec<u8>>,
}

impl HttpBody {
    pub(super) fn new(provider: CloudProvider, response: reqwest::Response) -> Self {
        Self { provider, response, chunk: Cursor::new(Vec::new()) }
    }
}

#[async_trait::async_trait]
impl ObjectBody for HttpBody {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        loop {
            let length = Read::read(&mut self.chunk, output).expect("read from a memory cursor");
            if length != 0 || output.is_empty() {
                return Ok(length);
            }
            match self.response.chunk().await.map_err(|error| transport(self.provider, error))? {
                Some(chunk) => self.chunk = Cursor::new(chunk.to_vec()),
                None => return Ok(0),
            }
        }
    }
}

pub(super) async fn stream(
    provider: CloudProvider,
    response: reqwest::Response,
    metadata: StoredObject,
    range: Option<ByteRange>,
) -> Result<ObjectStream<'static>, StorageError> {
    let body = match range {
        Some(range) => ranged(provider, response, &metadata, range).await?,
        None => HttpBody::new(provider, checked(provider, response).await?),
    };
    ObjectStream::new(metadata, range, body)
}

/// The body of a response that has to have exactly `range` of the object.
pub(super) async fn ranged(
    provider: CloudProvider,
    response: reqwest::Response,
    metadata: &StoredObject,
    range: ByteRange,
) -> Result<HttpBody, StorageError> {
    let response = checked(provider, response).await?;
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(StorageFailure::Protocol.with_source("provider ignored byte range"));
    }
    let header = response
        .headers()
        .get("content-range")
        .ok_or_else(|| StorageFailure::Protocol.with_source("missing Content-Range"))?
        .to_str()
        .map_err(|error| StorageFailure::Protocol.with_source(error))?;
    if validate_content_range(header, range)? != metadata.size {
        return Err(
            StorageFailure::Protocol.with_source("Content-Range differs from object metadata")
        );
    }
    Ok(HttpBody::new(provider, response))
}

/// At most the first `limit` bytes of `body`, without reading the rest: enough
/// to tell an object of `limit - 1` bytes from a longer one.
pub(super) async fn bounded(
    body: &mut impl ObjectBody,
    limit: usize,
) -> Result<Vec<u8>, StorageError> {
    let mut bytes = vec![0; limit];
    let mut length = 0;
    while length < limit {
        match body.read(&mut bytes[length..]).await? {
            0 => break,
            read => length += read,
        }
    }
    bytes.truncate(length);
    Ok(bytes)
}

#[cfg(test)]
#[path = "http_body_tests.rs"]
mod tests;
