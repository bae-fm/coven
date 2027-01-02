//! A read of a large object, which goes straight to the storage supplier by
//! links that the service signs. One link gives a bounded part of the bytes, so
//! a device that is removed during a long read gets no more.

use super::{provider_error, stored, unexpected, StorageServiceClient, SupplierAnswer, PROVIDER};
use crate::providers::http_body::{self, HttpBody};
use crate::*;
use coven_service::protocol::{Reply, Request};
use reqwest::{header, Method, StatusCode};

/// The bytes of an object from `at` up to `end`, by one link after another.
struct LinkedBody<'a> {
    client: &'a StorageServiceClient,
    object: StoredObject,
    at: u64,
    end: u64,
    /// The response at the latest link.
    response: HttpBody,
    /// Where the latest link's bytes end.
    response_end: u64,
}

impl StorageServiceClient {
    /// Read `range` of `object`, or each byte of it, beginning at `url`, a link
    /// that the service signed for the bytes of `signed`.
    pub(super) async fn download(
        &self,
        object: StoredObject,
        range: Option<ByteRange>,
        url: &str,
        signed: (u64, u64),
    ) -> Result<ObjectStream<'_>, StorageError> {
        let (at, end) = range.map_or((0, object.size), |range| (range.start(), range.end()));
        let response = self.follow(&object, url, signed, (at, end)).await?;
        let body = LinkedBody {
            client: self,
            object: object.clone(),
            at,
            end,
            response,
            response_end: signed.1,
        };
        ObjectStream::new(object, range, body)
    }

    /// The response at `url`, a link for the bytes of `signed`, with which those
    /// of `asked` begin.
    async fn follow(
        &self,
        object: &StoredObject,
        url: &str,
        signed: (u64, u64),
        asked: (u64, u64),
    ) -> Result<HttpBody, StorageError> {
        if signed.0 != asked.0 || signed.1 > asked.1 {
            return Err(provider_error(StorageFailure::Protocol, "a link to other bytes"));
        }
        let range = ByteRange::new(signed.0, signed.1)?;
        let request = self
            .http
            .request(Method::GET, url)
            .header(header::RANGE, format!("bytes={}-{}", range.start(), range.end() - 1));
        let response = self.http.send(PROVIDER, request).await?;
        if !response.status().is_success() {
            let missing = response.status() == StatusCode::NOT_FOUND;
            let answer = SupplierAnswer::of(response).await?;
            // Another device deleted the object after the service answered.
            return Err(answer.error(if missing {
                StorageFailure::NotFound
            } else {
                StorageFailure::Network
            }));
        }
        http_body::ranged(PROVIDER, response, object, range).await
    }
}

#[async_trait::async_trait]
impl ObjectBody for LinkedBody<'_> {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        if self.at == self.response_end && self.at < self.end {
            let asked = (self.at, self.end);
            let request = Request::Read { path: self.object.path.clone(), range: Some(asked) };
            let Reply::ReadAt { object, url, range } = self.client.answer(request).await? else {
                return Err(unexpected());
            };
            if stored(object) != self.object {
                return Err(StorageFailure::NotFound
                    .with_source("another object is at the path that was being read"));
            }
            self.response = self.client.follow(&self.object, &url, range, asked).await?;
            self.response_end = range.1;
        }
        let read = self.response.read(output).await?;
        self.at += read as u64;
        Ok(read)
    }
}
