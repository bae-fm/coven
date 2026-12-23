//! coven's S3 client: it signs a request, sends it through the HTTPS client
//! every provider shares, and reads the reply (§20.7).
//!
//! It sends a request once. What to retry, and when, is the shared schedule's
//! (§6.7), which reads each failure as `s3_error.rs` classifies it. The one
//! retry here is the request a skewed device clock had refused (§20.7).
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-smithy-runtime 1.16.0 (`src/client/orchestrator.rs`) and
//! aws-sdk-s3 1.152.0 (`src/operation/*.rs`). Changed for coven: the order of
//! one attempt's steps is kept, and the configurable runtime around them is
//! left out.

use super::body::{Check, S3Body};
use super::clock::SigningClock;
use super::endpoint::Endpoint;
use super::error;
use super::object_headers::ObjectHeaders;
use super::objects::GetObject;
use super::reply::{is_error, ReplyError};
use super::request::{Request, RequestError};
use super::uploads::CreateMultipartUpload;
use crate::providers::error_text::{origin_only, WithCauses};
use crate::providers::http::{transport, ProviderResponse};
use crate::providers::http_client::HttpClient;
use crate::session::StartSent;
use crate::{
    CloudProvider, Cooldown, CoolingDown, PublicationRequest, S3Credentials, S3Settings, S3Signing,
    StorageError, StorageFailure,
};
use coven_crypto::{sign_s3_request, S3Signature, S3SignedRequest, S3SigningKey};
use coven_foundation::clock::ClockRef;
use coven_foundation::locks::{read_unpoisoned, write_unpoisoned};
use http::{
    header::{CONTENT_LENGTH, USER_AGENT},
    HeaderMap, HeaderName, HeaderValue, Method,
};
use std::sync::{Arc, RwLock};

/// An operation whose reply is read whole: its request, and what coven reads
/// of the reply.
pub(super) trait Operation {
    type Reply;

    fn request(&self) -> Result<Request, RequestError>;

    fn read(
        &self,
        reply: &ProviderResponse,
        settings: &S3Settings,
    ) -> Result<Self::Reply, ReplyError>;
}

pub(super) struct S3Client {
    http: HttpClient,
    endpoint: Endpoint,
    region: String,
    settings: S3Settings,
    credentials: RwLock<S3Credentials>,
    clock: SigningClock,
    cooldown: Arc<dyn Cooldown>,
}

impl S3Client {
    pub(super) fn new(
        http: HttpClient,
        endpoint: Endpoint,
        region: String,
        settings: S3Settings,
        credentials: S3Credentials,
        clock: ClockRef,
        cooldown: Arc<dyn Cooldown>,
    ) -> Self {
        Self {
            http,
            endpoint,
            region,
            settings,
            credentials: RwLock::new(credentials),
            clock: SigningClock::new(clock),
            cooldown,
        }
    }

    /// How the location's service differs from Amazon's.
    pub(super) fn settings(&self) -> S3Settings {
        self.settings
    }

    pub(super) fn access_key_id(&self) -> String {
        read_unpoisoned(&self.credentials).access_key_id.clone()
    }

    /// Sign the requests that follow with `credentials`.
    pub(super) fn set_credentials(&self, credentials: S3Credentials) {
        *write_unpoisoned(&self.credentials) = credentials;
    }

    /// Send the requests that follow to `endpoint`: a test's server, in place
    /// of the hosted service whose settings the client keeps.
    #[cfg(test)]
    pub(super) fn send_to(&mut self, endpoint: &str) {
        self.endpoint =
            Endpoint::new(Some(&endpoint.parse().unwrap()), &self.region, "bucket").unwrap();
    }

    /// Send `operation`, checked against `publication` as it goes out.
    pub(super) async fn send<O: Operation>(
        &self,
        operation: &O,
        publication: Option<&PublicationRequest>,
    ) -> Result<O::Reply, StorageError> {
        let reply = self.reply(&operation.request()?, publication, None).await?;
        self.read(operation, reply)
    }

    /// Send `create`. `start` hears each attempt go out (Appendix E.10).
    pub(super) async fn start(
        &self,
        create: &CreateMultipartUpload<'_>,
        publication: &PublicationRequest,
        start: &StartSent,
    ) -> Result<String, StorageError> {
        let reply = self.reply(&create.request()?, Some(publication), Some(start)).await?;
        self.read(create, reply)
    }

    fn read<O: Operation>(
        &self,
        operation: &O,
        reply: ProviderResponse,
    ) -> Result<O::Reply, StorageError> {
        operation
            .read(&reply, &self.settings)
            .map_err(|unread| error::failed(reply, StorageFailure::Protocol, unread))
    }

    /// Send `request` and read its whole reply, an accepted one.
    pub(super) async fn reply(
        &self,
        request: &Request,
        publication: Option<&PublicationRequest>,
        start: Option<&StartSent>,
    ) -> Result<ProviderResponse, StorageError> {
        let response = self.exchange(request, publication, start).await?;
        let (status, headers) = (response.status().as_u16(), response.headers().clone());
        let body = response.bytes().await.map_err(|error| transport(CloudProvider::S3, error))?;
        let reply = ProviderResponse::new(status, headers, body.into());
        if is_error(&reply) {
            return Err(error::refused(reply));
        }
        Ok(reply)
    }

    /// Send `get`. Its body arrives as it is read.
    pub(super) async fn get(
        &self,
        get: &GetObject<'_>,
    ) -> Result<(ObjectHeaders, S3Body), StorageError> {
        let response = self.exchange(&get.request()?, None, None).await?;
        let read = ObjectHeaders::read(response.headers(), &self.settings).and_then(|headers| {
            let check = if get.checksums { Check::of(&headers)? } else { None };
            Ok((headers, check))
        });
        match read {
            Ok((headers, check)) => Ok((headers, S3Body::new(response, check))),
            Err(unread) => {
                let reply = ProviderResponse::unread(
                    response.status().as_u16(),
                    response.headers().clone(),
                );
                Err(error::failed(reply, StorageFailure::Protocol, unread))
            }
        }
    }

    /// Send `request`, once more when S3 refused only its date, and return an
    /// accepted reply with its body unread.
    async fn exchange(
        &self,
        request: &Request,
        publication: Option<&PublicationRequest>,
        start: Option<&StartSent>,
    ) -> Result<reqwest::Response, StorageError> {
        let mut corrected = false;
        loop {
            let signed = self.signed(request)?;
            // Every attempt waits for the store's cooldown and rechecks the
            // publication's authority as it goes out.
            if let Some(remaining) = self.cooldown.remaining() {
                return Err(StorageFailure::RateLimited.with_source(CoolingDown { remaining }));
            }
            if let Some(publication) = publication {
                publication.check()?;
            }
            if let Some(start) = start {
                start.going();
            }
            let response = self
                .http
                .execute(signed, &request.sent)
                .await
                .map_err(|error| error.into_storage(CloudProvider::S3))?;
            if response.status().is_success() {
                return Ok(response);
            }
            let (status, headers) = (response.status().as_u16(), response.headers().clone());
            let reply = match response.bytes().await {
                Ok(body) => ProviderResponse::new(status, headers, body.into()),
                Err(broken) => {
                    let reply = ProviderResponse::unread(status, headers);
                    let broken = ReplyError::BrokeOff(WithCauses(origin_only(broken)));
                    let failure = error::status_answer(status).unwrap_or(StorageFailure::Network);
                    return Err(error::failed(reply, failure, broken));
                }
            };
            if !self.clock.refused(&reply) {
                return Err(error::refused(reply));
            }
            if !self.clock.adopt(&reply) || corrected {
                return Err(error::clock_refused(reply));
            }
            corrected = true;
        }
    }

    /// `request` as HTTP sends it, signed at this moment.
    fn signed(&self, request: &Request) -> Result<reqwest::Request, StorageError> {
        let path = self.endpoint.path(request);
        let url = self.endpoint.url(request, &path)?;
        let mut headers = request.headers.clone();
        // The SDK names itself, and a firewall in front of a service can refuse
        // a request that names no client.
        headers.insert(USER_AGENT, HeaderValue::from_static("coven"));
        // HTTP/1.1 sends no `Content-Length` for an empty body, and GCS refuses
        // a POST or PUT without one (HTTP 411): CreateMultipartUpload and
        // CopyObject have empty bodies. RFC 9110 §8.6 asks for the length
        // wherever the method gives a body meaning.
        if matches!(request.method, Method::POST | Method::PUT) {
            headers.insert(CONTENT_LENGTH, request.body.len().into());
        }
        if self.settings.signing == S3Signing::GoogleHmac {
            headers = google_headers(headers);
        }
        let authentication = {
            let credentials = read_unpoisoned(&self.credentials);
            let headers = headers
                .iter()
                .map(|(name, value)| {
                    let value = value.to_str().expect("Request::header takes ASCII text alone");
                    (name.as_str(), value)
                })
                .collect();
            sign_s3_request(
                match self.settings.signing {
                    S3Signing::AwsSigV4 => S3Signature::Amazon,
                    S3Signing::GoogleHmac => S3Signature::Google,
                },
                &S3SigningKey {
                    access_key_id: &credentials.access_key_id,
                    secret: &credentials.secret_access_key,
                    region: &self.region,
                },
                self.clock.now(),
                &S3SignedRequest {
                    method: request.method.as_str(),
                    host: &self.endpoint.host,
                    path: &path,
                    query: &request.query,
                    headers,
                    body: &request.body,
                },
            )
            .map_err(RequestError::from)?
        };
        for (name, value) in authentication {
            let Ok(mut value) = HeaderValue::try_from(value) else {
                return Err(RequestError::Header(name).into());
            };
            // Kept out of the header map's own Debug output.
            value.set_sensitive(true);
            headers.insert(HeaderName::from_static(name), value);
        }
        let mut signed = reqwest::Request::new(request.method.clone(), url);
        *signed.headers_mut() = headers;
        if !request.body.is_empty() {
            *signed.body_mut() = Some(request.body.clone().into());
        }
        Ok(signed)
    }
}

/// `headers` with each of Amazon's extension headers in Google's form. GCS
/// takes `x-goog-if-generation-match` under a Google signature, and Google's
/// documentation doesn't say whether it refuses the two forms mixed.
fn google_headers(headers: HeaderMap) -> HeaderMap {
    let mut google = HeaderMap::with_capacity(headers.len());
    for (name, value) in &headers {
        let name = match name.as_str().strip_prefix("x-amz-") {
            Some(suffix) => HeaderName::try_from(format!("x-goog-{suffix}"))
                .expect("a header's name keeps its characters"),
            None => name.clone(),
        };
        google.append(name, value.clone());
    }
    google
}

#[cfg(test)]
#[path = "s3_client_tests.rs"]
mod tests;
