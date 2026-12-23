use crate::{
    ByteProgress, ByteRange, CloudProvider, HeldTokens, OAuthTokens, StorageError, StorageFailure,
    TokenCustody,
};
use coven_crypto::SecretBytes;
use coven_format::value::StorageTime;
use coven_foundation::clock::ClockRef;
use reqwest::{Method, Response};
use serde_json::Value;
use std::fmt;
use std::sync::Arc;

/// A device's provider sign-in and HTTP connection, injected into its provider.
/// A token is used until the provider rejects it with HTTP 401; the request
/// then refreshes once through the sign-in's custody and is retried once (§20.2).
pub(crate) struct OAuthSession {
    client: super::http_client::HttpClient,
    provider: CloudProvider,
    tokens: HeldTokens,
    clock: ClockRef,
}
impl OAuthSession {
    /// Sign in over `client`, which follows no redirect: bearer tokens must not
    /// follow provider-returned URLs to other origins.
    pub(crate) fn new(
        provider: CloudProvider,
        tokens: OAuthTokens,
        custody: Arc<dyn TokenCustody>,
        clock: ClockRef,
        client: super::http_client::HttpClient,
    ) -> Result<Self, StorageError> {
        if !provider.signs_in_with_oauth() {
            return Err(
                StorageFailure::InvalidConfiguration.with_source("provider does not use OAuth")
            );
        }
        Ok(Self { client, provider, tokens: HeldTokens::new(tokens, custody), clock })
    }
    /// Resolve the signed-in account through the provider's own identity API.
    pub(crate) async fn account(&self) -> Result<String, StorageError> {
        let api = super::oauth_api(self.provider).expect("checked OAuth provider");
        self.account_at(api).await
    }
    pub(crate) async fn account_at(&self, api: &str) -> Result<String, StorageError> {
        let (method, url, body) = match self.provider {
            CloudProvider::Dropbox => (
                Method::POST,
                endpoint(api, &["users", "get_current_account"], &[])?,
                Body::Json(Value::Null),
            ),
            CloudProvider::OneDrive => (
                Method::GET,
                endpoint(api, &["me"], &[("$select", "mail,userPrincipalName")])?,
                Body::Empty,
            ),
            _ => unreachable!("checked OAuth provider"),
        };
        let value = json(self.provider, self.send(method, &url, &[], body, true).await?).await?;
        let account = match self.provider {
            CloudProvider::Dropbox => string(&value, "email")?,
            CloudProvider::OneDrive => {
                if value["mail"].is_null() {
                    string(&value, "userPrincipalName")?
                } else {
                    string(&value, "mail")?
                }
            }
            _ => unreachable!("checked OAuth provider"),
        };
        let account = coven_format::MemberAccess::normalized_account(account);
        if account.is_empty() {
            return Err(StorageFailure::Protocol.with_source("empty signed-in account"));
        }
        Ok(account)
    }
    /// The signed-in account's id and primary address, from the provider's
    /// own identity API.
    pub(crate) async fn identity(&self) -> Result<crate::ProviderAccount, StorageError> {
        let api = super::oauth_api(self.provider).expect("checked OAuth provider");
        self.identity_at(api).await
    }
    pub(crate) async fn identity_at(
        &self,
        api: &str,
    ) -> Result<crate::ProviderAccount, StorageError> {
        let (method, url, body) = match self.provider {
            CloudProvider::Dropbox => (
                Method::POST,
                endpoint(api, &["users", "get_current_account"], &[])?,
                Body::Json(Value::Null),
            ),
            CloudProvider::OneDrive => (
                Method::GET,
                endpoint(api, &["me"], &[("$select", "mail,userPrincipalName")])?,
                Body::Empty,
            ),
            _ => unreachable!("checked OAuth provider"),
        };
        let value = json(self.provider, self.send(method, &url, &[], body, true).await?).await?;
        let (id, address) = match self.provider {
            CloudProvider::Dropbox => {
                (Some(string(&value, "account_id")?), string(&value, "email")?)
            }
            CloudProvider::OneDrive => (
                None,
                if value["mail"].is_null() {
                    string(&value, "userPrincipalName")?
                } else {
                    string(&value, "mail")?
                },
            ),
            _ => unreachable!("checked OAuth provider"),
        };
        let address = coven_format::MemberAccess::normalized_account(address);
        if address.is_empty() || id.is_some_and(str::is_empty) {
            return Err(StorageFailure::Protocol.with_source("empty signed-in account"));
        }
        Ok(crate::ProviderAccount { id: id.map(str::to_owned), address })
    }
    /// Install tokens after their owner committed them to custody.
    pub(crate) async fn set_tokens(&self, tokens: OAuthTokens) {
        self.tokens.install(tokens).await;
    }
    pub(crate) fn provider(&self) -> CloudProvider {
        self.provider
    }
    /// End once `duration` has passed, a deadline the work races.
    pub(crate) async fn deadline(&self, duration: std::time::Duration) {
        self.clock.deadline(duration).await;
    }
    /// Wait out a backoff or poll spacing before trying again.
    pub(crate) async fn wait_out(&self, wait: std::time::Duration) {
        self.clock.wait_out(wait).await;
    }
    pub(crate) async fn send(
        &self,
        method: Method,
        url: &str,
        headers: &[(&str, String)],
        body: Body,
        authenticated: bool,
    ) -> Result<Response, StorageError> {
        self.send_request(None, method, url, headers, body, authenticated).await
    }
    pub(crate) async fn publish(
        &self,
        publication: &crate::PublicationRequest,
        method: Method,
        url: &str,
        headers: &[(&str, String)],
        body: Body,
        authenticated: bool,
    ) -> Result<Response, StorageError> {
        self.send_request(Some(publication), method, url, headers, body, authenticated).await
    }
    async fn send_request(
        &self,
        publication: Option<&crate::PublicationRequest>,
        method: Method,
        url: &str,
        headers: &[(&str, String)],
        body: Body,
        authenticated: bool,
    ) -> Result<Response, StorageError> {
        let mut request = self.client.request(method, url);
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let (request, sent) = match body {
            Body::Empty => (request, ByteProgress::unread()),
            Body::Json(value) => (request.json(&value), ByteProgress::unread()),
            Body::Bytes(bytes, sent) => (request.body(bytes), sent),
        };
        let request = request.build().map_err(|e| transport(self.provider, e))?;
        if !authenticated {
            return self.execute(publication, request, None, &sent).await;
        }
        // Buffered bodies clone without copying, so the one retry resends
        // them; its bytes are heard again from the start.
        let retry = request.try_clone();
        let used = self.tokens.current().await;
        let response = self.execute(publication, request, Some(&used), &sent).await?;
        if response.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        let rejection = response_error(self.provider, response).await;
        // Refreshing cannot cure a rejection other than the token's, such as
        // Dropbox's missing scope or a suspended account.
        if rejection.failure() != StorageFailure::Authentication {
            return Err(rejection);
        }
        let Some(retry) = retry else {
            return Err(rejection);
        };
        let replacement = self.tokens.rejected(&used).await?;
        self.execute(publication, retry, Some(&replacement), &sent).await
    }
    /// Send one request with `tokens`, labelling the response with the access
    /// they carried: a later replacement must not relabel it. `sent` hears
    /// its body go.
    async fn execute(
        &self,
        publication: Option<&crate::PublicationRequest>,
        mut request: reqwest::Request,
        tokens: Option<&OAuthTokens>,
        sent: &ByteProgress,
    ) -> Result<Response, StorageError> {
        if let Some(tokens) = tokens {
            let mut value = reqwest::header::HeaderValue::try_from(format!(
                "Bearer {}",
                tokens.access_token.as_str()
            ))
            .map_err(|error| StorageFailure::InvalidConfiguration.with_source(error))?;
            value.set_sensitive(true);
            request.headers_mut().insert(reqwest::header::AUTHORIZATION, value);
        }
        if let Some(publication) = publication {
            publication.check()?;
        }
        let mut response = self
            .client
            .execute(request, sent)
            .await
            .map_err(|error| error.into_storage(self.provider))?;
        if let Some(tokens) = tokens {
            response.extensions_mut().insert(tokens.access);
        }
        Ok(response)
    }
}
pub(crate) enum Body {
    Empty,
    Json(Value),
    /// Bytes, and who hears them go: an object's, or none for a body that
    /// carries no object's bytes.
    Bytes(Vec<u8>, ByteProgress),
}
/// A request that got no reply. Its text names every cause, such as the DNS,
/// TLS or connection failure behind reqwest's "error sending request". The
/// kept error's URL is cut to its scheme and host first, so neither its text,
/// its `Debug` nor a walk of its causes shows a path or query.
pub(crate) fn transport(provider: CloudProvider, error: reqwest::Error) -> StorageError {
    let failure = if error.is_builder() {
        StorageFailure::InvalidConfiguration
    } else {
        StorageFailure::Network
    };
    StorageError::Provider {
        provider,
        failure,
        source: Box::new(super::error_text::WithCauses(super::error_text::origin_only(error))),
    }
}

/// The original error response. Its body is never printed; providers may echo secrets.
pub struct ProviderResponse {
    status: u16,
    headers: reqwest::header::HeaderMap,
    /// None when the whole body never arrived.
    body: Option<SecretBytes>,
}
impl ProviderResponse {
    /// The HTTP status returned by the provider.
    pub fn status(&self) -> u16 {
        self.status
    }
    /// Original response headers, including Retry-After. Inspect explicitly;
    /// they are redacted from ordinary error formatting along with the body.
    pub fn headers(&self) -> &reqwest::header::HeaderMap {
        &self.headers
    }
    /// A response carrying `headers`, as a native adapter or fixture saw it.
    pub(crate) fn new(status: u16, headers: reqwest::header::HeaderMap, body: Vec<u8>) -> Self {
        Self { status, headers, body: Some(SecretBytes::new(body)) }
    }
    /// A response whose body coven did not read, or did not get whole.
    pub(crate) fn unread(status: u16, headers: reqwest::header::HeaderMap) -> Self {
        Self { status, headers, body: None }
    }
    /// This response, kept as one that breaks the provider's protocol.
    pub(crate) fn invalid(&self, provider: CloudProvider) -> StorageError {
        let body = self.body().map(|body| SecretBytes::new(body.to_vec()));
        StorageError::Provider {
            provider,
            failure: StorageFailure::Protocol,
            source: Box::new(Self { status: self.status, headers: self.headers.clone(), body }),
        }
    }
    /// A `status` response, asking for `retry_after` seconds of
    /// `Retry-After` when given, classified as `failure`, as the in-memory
    /// provider injects it.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn injected(
        provider: CloudProvider,
        failure: StorageFailure,
        status: u16,
        retry_after: Option<u64>,
    ) -> StorageError {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(seconds) = retry_after {
            headers.insert(reqwest::header::RETRY_AFTER, seconds.into());
        }
        StorageError::Provider {
            provider,
            failure,
            source: Box::new(Self::new(status, headers, Vec::new())),
        }
    }
    /// The provider's requested wait: `Retry-After` as delay-seconds, or as an
    /// HTTP-date less this response's own `Date` (§6.7). Dropbox also
    /// states it in its error body.
    pub(crate) fn retry_after(&self, provider: CloudProvider) -> Option<crate::RetryAfter> {
        use reqwest::header::{DATE, RETRY_AFTER};
        if let Some(value) = self.headers.get(RETRY_AFTER) {
            return Some(retry_after_header(
                value.to_str().unwrap_or_default(),
                self.headers.get(DATE).and_then(|date| date.to_str().ok()),
            ));
        }
        if provider == CloudProvider::Dropbox {
            let value = self.json()?;
            return value["error"]["retry_after"]
                .as_u64()
                .map(|seconds| crate::RetryAfter::Wait(std::time::Duration::from_secs(seconds)));
        }
        None
    }
    pub(crate) fn into_error(self, provider: CloudProvider) -> StorageError {
        StorageError::Provider {
            provider,
            // A body that never arrived names no failure, as an empty one does.
            failure: classify(provider, self.status, self.body().unwrap_or_default()),
            source: Box::new(self),
        }
    }
    /// Inspect the original provider response explicitly at the app boundary.
    /// None when its whole body never arrived, or coven did not read it.
    pub fn body(&self) -> Option<&[u8]> {
        self.body.as_ref().map(SecretBytes::as_bytes)
    }
    /// The body as JSON, when it is JSON.
    pub(crate) fn json(&self) -> Option<Value> {
        serde_json::from_slice(self.body()?).ok()
    }
}

/// The provider response behind `error`, when a provider answered.
pub(crate) fn provider_response(error: &StorageError) -> Option<&ProviderResponse> {
    let StorageError::Provider { source, .. } = error else {
        return None;
    };
    source.downcast_ref::<ProviderResponse>()
}

/// The JSON body of the provider response behind `error`, when it has one.
pub(crate) fn provider_json(error: &StorageError) -> Option<Value> {
    provider_response(error)?.json()
}

/// A Graph error and each error nested in it, under `innerError` or, in
/// older responses, `innererror`.
pub(crate) fn graph_errors(error: &Value) -> impl Iterator<Item = &Value> {
    std::iter::successors(Some(error).filter(|error| error.is_object()), |error| {
        error
            .get("innerError")
            .or_else(|| error.get("innererror"))
            .filter(|inner| inner.is_object())
    })
}
/// An HTTP-date header's time (RFC 9110 §5.6.7), as `Date`, `Last-Modified`
/// and `Retry-After` give it.
pub(crate) fn http_date(value: &str) -> Result<StorageTime, httpdate::Error> {
    let time = httpdate::parse_http_date(value.trim())?;
    Ok(StorageTime::from_system_time(time).expect("an HTTP-date is read as 1970 or later"))
}
/// Interpret HTTP retry timing using the response's clock.
pub(crate) fn retry_after_header(value: &str, date: Option<&str>) -> crate::RetryAfter {
    use crate::RetryAfter;
    use std::time::Duration;
    if let Ok(seconds) = value.trim().parse::<u64>() {
        return RetryAfter::Wait(Duration::from_secs(seconds));
    }
    match (http_date(value), date.map(http_date)) {
        (Ok(retry), Some(Ok(basis))) => {
            RetryAfter::Wait(retry.duration_since(basis).unwrap_or_default())
        }
        _ => RetryAfter::NoTimeBasis,
    }
}

impl ProviderResponse {
    /// The error codes the body states, from each provider's fixed
    /// vocabulary: an OAuth `error` (RFC 6749 §5.2) and Microsoft's
    /// `error_codes`, Dropbox's error tags, Microsoft Graph's `code` and its
    /// inner codes, Google's `status` and `reason`s, Cloudflare's numeric
    /// codes. Never a message, a description or anything else in the body:
    /// those can echo credentials, paths or account names.
    fn codes(&self) -> Vec<String> {
        let Some(value) = self.json() else {
            return Vec::new();
        };
        let mut codes = Vec::new();
        let mut push = |code: Option<String>| {
            if let Some(code) = code.filter(|code| !codes.contains(code)) {
                codes.push(code);
            }
        };
        // Dropbox's asynchronous job status is a tagged body of its own.
        push(dropbox_tags(&value));
        let error = &value["error"];
        push(error.as_str().and_then(fixed_word));
        push(dropbox_tags(error));
        for inner in graph_errors(error) {
            push(inner["code"].as_str().and_then(fixed_word));
        }
        push(error["status"].as_str().and_then(fixed_word));
        for list in [&error["errors"], &error["details"]] {
            for item in list.as_array().into_iter().flatten() {
                push(item["reason"].as_str().and_then(fixed_word));
            }
        }
        for code in value["error_codes"].as_array().into_iter().flatten() {
            push(code.as_u64().map(|code| code.to_string()));
        }
        for item in value["errors"].as_array().into_iter().flatten() {
            push(item["code"].as_u64().map(|code| code.to_string()));
        }
        codes
    }
}
/// A word from a provider's fixed vocabulary: letters, digits, `_`, `.`,
/// `-` and `/`, at most 64 of them. Any other text is not printed.
pub(super) fn fixed_word(word: &str) -> Option<String> {
    let fixed = (1..=64).contains(&word.len())
        && word.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-' | '/'));
    fixed.then(|| word.to_owned())
}
/// Dropbox's nested union tags, such as `path/not_found`.
fn dropbox_tags(value: &Value) -> Option<String> {
    let mut tags = Vec::new();
    let mut union = value;
    while let Some(tag) = union.get(".tag").and_then(Value::as_str).and_then(fixed_word) {
        union = &union[tag.as_str()];
        tags.push(tag);
    }
    (!tags.is_empty()).then(|| tags.join("/"))
}
impl fmt::Debug for ProviderResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderResponse")
            .field("status", &self.status)
            .field("codes", &self.codes())
            .finish_non_exhaustive()
    }
}
/// The status and the body's fixed-vocabulary codes, such as "provider
/// returned HTTP 409 (path/not_found)".
impl fmt::Display for ProviderResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "provider returned HTTP {}", self.status)?;
        let codes = self.codes();
        if !codes.is_empty() {
            write!(f, " ({})", codes.join(", "))?;
        }
        Ok(())
    }
}
impl std::error::Error for ProviderResponse {}

pub(crate) fn invalid_response(
    provider: CloudProvider,
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
) -> StorageError {
    StorageError::Provider {
        provider,
        failure: StorageFailure::Protocol,
        source: Box::new(ProviderResponse::new(status, headers, body)),
    }
}

pub(crate) async fn checked(
    provider: CloudProvider,
    response: Response,
) -> Result<Response, StorageError> {
    if response.status().is_success() {
        return Ok(response);
    }
    Err(response_error(provider, response).await)
}
pub(crate) async fn response_error(provider: CloudProvider, response: Response) -> StorageError {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = match response.bytes().await {
        Ok(body) => body.to_vec(),
        Err(error) => return transport(provider, error),
    };
    ProviderResponse::new(status, headers, body).into_error(provider)
}
pub(crate) fn container_error(mut error: StorageError) -> StorageError {
    match &mut error {
        StorageError::Provider { failure, .. } if *failure == StorageFailure::NotFound => {
            *failure = StorageFailure::ContainerNotFound;
        }
        _ => {}
    }
    error
}
pub(crate) fn classify(provider: CloudProvider, status: u16, body: &[u8]) -> StorageFailure {
    let parsed = match serde_json::from_slice::<Value>(body) {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::debug!(%error, "provider error response is not JSON");
            None
        }
    };
    if let Some(failure) = parsed
        .as_ref()
        .and_then(|value| value["error"].as_str())
        .and_then(super::oauth::classify_error)
    {
        return failure;
    }
    let native = parsed.as_ref().and_then(|value| match provider {
        CloudProvider::Dropbox => dropbox_failure(value),
        CloudProvider::OneDrive => onedrive_failure(value),
        _ => None,
    });
    if let Some(failure) = native {
        return failure;
    }
    match status {
        401 => StorageFailure::Authentication,
        403 => StorageFailure::PermissionDenied,
        404 => StorageFailure::NotFound,
        409 if provider == CloudProvider::Dropbox => StorageFailure::Refused,
        409 | 412 => StorageFailure::AlreadyExists,
        416 => StorageFailure::InvalidRange,
        // Another party's lock on the item lasts only while its work runs.
        423 => StorageFailure::Conflict,
        429 => StorageFailure::RateLimited,
        507 => StorageFailure::QuotaExceeded,
        408 | 500..=599 => StorageFailure::Network,
        _ => StorageFailure::Refused,
    }
}
fn onedrive_failure(value: &Value) -> Option<StorageFailure> {
    Some(match value["error"]["code"].as_str()? {
        "quotaLimitReached" => StorageFailure::QuotaExceeded,
        "InvalidAuthenticationToken" => StorageFailure::Authentication,
        "accessDenied" => StorageFailure::PermissionDenied,
        "itemNotFound" => StorageFailure::NotFound,
        "nameAlreadyExists" => StorageFailure::AlreadyExists,
        "activityLimitReached" => StorageFailure::RateLimited,
        "resourceLocked" => StorageFailure::Conflict,
        _ => return None,
    })
}
/// What Dropbox's answer to adding a folder member says that only a person
/// can fix, on either side: the invited address, or the inviting account's
/// team, plan, email or member limit (§13.2). A retry is answered the same.
fn sharing_refusal(names: &[&str]) -> Option<coven_foundation::sharing::SharingRefusal> {
    use coven_foundation::sharing::SharingRefusal as Refusal;
    let named = |wanted: &[&str]| names.iter().any(|name| wanted.contains(name));
    if named(&["invalid_email"]) {
        Some(Refusal::InvalidAddress)
    } else if named(&["email_unverified"]) {
        Some(Refusal::EmailUnverified)
    } else if named(&["cant_share_outside_team"]) {
        Some(Refusal::TeamSharingOff)
    } else if named(&["insufficient_plan"]) {
        Some(Refusal::PlanWithoutSharing)
    } else if named(&["too_many_members", "too_many_pending_invites"]) {
        Some(Refusal::TooManyMembers)
    } else {
        None
    }
}
fn dropbox_failure(value: &Value) -> Option<StorageFailure> {
    fn tags<'a>(value: &'a Value, result: &mut Vec<&'a str>) {
        if let Some(object) = value.as_object() {
            if let Some(tag) = object.get(".tag").and_then(Value::as_str) {
                result.push(tag);
            }
            for child in object.values().filter(|child| child.is_object()) {
                tags(child, result);
            }
        }
    }
    let mut names = Vec::new();
    if let Some(summary) = value["error_summary"].as_str() {
        names.extend(summary.trim_end_matches('.').split('/'));
    }
    // Dropbox reports its monthly data-transport quota as this AccessError.
    // Other invalid-account-type cases still describe unavailable permissions.
    let transport_limit = names.starts_with(&["invalid_account_type", "feature"])
        || (value["error"][".tag"].as_str() == Some("invalid_account_type")
            && value["error"]["invalid_account_type"][".tag"].as_str() == Some("feature"));
    tags(&value["error"], &mut names);
    tags(&value["failed"], &mut names);
    // Specific native failures take precedence over HTTP 409's many meanings.
    if names.iter().any(|name| {
        matches!(*name, "too_many_requests" | "too_many_write_operations" | "rate_limit")
    }) {
        Some(StorageFailure::RateLimited)
    } else if let Some(refusal) = sharing_refusal(&names) {
        Some(StorageFailure::SharingRefused(refusal))
    } else if names.contains(&"missing_scope") {
        // Refreshing the same authorization cannot add a required scope.
        Some(StorageFailure::InvalidConfiguration)
    } else if names
        .iter()
        .any(|name| matches!(*name, "expired_access_token" | "invalid_access_token"))
    {
        Some(StorageFailure::Authentication)
    } else if names.iter().any(|name| {
        matches!(
            *name,
            "no_permission"
                | "no_write_permission"
                | "access_denied"
                | "not_a_member"
                | "invalid_member"
                | "user_suspended"
        )
    }) {
        Some(StorageFailure::PermissionDenied)
    } else if transport_limit
        || names.iter().any(|name| {
            matches!(
                *name,
                "insufficient_space"
                    | "team_folder_insufficient_space"
                    | "member_folder_insufficient_space"
                    | "upload_traffic_limit_reached"
            )
        })
    {
        Some(StorageFailure::QuotaExceeded)
    } else if names.contains(&"conflict") {
        Some(StorageFailure::AlreadyExists)
    } else if names.contains(&"invalid_root")
        || names.contains(&"invalid_namespace_id")
        || names.contains(&"invalid_id")
    {
        Some(StorageFailure::ContainerNotFound)
    } else if names.contains(&"not_found") || names.contains(&"not_folder") {
        // `not_folder`: a file holds the name of a folder the path needs, so
        // nothing exists beneath it.
        Some(StorageFailure::NotFound)
    } else {
        None
    }
}
pub(crate) async fn json(
    provider: CloudProvider,
    response: Response,
) -> Result<Value, StorageError> {
    Ok(json_response(provider, response).await?.0)
}
#[expect(
    clippy::map_err_ignore,
    reason = "the response is kept as the cause; the parse error adds nothing to it"
)]
pub(crate) async fn json_response(
    provider: CloudProvider,
    response: Response,
) -> Result<(Value, ProviderResponse), StorageError> {
    let response = checked(provider, response).await?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = response.bytes().await.map_err(|error| transport(provider, error))?;
    let value = serde_json::from_slice(&body)
        .map_err(|_| invalid_response(provider, status, headers.clone(), body.to_vec()))?;
    Ok((value, ProviderResponse::new(status, headers, body.to_vec())))
}
pub(crate) fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str, StorageError> {
    value[field]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(StorageFailure::Protocol.with_source("missing string field"))
}
/// The cursor a Dropbox page names for the next: none, absent or null, on
/// its last page; an empty one or one that isn't text is a protocol
/// failure.
pub(crate) fn page_cursor(value: &Value) -> Result<Option<&str>, StorageError> {
    match optional_string(value, "cursor")? {
        Some("") => Err(StorageFailure::Protocol.with_source("empty Dropbox page cursor")),
        cursor => Ok(cursor),
    }
}
/// The next page a Graph listing names in `@odata.nextLink`: none on its
/// last page; a link that isn't text is a protocol failure.
pub(crate) fn next_link(value: &Value) -> Result<Option<&str>, StorageError> {
    match value.get("@odata.nextLink") {
        None => Ok(None),
        Some(_) => string(value, "@odata.nextLink").map(Some),
    }
}
/// An optional nullable provider field must still be text when present.
pub(crate) fn optional_string<'a>(
    value: &'a Value,
    field: &str,
) -> Result<Option<&'a str>, StorageError> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(StorageFailure::Protocol.with_source("non-string optional field")),
    }
}
pub(crate) fn timestamp(value: &Value, field: &str) -> Result<StorageTime, StorageError> {
    rfc3339(string(value, field)?).map_err(|error| StorageFailure::Protocol.with_source(error))
}
/// Why a provider's RFC 3339 date gives no storage time.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DateError {
    #[error("a date that is not RFC 3339: {0}")]
    Malformed(#[from] time::error::Parse),
    #[error("a date before 1970")]
    BeforeEpoch,
}
/// A provider's RFC 3339 date, with any offset, to the nanosecond.
pub(crate) fn rfc3339(value: &str) -> Result<StorageTime, DateError> {
    use time::{format_description::well_known::Rfc3339, OffsetDateTime};
    let time = OffsetDateTime::parse(value, &Rfc3339)?;
    let Ok(seconds) = u64::try_from(time.unix_timestamp()) else {
        return Err(DateError::BeforeEpoch);
    };
    Ok(StorageTime::new(seconds, time.nanosecond()).expect("a time's fraction is below a second"))
}
pub(crate) fn array<'a>(value: &'a Value, field: &str) -> Result<&'a Vec<Value>, StorageError> {
    value[field].as_array().ok_or(StorageFailure::Protocol.with_source("missing array field"))
}
pub(crate) fn endpoint(
    base: &str,
    segments: &[&str],
    query: &[(&str, &str)],
) -> Result<String, StorageError> {
    let mut url = url::Url::parse(base)
        .map_err(|error| StorageFailure::InvalidConfiguration.with_source(error))?;
    url.path_segments_mut()
        .map_err(|()| {
            StorageFailure::InvalidConfiguration.with_source("provider endpoint cannot hold paths")
        })?
        .pop_if_empty()
        .extend(segments);
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query.iter().copied());
    }
    Ok(url.into())
}
pub(crate) fn same_origin(base: &str, target: &str) -> Result<(), StorageError> {
    let base = url::Url::parse(base)
        .map_err(|error| StorageFailure::InvalidConfiguration.with_source(error))?;
    let target =
        url::Url::parse(target).map_err(|error| StorageFailure::Protocol.with_source(error))?;
    if target.origin() != base.origin()
        || !target.username().is_empty()
        || target.password().is_some()
    {
        return Err(StorageFailure::Protocol.with_source("provider URL crossed origins"));
    }
    Ok(())
}
pub(crate) fn validate_content_range(header: &str, range: ByteRange) -> Result<u64, StorageError> {
    let (bounds, total) = header
        .strip_prefix("bytes ")
        .and_then(|h| h.split_once('/'))
        .ok_or(StorageFailure::Protocol.with_source("invalid Content-Range"))?;
    let total: u64 = total.parse().map_err(|error| StorageFailure::Protocol.with_source(error))?;
    if range.start() < total
        && range.end() > total
        && bounds == format!("{}-{}", range.start(), total - 1)
    {
        return Err(StorageFailure::InvalidRange.into());
    }
    if bounds != format!("{}-{}", range.start(), range.end() - 1) || range.end() > total {
        return Err(StorageFailure::Protocol.with_source("Content-Range disagrees with request"));
    }
    Ok(total)
}

pub(crate) async fn verify_published_part(
    storage: &dyn crate::ProviderOps,
    session: &mut crate::UploadSession,
    bytes: &[u8],
    end: u64,
) -> Result<(), StorageError> {
    compare_published_part(storage, session, bytes, end).await?;
    session.confirmed = end;
    if end == session.total {
        session.state = crate::session::SessionState::Complete;
    }
    Ok(())
}

pub(crate) async fn compare_published_part(
    storage: &dyn crate::ProviderOps,
    session: &crate::UploadSession,
    bytes: &[u8],
    end: u64,
) -> Result<(), StorageError> {
    let range = ByteRange::new(session.confirmed, end)?;
    let actual = storage.read_object(session.path(), Some(range)).await?;
    actual.check(session.path(), Some(range))?;
    if actual.metadata.size != session.total || actual.bytes != bytes {
        return Err(StorageFailure::AlreadyExists.into());
    }
    Ok(())
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
