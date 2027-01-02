use super::*;
use crate::providers::tests::{response, TestServer};
use axum::Router;
use coven_foundation::sharing::SharingRefusal;

/// GET `url` through the providers' client, as a OneDrive call.
async fn get(url: &str) -> Result<reqwest::Response, StorageError> {
    let client = crate::providers::tests::http_client();
    client.send(CloudProvider::OneDrive, client.request(reqwest::Method::GET, url)).await
}

#[test]
fn malformed_provider_timestamps_are_protocol_failures_with_the_parse_cause() {
    use std::error::Error;

    fn check_cause<E: Error + 'static>(error: &StorageError, expected: E) {
        let cause = error.source().unwrap().downcast_ref::<E>().unwrap();
        assert_eq!(cause.to_string(), expected.to_string());
    }

    for value in ["not-a-timestamp", "2026-99-06T00:00:00Z"] {
        let error = timestamp(&serde_json::json!({"stored_at": value}), "stored_at").unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Protocol);
        let cause =
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                .unwrap_err();
        check_cause(&error, DateError::from(cause));
    }
}

#[test]
fn oauth_error_codes_determine_the_action_before_http_status() {
    // S3 classifies the Google token endpoint's replies to GCS admin sign-in.
    for provider in [CloudProvider::S3, CloudProvider::Dropbox, CloudProvider::OneDrive] {
        for (code, expected) in [
            ("invalid_grant", StorageFailure::Authentication),
            ("invalid_client", StorageFailure::InvalidConfiguration),
            ("unauthorized_client", StorageFailure::InvalidConfiguration),
            ("deleted_client", StorageFailure::InvalidConfiguration),
            ("invalid_scope", StorageFailure::InvalidConfiguration),
            ("invalid_resource", StorageFailure::InvalidConfiguration),
            ("invalid_request", StorageFailure::InvalidConfiguration),
            ("unsupported_grant_type", StorageFailure::InvalidConfiguration),
            ("unsupported_response_type", StorageFailure::InvalidConfiguration),
            ("interaction_required", StorageFailure::Authentication),
            ("consent_required", StorageFailure::Authentication),
            ("temporarily_unavailable", StorageFailure::Network),
            ("server_error", StorageFailure::Network),
            ("access_denied", StorageFailure::PermissionDenied),
        ] {
            let body = serde_json::json!({"error": code}).to_string();
            for status in [400, 401, 403] {
                assert_eq!(
                    classify(provider, status, body.as_bytes()),
                    expected,
                    "{provider:?}: {status}, {code}"
                );
            }
        }
        for (status, expected) in [
            (400, StorageFailure::Refused),
            (429, StorageFailure::RateLimited),
            (503, StorageFailure::Network),
        ] {
            assert_eq!(classify(provider, status, br#"{"error":"unrecognized_error"}"#), expected);
        }
    }
}

#[test]
fn typed_provider_error_mapping() {
    let cases = [
        (CloudProvider::Dropbox, 416, serde_json::Value::Null, StorageFailure::InvalidRange),
        (
            CloudProvider::Dropbox,
            409,
            serde_json::json!({"error_summary":"path/insufficient_space/..."}),
            StorageFailure::QuotaExceeded,
        ),
        (
            CloudProvider::Dropbox,
            409,
            serde_json::json!({"error_summary":"path/not_found/..."}),
            StorageFailure::NotFound,
        ),
        (
            CloudProvider::Dropbox,
            409,
            serde_json::json!({"error_summary":"path/not_folder/..."}),
            StorageFailure::NotFound,
        ),
        (
            CloudProvider::Dropbox,
            409,
            serde_json::json!({"error_summary":"path/no_permission/..."}),
            StorageFailure::PermissionDenied,
        ),
        (
            CloudProvider::OneDrive,
            507,
            serde_json::json!({"error":{"code":"quotaLimitReached"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            CloudProvider::OneDrive,
            401,
            serde_json::json!({"error":{"code":"InvalidAuthenticationToken"}}),
            StorageFailure::Authentication,
        ),
        (
            CloudProvider::OneDrive,
            403,
            serde_json::json!({"error":{"code":"accessDenied"}}),
            StorageFailure::PermissionDenied,
        ),
        (
            CloudProvider::OneDrive,
            404,
            serde_json::json!({"error":{"code":"itemNotFound"}}),
            StorageFailure::NotFound,
        ),
    ];
    for (provider, status, body, expected) in cases {
        assert_eq!(classify(provider, status, &serde_json::to_vec(&body).unwrap()), expected);
    }
    assert_eq!(
        classify(CloudProvider::Dropbox, 503, b"upstream unavailable"),
        StorageFailure::Network
    );
}
#[tokio::test]
async fn ranged_reads_refuse_ignored_ranges_and_wrong_offsets() {
    let server =
        TestServer::new(Router::new().fallback(|| async { response(200, "abcdefgh") })).await;
    let response = get(&server.url).await.unwrap();
    assert!(matches!(
        read_response(
            CloudProvider::Dropbox,
            response,
            Some(ByteRange::new(3, 7).unwrap())
        )
        .await,
        Err(error) if error.failure() == StorageFailure::Protocol
    ));
    assert!(validate_content_range("bytes 0-3/8", ByteRange::new(3, 7).unwrap()).is_err());
    assert!(validate_content_range("bytes 3-6/6", ByteRange::new(3, 7).unwrap()).is_err());
}
#[tokio::test]
async fn network_errors_are_distinct_and_response_bodies_do_not_print() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let error = get(&format!("http://{address}")).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    assert!(error.retryable());
    assert!(!error.answered(), "a refused connection is no answer");
    // A server error is classified Network, but the provider answered (E5).
    let outage = ProviderResponse::new(503, reqwest::header::HeaderMap::new(), Vec::new())
        .into_error(CloudProvider::OneDrive);
    assert_eq!(outage.failure(), StorageFailure::Network);
    assert!(outage.answered());
    let source = ProviderResponse {
        status: 403,
        headers: reqwest::header::HeaderMap::new(),
        body: Some(SecretBytes::new(b"secret echoed by provider".to_vec())),
    };
    assert!(!format!("{source:?} {source}").contains("secret"));
}

#[test]
fn dropbox_protocol_states_are_not_create_conflicts() {
    for (tag, expected) in [
        ("closed", StorageFailure::Refused),
        ("incorrect_offset", StorageFailure::Refused),
        ("too_many_write_operations", StorageFailure::RateLimited),
        ("too_many_requests", StorageFailure::RateLimited),
        ("rate_limit", StorageFailure::RateLimited),
        ("access_error/no_permission", StorageFailure::PermissionDenied),
    ] {
        let body = serde_json::json!({"error_summary":format!("{tag}/...")}).to_string();
        assert_eq!(classify(CloudProvider::Dropbox, 409, body.as_bytes()), expected, "{tag}");
    }
    assert_eq!(classify(CloudProvider::Dropbox, 200, br#"{".tag":"failed","failed":{".tag":"access_error","access_error":{".tag":"no_permission"}}}"#), StorageFailure::PermissionDenied);
}

#[test]
fn dropbox_native_failures_in_tags_and_summary_prefixes() {
    use serde_json::json;

    let cases = [
        (
            409,
            "path/no_write_permission",
            json!({".tag":"path","path":{"reason":{".tag":"no_write_permission"},"upload_session_id":"session"}}),
            StorageFailure::PermissionDenied,
        ),
        (
            409,
            "path/upload_traffic_limit_reached",
            json!({".tag":"path","path":{".tag":"upload_traffic_limit_reached"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            409,
            "path/team_folder_insufficient_space",
            json!({".tag":"path","path":{".tag":"team_folder_insufficient_space"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            409,
            "path/member_folder_insufficient_space",
            json!({".tag":"path","path":{".tag":"member_folder_insufficient_space"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            409,
            "path/insufficient_space",
            json!({".tag":"path","path":{".tag":"insufficient_space"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            403,
            "invalid_account_type/feature",
            json!({".tag":"invalid_account_type","invalid_account_type":{".tag":"feature"}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            403,
            "invalid_account_type/endpoint",
            json!({".tag":"invalid_account_type","invalid_account_type":{".tag":"endpoint"}}),
            StorageFailure::PermissionDenied,
        ),
        (401, "user_suspended", json!({".tag":"user_suspended"}), StorageFailure::PermissionDenied),
        (
            401,
            "missing_scope",
            json!({".tag":"missing_scope","required_scope":"files.content.write"}),
            StorageFailure::InvalidConfiguration,
        ),
        (
            401,
            "expired_access_token",
            json!({".tag":"expired_access_token"}),
            StorageFailure::Authentication,
        ),
        (
            401,
            "invalid_access_token",
            json!({".tag":"invalid_access_token"}),
            StorageFailure::Authentication,
        ),
        (409, "rate_limit", json!({".tag":"rate_limit"}), StorageFailure::RateLimited),
        (
            409,
            "bad_member/invalid_email",
            json!({".tag":"bad_member","bad_member":{".tag":"invalid_email","invalid_email":"x"}}),
            StorageFailure::SharingRefused(SharingRefusal::InvalidAddress),
        ),
        (
            409,
            "email_unverified",
            json!({".tag":"email_unverified"}),
            StorageFailure::SharingRefused(SharingRefusal::EmailUnverified),
        ),
        (
            409,
            "cant_share_outside_team",
            json!({".tag":"cant_share_outside_team"}),
            StorageFailure::SharingRefused(SharingRefusal::TeamSharingOff),
        ),
        (
            409,
            "insufficient_plan",
            json!({".tag":"insufficient_plan"}),
            StorageFailure::SharingRefused(SharingRefusal::PlanWithoutSharing),
        ),
        (
            409,
            "too_many_members",
            json!({".tag":"too_many_members"}),
            StorageFailure::SharingRefused(SharingRefusal::TooManyMembers),
        ),
        (
            409,
            "too_many_pending_invites",
            json!({".tag":"too_many_pending_invites"}),
            StorageFailure::SharingRefused(SharingRefusal::TooManyMembers),
        ),
        (
            409,
            "path/too_many_write_operations",
            json!({".tag":"path","path":{".tag":"too_many_write_operations"}}),
            StorageFailure::RateLimited,
        ),
        (
            429,
            "too_many_requests",
            json!({"reason":{".tag":"too_many_requests"},"retry_after":37}),
            StorageFailure::RateLimited,
        ),
    ];
    for (status, summary, error, expected) in cases {
        let mut bodies = vec![json!({"error":error})];
        for suffix in ["", ".", "/...", "/detail/..."] {
            bodies.push(json!({"error_summary":format!("{summary}{suffix}")}));
        }
        for body in bodies {
            assert_eq!(
                classify(CloudProvider::Dropbox, status, body.to_string().as_bytes()),
                expected,
                "HTTP {status}: {body}"
            );
        }
    }
}

#[test]
fn dropbox_category_precedence_preserves_specific_failures() {
    use serde_json::json;

    for (status, body, expected) in [
        (
            409,
            json!({"error_summary":"path/conflict/file/...","error":{".tag":"path","path":{".tag":"no_write_permission"}}}),
            StorageFailure::PermissionDenied,
        ),
        (
            409,
            json!({"error_summary":"path/conflict/file/...","error":{".tag":"path","path":{".tag":"team_folder_insufficient_space"}}}),
            StorageFailure::QuotaExceeded,
        ),
        (
            401,
            json!({"error_summary":"expired_access_token/...","error":{".tag":"missing_scope","required_scope":"files.content.write"}}),
            StorageFailure::InvalidConfiguration,
        ),
        (
            409,
            json!({"error_summary":"path/no_write_permission/...","error":{".tag":"rate_limit"}}),
            StorageFailure::RateLimited,
        ),
        (
            200,
            json!({".tag":"failed","failed":{".tag":"remove_folder_member_error","remove_folder_member_error":{".tag":"access_error","access_error":{".tag":"no_permission"}}}}),
            StorageFailure::PermissionDenied,
        ),
        (409, json!({"error_summary":"path/conflict/file/..."}), StorageFailure::AlreadyExists),
        (
            409,
            json!({"error_summary":"path/no_write_permission_extra/..."}),
            StorageFailure::Refused,
        ),
        (409, json!({"error_summary":"path/unknown_error/..."}), StorageFailure::Refused),
        (
            403,
            json!({"error_summary":"invalid_account_type/feature_extra/..."}),
            StorageFailure::PermissionDenied,
        ),
        (
            403,
            json!({"error":{".tag":"invalid_account_type","invalid_account_type":{".tag":"endpoint"},"detail":{".tag":"feature"}}}),
            StorageFailure::PermissionDenied,
        ),
    ] {
        assert_eq!(
            classify(CloudProvider::Dropbox, status, body.to_string().as_bytes()),
            expected,
            "HTTP {status}: {body}"
        );
    }
}

async fn dropbox_classifies_a_native_error(
    status: u16,
    body: serde_json::Value,
    expected: StorageFailure,
    retryable: bool,
) {
    let body = body.to_string();
    let reply = body.clone();
    let server = TestServer::new(Router::new().fallback(move || {
        let reply = reply.clone();
        async move {
            axum::http::Response::builder()
                .status(status)
                .header("Retry-After", "86400")
                .header("X-Dropbox-Request-Id", "secret-request-id")
                .body(axum::body::Body::from(reply))
                .unwrap()
        }
    }))
    .await;
    let response = get(&server.url).await.unwrap();
    let error = checked(CloudProvider::Dropbox, response).await.unwrap_err();
    assert_eq!(error.failure(), expected, "{body}");
    assert_eq!(error.retryable(), retryable, "{body}");
    assert!(!format!("{error} {error:?}").contains("secret-request-id"));
    let StorageError::Provider { provider, source, .. } = error else {
        panic!("native response discarded")
    };
    assert_eq!(provider, CloudProvider::Dropbox);
    let response = source.downcast_ref::<ProviderResponse>().unwrap();
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()["retry-after"], "86400");
    assert_eq!(response.headers()["x-dropbox-request-id"], "secret-request-id");
    assert_eq!(response.body().unwrap(), body.as_bytes());
}

coven_foundation::test_cases! {
    tokio::test;
    dropbox_classifies_a_native_error;
    a_dropbox_rate_limit_keeps_its_wait_and_cause(
        409,
        serde_json::json!({"error_summary":"rate_limit/...","error":{".tag":"rate_limit"},"retry_after":86400}),
        StorageFailure::RateLimited,
        true
    );
    a_dropbox_request_limit_keeps_its_wait_and_cause(
        429,
        serde_json::json!({"error":{"reason":{".tag":"too_many_requests"},"retry_after":37}}),
        StorageFailure::RateLimited,
        true
    );
    a_dropbox_traffic_limit_is_a_quota_and_keeps_its_cause(
        409,
        serde_json::json!({"error":{".tag":"path","path":{".tag":"upload_traffic_limit_reached"}},"retry_after":86400}),
        StorageFailure::QuotaExceeded,
        false
    );
    a_dropbox_account_type_limit_is_a_quota_and_keeps_its_cause(
        403,
        serde_json::json!({"error":{".tag":"invalid_account_type","invalid_account_type":{".tag":"feature"}},"retry_after":86400}),
        StorageFailure::QuotaExceeded,
        false
    );
    a_suspended_dropbox_user_is_denied_and_keeps_its_cause(
        401,
        serde_json::json!({"error":{".tag":"user_suspended"}}),
        StorageFailure::PermissionDenied,
        false
    );
    a_missing_dropbox_scope_is_a_configuration_failure_and_keeps_its_cause(
        401,
        serde_json::json!({"error":{".tag":"missing_scope","required_scope":"files.content.write"}}),
        StorageFailure::InvalidConfiguration,
        false
    );
}

#[test]
fn malformed_range_replies_are_provider_errors() {
    for header in ["bytes 0-3/8", "bytes 3-6/6", "bytes 3-6/*", "bytes 3-6/bad"] {
        assert_eq!(
            validate_content_range(header, ByteRange::new(3, 7).unwrap()).unwrap_err().failure(),
            StorageFailure::Protocol,
            "{header}"
        );
    }
}

#[tokio::test]
async fn malformed_success_keeps_the_original_response() {
    let server = TestServer::new(
        Router::new().fallback(|| async { response(200, "not-json credential-echo") }),
    )
    .await;
    let response = get(&server.url).await.unwrap();
    let error = json(CloudProvider::OneDrive, response).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Protocol);
    assert!(!format!("{error} {error:?}").contains("credential-echo"));
    let StorageError::Provider { source, .. } = error else { panic!("native response discarded") };
    let response = source.downcast_ref::<ProviderResponse>().unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.body().unwrap(), b"not-json credential-echo");
}

async fn throttling_keeps_its_headers_unprinted(provider: CloudProvider) {
    let server = TestServer::new(Router::new().fallback(|| async {
        axum::http::Response::builder()
            .status(429)
            .header("Retry-After", "37")
            .header("X-Request-Id", "secret-request-id")
            .body(axum::body::Body::from("secret-native-cause"))
            .unwrap()
    }))
    .await;
    let response = get(&server.url).await.unwrap();
    let error = checked(provider, response).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::RateLimited);
    assert!(error.retryable());
    assert!(!format!("{error} {error:?}").contains("secret"));
    let StorageError::Provider { source, .. } = error else { panic!("native response discarded") };
    let response = source.downcast_ref::<ProviderResponse>().unwrap();
    assert_eq!(response.headers()["retry-after"], "37");
    assert_eq!(response.headers()["x-request-id"], "secret-request-id");
    assert_eq!(response.body().unwrap(), b"secret-native-cause");
}

coven_foundation::test_cases! {
    tokio::test;
    throttling_keeps_its_headers_unprinted;
    dropbox_throttling_retains_headers_without_printing_them(CloudProvider::Dropbox);
    onedrive_throttling_retains_headers_without_printing_them(CloudProvider::OneDrive);
}

async fn an_interrupted_body_keeps_its_failure(provider: CloudProvider) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 3-6/8\r\nConnection: close\r\n\r\nx").await.unwrap();
        socket.shutdown().await.unwrap();
    });
    let response = get(&format!("http://{address}")).await.unwrap();
    let error =
        read_response(provider, response, Some(ByteRange::new(3, 7).unwrap())).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    assert!(!error.answered(), "an interrupted body is no usable response");
    let StorageError::Provider { source, .. } = error else { panic!("transport cause discarded") };
    assert!(source.source().is_some_and(|cause| cause.is::<reqwest::Error>()));
    server.await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_interrupted_body_keeps_its_failure;
    an_interrupted_dropbox_body_keeps_the_transport_failure(CloudProvider::Dropbox);
    an_interrupted_onedrive_body_keeps_the_transport_failure(CloudProvider::OneDrive);
}

async fn a_ranged_body_of_another_length_is_refused(body: &'static str) {
    let server = TestServer::new(Router::new().fallback(move || async move {
        axum::http::Response::builder()
            .status(206)
            .header("Content-Range", "bytes 3-6/8")
            .body(axum::body::Body::from(body))
            .unwrap()
    }))
    .await;
    let response = get(&server.url).await.unwrap();
    assert_eq!(
        read_response(CloudProvider::Dropbox, response, Some(ByteRange::new(3, 7).unwrap()))
            .await
            .unwrap_err()
            .failure(),
        StorageFailure::Protocol
    );
}

coven_foundation::test_cases! {
    tokio::test;
    a_ranged_body_of_another_length_is_refused;
    a_ranged_body_shorter_than_its_interval_is_refused("abc");
    a_ranged_body_longer_than_its_interval_is_refused("abcde");
}

#[test]
fn a_valid_provider_clamp_identifies_a_range_past_eof() {
    assert!(matches!(
        validate_content_range("bytes 3-5/6", ByteRange::new(3, 7).unwrap()),
        Err(error) if error.failure() == StorageFailure::InvalidRange
    ));
    for header in ["bytes 3-4/6", "bytes 2-5/6", "bytes 3-6/6", "bytes 5-3/6", "bytes 3-x/6"] {
        assert_eq!(
            validate_content_range(header, ByteRange::new(3, 7).unwrap()).unwrap_err().failure(),
            StorageFailure::Protocol
        );
    }
}

async fn read_response(
    provider: CloudProvider,
    response: reqwest::Response,
    range: Option<ByteRange>,
) -> Result<Vec<u8>, StorageError> {
    let metadata = crate::StoredObject {
        path: crate::ObjectPath::floor(crate::test_utils::STORE_ID),
        size: 8,
        stored_at: coven_format::value::StorageTime::new(0, 0).unwrap(),
        time_resolution: std::time::Duration::from_secs(1),
        object_id: "object".into(),
        revision: "1".into(),
        replace_token: "1".into(),
        checksum: None,
    };
    Ok(crate::providers::http_body::stream(provider, response, metadata, range)
        .await?
        .collect(8)
        .await?
        .bytes)
}

struct ControlledPublication(std::sync::atomic::AtomicBool);
impl crate::PublicationGate for ControlledPublication {
    fn check(&self, _: &crate::ObjectPath) -> Result<(), StorageError> {
        if self.0.load(std::sync::atomic::Ordering::SeqCst) {
            Ok(())
        } else {
            Err(StorageFailure::CatchUpRequired.into())
        }
    }
}

#[tokio::test]
async fn publication_is_rechecked_after_waiting_for_tokens() {
    use std::{
        future::Future,
        sync::{atomic::Ordering, Arc},
        task::Poll,
    };
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = requests.clone();
    let server = TestServer::new(Router::new().fallback(move || {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            response(200, "published")
        }
    }))
    .await;
    let session = crate::providers::tests::session(CloudProvider::Dropbox);
    let gate = Arc::new(ControlledPublication(std::sync::atomic::AtomicBool::new(true)));
    let publication = crate::PublicationRequest::new(
        gate.clone(),
        crate::ObjectPath::floor(crate::test_utils::STORE_ID),
        crate::ObjectNote::Plain,
    );
    let tokens = session.tokens.hold().await;
    let mut request =
        Box::pin(session.publish(&publication, Method::POST, &server.url, &[], Body::Empty, true));
    std::future::poll_fn(|cx| {
        assert!(request.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    gate.0.store(false, Ordering::SeqCst);
    drop(tokens);
    assert_eq!(request.await.unwrap_err().failure(), StorageFailure::CatchUpRequired);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    gate.0.store(true, Ordering::SeqCst);
    session.publish(&publication, Method::POST, &server.url, &[], Body::Empty, true).await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// A OneDrive endpoint that rejects every token in `rejected` with HTTP 401 and
/// records each request's token and body.
async fn rejecting_server(
    rejected: &'static [&'static str],
    body: &'static str,
) -> (TestServer, Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>) {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = seen.clone();
    let server = TestServer::new(Router::new().fallback(
        move |headers: axum::http::HeaderMap, bytes: axum::body::Bytes| {
            let observed = observed.clone();
            async move {
                let token = headers["authorization"].to_str().unwrap().to_owned();
                observed.lock().unwrap().push((token.clone(), bytes.to_vec()));
                if rejected.iter().any(|t| token == format!("Bearer {t}")) {
                    response(401, body)
                } else {
                    response(200, "ok")
                }
            }
        },
    ))
    .await;
    (server, seen)
}

fn session_with(
    provider: CloudProvider,
    custody: Arc<crate::token_custody::tests::CountingCustody>,
) -> OAuthSession {
    OAuthSession::new(
        provider,
        OAuthTokens {
            client_id: "test-client".into(),
            access: crate::providers::tests::full_access(provider),
            access_token: coven_crypto::SecretText::new("token".into()),
            refresh_token: None,
        },
        custody,
        Arc::new(coven_foundation::clock::FixedClock::new(std::time::SystemTime::UNIX_EPOCH)),
        crate::providers::tests::http_client(),
    )
    .unwrap()
}

const AUTH_ERROR: &str = r#"{"error":{"code":"InvalidAuthenticationToken"}}"#;

#[tokio::test]
async fn a_rejected_token_refreshes_once_and_retries_the_same_request_once() {
    let custody = crate::token_custody::tests::CountingCustody::new(false);
    let session = session_with(CloudProvider::OneDrive, custody.clone());
    let (server, seen) = rejecting_server(&["token"], AUTH_ERROR).await;
    let reply = session
        .send(
            Method::PUT,
            &server.url,
            &[],
            Body::Bytes(b"part".to_vec(), crate::ByteProgress::unread()),
            true,
        )
        .await
        .unwrap();
    assert_eq!(reply.status(), 200);
    session.send(Method::GET, &server.url, &[], Body::Empty, true).await.unwrap();
    assert_eq!(custody.count(), 1);
    let seen = seen.lock().unwrap();
    let tokens: Vec<_> = seen.iter().map(|(token, _)| token.as_str()).collect();
    assert_eq!(tokens, ["Bearer token", "Bearer refreshed-0", "Bearer refreshed-0"]);
    assert_eq!(seen[0].1, b"part");
    assert_eq!(seen[1].1, b"part", "the retry resends the same body");
}

#[tokio::test]
async fn a_second_rejection_reaches_the_caller_without_another_refresh() {
    let custody = crate::token_custody::tests::CountingCustody::new(false);
    let session = session_with(CloudProvider::OneDrive, custody.clone());
    let (server, seen) = rejecting_server(&["token", "refreshed-0"], AUTH_ERROR).await;
    let reply = session.send(Method::GET, &server.url, &[], Body::Empty, true).await.unwrap();
    assert_eq!(
        checked(CloudProvider::OneDrive, reply).await.unwrap_err().failure(),
        StorageFailure::Authentication
    );
    assert_eq!(custody.count(), 1);
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn concurrent_rejected_requests_share_one_refresh() {
    let custody = crate::token_custody::tests::CountingCustody::new(false);
    let session = session_with(CloudProvider::OneDrive, custody.clone());
    let (server, _) = rejecting_server(&["token"], AUTH_ERROR).await;
    let send = || session.send(Method::GET, &server.url, &[], Body::Empty, true);
    let (a, b, c, d) = tokio::join!(send(), send(), send(), send());
    for reply in [a, b, c, d] {
        assert_eq!(reply.unwrap().status(), 200);
    }
    assert_eq!(custody.count(), 1);
}

#[tokio::test]
async fn rejections_a_refresh_cannot_cure_do_not_refresh() {
    let custody = crate::token_custody::tests::CountingCustody::new(false);
    let session = session_with(CloudProvider::Dropbox, custody.clone());
    let (server, seen) = rejecting_server(
        &["token"],
        r#"{"error_summary":"missing_scope/..","error":{".tag":"missing_scope","required_scope":"files.content.write"}}"#,
    )
    .await;
    let error = session.send(Method::POST, &server.url, &[], Body::Empty, true).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::InvalidConfiguration);
    assert_eq!(custody.count(), 0);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_refresh_its_custody_cannot_commit_fails_the_request_without_retrying() {
    let custody = crate::token_custody::tests::CountingCustody::new(true);
    let session = session_with(CloudProvider::OneDrive, custody.clone());
    let (server, seen) = rejecting_server(&["token"], AUTH_ERROR).await;
    let error = session.send(Method::GET, &server.url, &[], Body::Empty, true).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::File);
    assert_eq!(seen.lock().unwrap().len(), 1);
    // Nothing was installed: the next request still sends the rejected token.
    session.send(Method::GET, &server.url, &[], Body::Empty, true).await.unwrap_err();
    assert!(seen.lock().unwrap().iter().all(|(token, _)| token == "Bearer token"));
}

/// An error response prints its status and the codes its body states from
/// each provider's fixed vocabulary, never a message, a description, an
/// account or a path, and never a "code" that isn't a short word.
#[test]
fn provider_responses_name_their_fixed_vocabulary_codes() {
    use serde_json::json;
    for (status, body, expected) in [
        (
            409,
            json!({"error_summary": "path/not_found/..", "error": {".tag": "path", "path": {".tag": "not_found"}}, "user_message": {"text": "secret"}}),
            "provider returned HTTP 409 (path/not_found)",
        ),
        (
            200,
            json!({".tag": "failed", "failed": {".tag": "insufficient_quota"}}),
            "provider returned HTTP 200 (failed/insufficient_quota)",
        ),
        (
            404,
            json!({"error": {"code": "itemNotFound", "message": "secret item", "innerError": {"code": "resourceNotFound", "request-id": "secret-id"}}}),
            "provider returned HTTP 404 (itemNotFound, resourceNotFound)",
        ),
        (
            403,
            json!({"error": {"code": 403, "message": "secret", "status": "PERMISSION_DENIED", "errors": [{"reason": "forbidden", "message": "secret"}], "details": [{"reason": "IAM_PERMISSION_DENIED", "metadata": {"permission": "secret"}}]}}),
            "provider returned HTTP 403 (PERMISSION_DENIED, forbidden, IAM_PERMISSION_DENIED)",
        ),
        (
            400,
            json!({"error": "invalid_grant", "error_description": "AADSTS70000: secret", "error_codes": [70000], "trace_id": "secret"}),
            "provider returned HTTP 400 (invalid_grant, 70000)",
        ),
        (
            403,
            json!({"success": false, "errors": [{"code": 10000, "message": "secret"}]}),
            "provider returned HTTP 403 (10000)",
        ),
        (
            400,
            json!({"error": "secret ana@example.com", "error_description": "secret"}),
            "provider returned HTTP 400",
        ),
        (500, json!("secret"), "provider returned HTTP 500"),
    ] {
        let response = ProviderResponse::new(
            status,
            reqwest::header::HeaderMap::new(),
            body.to_string().into_bytes(),
        );
        assert_eq!(response.to_string(), expected);
        let debug = format!("{response:?}");
        assert!(!debug.contains("secret"), "{debug}");
    }
}

/// The signed-in account takes the one spelling member access compares:
/// trimmed and lowercase. One that is only spaces is empty.
async fn the_signed_in_account_takes_one_spelling(email: &'static str, expected: Option<&str>) {
    let server = TestServer::new(Router::new().fallback(move || async move {
        crate::providers::tests::json(serde_json::json!({ "email": email }))
    }))
    .await;
    let session = crate::providers::tests::session(CloudProvider::Dropbox);
    let account = session.account_at(&server.url).await;
    match expected {
        Some(expected) => assert_eq!(account.unwrap(), expected),
        None => assert_eq!(account.unwrap_err().failure(), StorageFailure::Protocol),
    }
}

coven_foundation::test_cases! {
    tokio::test;
    the_signed_in_account_takes_one_spelling;
    the_signed_in_account_is_trimmed_and_lowercase(
        " Owner@Example.TEST ",
        Some("owner@example.test")
    );
    a_signed_in_account_of_spaces_is_a_protocol_error("  ", None);
}

/// A OneDrive account that replies `me`, with no mail address, is named by
/// its principal name.
async fn named_by_the_principal_name(me: serde_json::Value) {
    let server = TestServer::new(Router::new().fallback(move || {
        let me = me.clone();
        async move { crate::providers::tests::json(me) }
    }))
    .await;
    let session = crate::providers::tests::session(CloudProvider::OneDrive);
    assert_eq!(session.account_at(&server.url).await.unwrap(), "ana@example.com");
}

#[tokio::test]
async fn onedrive_uses_the_principal_name_when_mail_is_null() {
    named_by_the_principal_name(
        serde_json::json!({"mail": null, "userPrincipalName": "ANA@example.com"}),
    )
    .await;
}

/// A Graph page's next link: none on the last page, and anything but
/// non-empty text a protocol failure, whichever listing reads it.
#[test]
fn a_graph_next_link_is_absent_or_text() {
    use serde_json::json;
    assert_eq!(next_link(&json!({"value": []})).unwrap(), None);
    assert_eq!(
        next_link(&json!({"@odata.nextLink": "https://graph.microsoft.com/v1.0/next"})).unwrap(),
        Some("https://graph.microsoft.com/v1.0/next")
    );
    for link in [json!(""), json!(null), json!(7)] {
        let error = next_link(&json!({ "@odata.nextLink": link })).unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Protocol);
    }
}
