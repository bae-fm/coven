use super::*;
use crate::providers::http::ProviderResponse;
use crate::RetryAfter;
use std::error::Error;
use std::time::Duration;

/// The reply S3 refused a request with, as the error keeps it.
pub(super) fn native_reply(error: &StorageError) -> &ProviderResponse {
    assert!(matches!(error, StorageError::Provider { provider: CloudProvider::S3, .. }));
    error.source().unwrap().source().unwrap().downcast_ref().unwrap()
}

fn message(text: &str) -> String {
    format!("<Message>{text}</Message>")
}

#[tokio::test]
async fn coded_error_responses_preserve_their_classification_and_cause() {
    use StorageFailure::{
        Conflict, Network, PermissionDenied, QuotaExceeded, RateLimited, Refused,
    };
    let cases = [
        ("RequestTimeout", 400, Network, true),
        ("ConditionalRequestConflict", 409, Conflict, false),
        ("ConcurrentModification", 409, Conflict, false),
        ("OperationAborted", 409, Conflict, false),
        ("OverQuota", 403, QuotaExceeded, false),
        ("QuotaExceeded", 403, QuotaExceeded, false),
        ("InsufficientStorage", 507, QuotaExceeded, false),
        ("UnknownStorageError", 507, QuotaExceeded, false),
        ("UnknownProviderError", 400, Refused, false),
        ("AccessDenied", 403, PermissionDenied, false),
        ("SlowDown", 503, RateLimited, true),
        ("ServiceUnavailable", 503, Network, true),
    ];
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    let mut actual = Vec::new();
    for (code, status, _, _) in cases {
        state.lock().unwrap().forced_error = Some((code, status));
        let error = storage.list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
        assert_eq!(native_code(&error), Some(code));
        let native = native_reply(&error);
        assert_eq!(native.status(), status);
        assert!(
            String::from_utf8_lossy(native.body().unwrap()).contains(&message("credential-echo"))
        );
        assert!(!format!("{error:?} {error}").contains("credential-echo"));
        assert!(error.to_string().contains(&format!("HTTP {status} ({code})")));
        actual.push((code, status, error.failure(), error.retryable()));
    }
    assert_eq!(actual, cases);
}

async fn an_empty_response_is_classified_by_its_status(
    status: u16,
    failure: StorageFailure,
    retryable: bool,
) {
    let server = TestServer::new(
        Router::new().fallback(move || async move { response(status, Vec::new()) }),
    )
    .await;
    let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
    assert_eq!(error.failure(), failure, "status {status}");
    assert_eq!(error.retryable(), retryable);
    assert!(error.answered(), "status {status} is the provider's answer");
    assert_eq!(native_reply(&error).status(), status);
}

coven_foundation::test_cases! {
    tokio::test;
    an_empty_response_is_classified_by_its_status;
    an_empty_507_is_a_quota_failure(507, StorageFailure::QuotaExceeded, false);
    an_empty_408_is_a_network_failure(408, StorageFailure::Network, true);
    an_empty_503_is_a_network_failure(503, StorageFailure::Network, true);
    an_empty_403_is_denied(403, StorageFailure::PermissionDenied, false);
}

#[tokio::test]
async fn archived_object_is_a_refusal_with_its_native_archive_state() {
    let server = TestServer::new(Router::new().fallback(|| async {
        response(403, "<Error><Code>InvalidObjectState</Code><Message>credential-echo</Message><StorageClass>DEEP_ARCHIVE</StorageClass><AccessTier>ARCHIVE_ACCESS</AccessTier></Error>")
    })).await;
    let path = ObjectPath::slot(STORE_ID, std::num::NonZeroU64::MIN);
    let error = provider(&server.url).read(&path).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Refused);
    assert!(!error.retryable());
    assert_eq!(native_code(&error), Some("InvalidObjectState"));
    let native = String::from_utf8_lossy(native_reply(&error).body().unwrap()).into_owned();
    assert!(native.contains("<StorageClass>DEEP_ARCHIVE</StorageClass>"));
    assert!(native.contains(&message("credential-echo")));
    assert!(!format!("{error:?} {error}").contains("credential-echo"));
}

#[tokio::test]
async fn malformed_replies_are_protocol_failures_with_the_original_bytes() {
    for status in [200, 403] {
        let body = "<invalid credential-echo";
        let server =
            TestServer::new(Router::new().fallback(move || async move { response(status, body) }))
                .await;
        let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Protocol, "status {status}");
        assert!(!error.retryable());
        assert!(error.to_string().contains("the reply is not XML"), "{error}");
        let native = native_reply(&error);
        assert_eq!(native.status(), status);
        assert_eq!(native.body().unwrap(), body.as_bytes());
        assert!(!format!("{error:?} {error}").contains("credential-echo"));
    }
}

/// A server failure's or wait's status says what happened whatever its body:
/// a load balancer or proxy in front of the service answers with a page of
/// its own, not S3's XML. The request is retried as that status says, and
/// the original bytes stay with the cause, never in its text.
async fn a_status_answers_whatever_its_body(
    status: u16,
    failure: StorageFailure,
    body: &'static str,
) {
    let server =
        TestServer::new(Router::new().fallback(move || async move { response(status, body) }))
            .await;
    let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
    assert_eq!(error.failure(), failure, "status {status}, body {body}");
    assert_eq!(error.retryable(), failure != StorageFailure::QuotaExceeded);
    assert!(error.answered(), "status {status} is the provider's answer");
    let native = native_reply(&error);
    assert_eq!(native.status(), status);
    assert_eq!(native.body().unwrap(), body.as_bytes());
    assert!(error.to_string().contains(&format!("HTTP {status}")));
    assert!(!format!("{error:?} {error}").contains("credential-echo"));
}

coven_foundation::test_cases! {
    tokio::test;
    a_status_answers_whatever_its_body;
    a_500_answers_whatever_a_proxys_text_says(
        500,
        StorageFailure::Network,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_500_answers_whatever_a_cut_off_page_says(
        500,
        StorageFailure::Network,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_500_answers_whatever_a_whole_page_says(
        500,
        StorageFailure::Network,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_502_answers_whatever_a_proxys_text_says(
        502,
        StorageFailure::Network,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_502_answers_whatever_a_cut_off_page_says(
        502,
        StorageFailure::Network,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_502_answers_whatever_a_whole_page_says(
        502,
        StorageFailure::Network,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_503_answers_whatever_a_proxys_text_says(
        503,
        StorageFailure::Network,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_503_answers_whatever_a_cut_off_page_says(
        503,
        StorageFailure::Network,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_503_answers_whatever_a_whole_page_says(
        503,
        StorageFailure::Network,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_504_answers_whatever_a_proxys_text_says(
        504,
        StorageFailure::Network,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_504_answers_whatever_a_cut_off_page_says(
        504,
        StorageFailure::Network,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_504_answers_whatever_a_whole_page_says(
        504,
        StorageFailure::Network,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_408_answers_whatever_a_proxys_text_says(
        408,
        StorageFailure::Network,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_408_answers_whatever_a_cut_off_page_says(
        408,
        StorageFailure::Network,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_408_answers_whatever_a_whole_page_says(
        408,
        StorageFailure::Network,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_429_answers_whatever_a_proxys_text_says(
        429,
        StorageFailure::RateLimited,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_429_answers_whatever_a_cut_off_page_says(
        429,
        StorageFailure::RateLimited,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_429_answers_whatever_a_whole_page_says(
        429,
        StorageFailure::RateLimited,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
    a_507_answers_whatever_a_proxys_text_says(
        507,
        StorageFailure::QuotaExceeded,
        "upstream connect error or disconnect/reset before headers. credential-echo"
    );
    a_507_answers_whatever_a_cut_off_page_says(
        507,
        StorageFailure::QuotaExceeded,
        "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo"
    );
    a_507_answers_whatever_a_whole_page_says(
        507,
        StorageFailure::QuotaExceeded,
        "<html><body>credential-echo Service Unavailable</body></html>"
    );
}

/// The codes the SDK retries as throttling or as transient, whatever status
/// they come with, and its transient statuses.
async fn what_the_sdk_retries_is_retryable(
    code: &'static str,
    status: u16,
    failure: StorageFailure,
) {
    let body = format!("<Error><Code>{code}</Code></Error>");
    let server = TestServer::new(Router::new().fallback(move || {
        let body = body.clone();
        async move { response(status, body) }
    }))
    .await;
    let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
    assert_eq!(native_code(&error), Some(code));
    assert_eq!(error.failure(), failure);
    assert!(error.retryable());
}

coven_foundation::test_cases! {
    tokio::test;
    what_the_sdk_retries_is_retryable;
    throttling_is_retried_as_a_rate_limit("Throttling", 400, StorageFailure::RateLimited);
    throttling_exception_is_retried_as_a_rate_limit("ThrottlingException", 400, StorageFailure::RateLimited);
    throttled_exception_is_retried_as_a_rate_limit("ThrottledException", 400, StorageFailure::RateLimited);
    request_throttled_exception_is_retried_as_a_rate_limit("RequestThrottledException", 400, StorageFailure::RateLimited);
    too_many_requests_exception_is_retried_as_a_rate_limit("TooManyRequestsException", 400, StorageFailure::RateLimited);
    provisioned_throughput_exceeded_exception_is_retried_as_a_rate_limit("ProvisionedThroughputExceededException", 400, StorageFailure::RateLimited);
    transaction_in_progress_exception_is_retried_as_a_rate_limit("TransactionInProgressException", 400, StorageFailure::RateLimited);
    request_limit_exceeded_is_retried_as_a_rate_limit("RequestLimitExceeded", 400, StorageFailure::RateLimited);
    bandwidth_limit_exceeded_is_retried_as_a_rate_limit("BandwidthLimitExceeded", 400, StorageFailure::RateLimited);
    limit_exceeded_exception_is_retried_as_a_rate_limit("LimitExceededException", 400, StorageFailure::RateLimited);
    request_throttled_is_retried_as_a_rate_limit("RequestThrottled", 400, StorageFailure::RateLimited);
    slow_down_is_retried_as_a_rate_limit("SlowDown", 400, StorageFailure::RateLimited);
    prior_request_not_complete_is_retried_as_a_rate_limit("PriorRequestNotComplete", 400, StorageFailure::RateLimited);
    ec2_throttled_exception_is_retried_as_a_rate_limit("EC2ThrottledException", 400, StorageFailure::RateLimited);
    request_timeout_exception_is_retried_as_a_network_failure("RequestTimeoutException", 400, StorageFailure::Network);
    internal_error_is_retried_as_a_network_failure("InternalError", 400, StorageFailure::Network);
    status_500_is_retried_as_a_network_failure("Unknown", 500, StorageFailure::Network);
    status_502_is_retried_as_a_network_failure("Unknown", 502, StorageFailure::Network);
    status_503_is_retried_as_a_network_failure("Unknown", 503, StorageFailure::Network);
    status_504_is_retried_as_a_network_failure("Unknown", 504, StorageFailure::Network);
}

/// A reply cut off as it arrives is a network failure when S3 accepted the
/// request, and says what its status says when S3 refused it.
async fn a_reply_that_breaks_off_is(status: &str, failure: StorageFailure) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = provider(&format!("http://{}", listener.local_addr().unwrap()));
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
        let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 100\r\n\r\n<Error>");
        socket.write_all(reply.as_bytes()).await.unwrap();
    };
    let prefix = ObjectPrefix::all(STORE_ID);
    let (listed, ()) = tokio::join!(storage.list(&prefix), server);
    let error = listed.unwrap_err();
    assert_eq!(error.failure(), failure);
    assert!(error.retryable());
}

coven_foundation::test_cases! {
    tokio::test;
    a_reply_that_breaks_off_is;
    an_accepted_reply_that_breaks_off_is_a_network_failure("200 OK", StorageFailure::Network);
    a_refusal_that_breaks_off_is_a_network_failure("400 Bad Request", StorageFailure::Network);
    a_rate_limit_that_breaks_off_is_a_rate_limit("429 Too Many Requests", StorageFailure::RateLimited);
}

async fn a_key_that_cannot_be_sent_is_invalid_configuration(key: &str) {
    // Nothing listens there: a request sent would be a network failure.
    let storage = provider("http://127.0.0.1:1");
    let error = storage.provider().delete_key(key).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::InvalidConfiguration);
    assert!(!error.retryable());
    assert!(!error.answered());
}

coven_foundation::test_cases! {
    tokio::test;
    a_key_that_cannot_be_sent_is_invalid_configuration;
    an_empty_key_is_invalid_configuration("");
    a_key_with_a_dot_segment_is_invalid_configuration("a/../b");
}

/// A certificate the device does not trust fails the request with a message
/// naming the certificate, and nothing of the request but its host.
#[tokio::test]
#[expect(
    clippy::let_underscore_must_use,
    reason = "the client refuses the certificate: every handshake fails"
)]
async fn a_tls_failure_names_the_certificate() {
    use tokio_rustls::rustls::{
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
        ServerConfig,
    };
    let certificate = CertificateDer::from_pem_slice(UNTRUSTED_CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(UNTRUSTED_KEY.as_bytes()).unwrap();
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            // The client refuses the certificate, so every handshake fails.
            let _ = acceptor.accept(socket).await;
        }
    });
    let storage = provider(&format!("https://{address}"));
    let error = storage.status(&ObjectPath::floor(STORE_ID)).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    let text = error.to_string();
    assert!(text.contains("certificate"), "{text}");
    assert!(text.contains(&format!("https://{address}/…")), "{text}");
    assert!(!text.contains(&STORE_ID.to_string()), "{text}");
    assert!(!text.contains("secret"), "{text}");
}

/// A self-signed certificate for 127.0.0.1 that no platform trusts.
const UNTRUSTED_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIBcjCCARegAwIBAgIUE+fnYR+qkNOKpgMgown0dxy7oBUwCgYIKoZIzj0EAwIw
FTETMBEGA1UEAwwKY292ZW4tdGVzdDAgFw0yNjEwMjAxNzE5MjZaGA8yMTI2MDky
NjE3MTkyNlowFTETMBEGA1UEAwwKY292ZW4tdGVzdDBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABA5TrFuO/qRmQLK5eLgIgcwssnHGJsBXi/byXFcxu9y6YtSwBVHs
qK2VZYmNic8bKNE1zOAn3FfTv13ziard7LCjQzBBMB0GA1UdDgQWBBRAOPRh/K+w
ujjxi5i91ZmodDp38TAPBgNVHRMBAf8EBTADAQH/MA8GA1UdEQQIMAaHBH8AAAEw
CgYIKoZIzj0EAwIDSQAwRgIhAIjJLRA89a+nau3kLWVwW6oGWpGZBUQeztMhos4G
wk3nAiEAgMAgCUji019YTa7LZPnPY3zY/+c5WbFpHTU1yvP0A6I=
-----END CERTIFICATE-----
";
const UNTRUSTED_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgUdyqLLEZT0KXW3gf
sDHHoTdd31SoiUSKvZdBlUqXrOChRANCAAQOU6xbjv6kZkCyuXi4CIHMLLJxxibA
V4v28lxXMbvcumLUsAVR7KitlWWJjYnPGyjRNczgJ9xX079d84mq3eyw
-----END PRIVATE KEY-----
";

/// The wait coven reads from a reply with these two headers.
async fn a_requested_wait_is_read(
    milliseconds: &'static str,
    standard: Option<&'static str>,
    expected: crate::RetryAfter,
) {
    let server = TestServer::new(Router::new().fallback(move || async move {
        let mut reply = response(503, "<Error><Code>SlowDown</Code></Error>");
        reply.headers_mut().insert("x-amz-retry-after", milliseconds.parse().unwrap());
        if let Some(standard) = standard {
            reply.headers_mut().insert("retry-after", standard.parse().unwrap());
        }
        reply
    }))
    .await;
    let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
    assert_eq!(error.retry_after(), Some(expected));
}

// The SDK reads Amazon's own header, in milliseconds.
coven_foundation::test_cases! {
    tokio::test;
    a_requested_wait_is_read;
    amazons_wait_in_milliseconds_comes_first("1500", Some("37"), crate::RetryAfter::Wait(std::time::Duration::from_millis(1500)));
    an_unreadable_wait_leaves_the_standard_one("soon", Some("37"), crate::RetryAfter::Wait(std::time::Duration::from_secs(37)));
    an_unreadable_wait_alone_is_a_wait_of_unknown_length("soon", None, crate::RetryAfter::NoTimeBasis);
}

async fn a_throttled_response_keeps_its_wait(
    retry: &'static str,
    date: Option<&'static str>,
    expected: RetryAfter,
) {
    let server = TestServer::new(Router::new().fallback(move || async move {
        let mut reply = response(429, "<Error><Code>SlowDown</Code></Error>");
        reply.headers_mut().insert("retry-after", retry.parse().unwrap());
        if let Some(date) = date {
            reply.headers_mut().insert("date", date.parse().unwrap());
        }
        reply
    }))
    .await;
    let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::RateLimited);
    assert_eq!(error.retry_after(), Some(expected));
}

coven_foundation::test_cases! {
    tokio::test;
    a_throttled_response_keeps_its_wait;
    a_throttled_response_keeps_its_seconds("37", None, RetryAfter::Wait(Duration::from_secs(37)));
    a_throttled_response_keeps_its_date(
        "Wed, 21 Oct 2026 07:38:00 GMT",
        Some("Wed, 21 Oct 2026 07:28:00 GMT"),
        RetryAfter::Wait(Duration::from_secs(600))
    );
    a_throttled_response_without_a_time_basis_says_so("not-a-date", None, RetryAfter::NoTimeBasis);
}
