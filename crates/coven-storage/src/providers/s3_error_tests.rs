use super::*;
use crate::providers::http::ProviderResponse;
use std::error::Error;

/// The reply S3 refused a request with, as the error keeps it.
pub(super) fn native_reply(error: &StorageError) -> &ProviderResponse {
    assert!(matches!(error, StorageError::Provider { provider: CloudProvider::S3, .. }));
    error.source().unwrap().source().unwrap().downcast_ref().unwrap()
}

fn message(text: &str) -> String {
    format!("<Message>{text}</Message>")
}

#[tokio::test]
async fn timeout_and_storage_full_responses_preserve_their_classification_and_cause() {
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
        assert!(String::from_utf8_lossy(native.body()).contains(&message("credential-echo")));
        assert!(!format!("{error:?} {error}").contains("credential-echo"));
        assert!(error.to_string().contains(&format!("HTTP {status} ({code})")));
        actual.push((code, status, error.failure(), error.retryable()));
    }
    assert_eq!(actual, cases);
}

#[tokio::test]
async fn status_only_responses_distinguish_quota_from_transient_failures() {
    for (status, failure, retryable) in [
        (507, StorageFailure::QuotaExceeded, false),
        (408, StorageFailure::Network, true),
        (503, StorageFailure::Network, true),
        (403, StorageFailure::PermissionDenied, false),
    ] {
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
    let native = String::from_utf8_lossy(native_reply(&error).body()).into_owned();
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
        assert_eq!(native.body(), body.as_bytes());
        assert!(!format!("{error:?} {error}").contains("credential-echo"));
    }
}

/// A server failure's or wait's status says what happened whatever its body:
/// a load balancer or proxy in front of the service answers with a page of
/// its own, not S3's XML. The request is retried as that status says, and
/// the original bytes stay with the cause, never in its text.
#[tokio::test]
async fn statuses_that_answer_by_themselves_classify_whatever_their_body() {
    use StorageFailure::{Network, QuotaExceeded, RateLimited};
    for (status, failure) in [
        (500, Network),
        (502, Network),
        (503, Network),
        (504, Network),
        (408, Network),
        (429, RateLimited),
        (507, QuotaExceeded),
    ] {
        for body in [
            "upstream connect error or disconnect/reset before headers. credential-echo",
            "<!DOCTYPE html><html><head><meta charset=utf-8></head><body>credential-echo",
            "<html><body>credential-echo Service Unavailable</body></html>",
        ] {
            let server = TestServer::new(
                Router::new().fallback(move || async move { response(status, body) }),
            )
            .await;
            let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
            assert_eq!(error.failure(), failure, "status {status}, body {body}");
            assert_eq!(error.retryable(), failure != QuotaExceeded);
            assert!(error.answered(), "status {status} is the provider's answer");
            let native = native_reply(&error);
            assert_eq!(native.status(), status);
            assert_eq!(native.body(), body.as_bytes());
            assert!(error.to_string().contains(&format!("HTTP {status}")));
            assert!(!format!("{error:?} {error}").contains("credential-echo"));
        }
    }
}

/// The codes the SDK retries as throttling or as transient, whatever status
/// they come with, and its transient statuses.
#[tokio::test]
async fn what_the_sdk_retries_is_retryable() {
    use StorageFailure::{Network, RateLimited};
    let throttled = [
        "Throttling",
        "ThrottlingException",
        "ThrottledException",
        "RequestThrottledException",
        "TooManyRequestsException",
        "ProvisionedThroughputExceededException",
        "TransactionInProgressException",
        "RequestLimitExceeded",
        "BandwidthLimitExceeded",
        "LimitExceededException",
        "RequestThrottled",
        "SlowDown",
        "PriorRequestNotComplete",
        "EC2ThrottledException",
    ];
    let transient = ["RequestTimeout", "RequestTimeoutException", "InternalError"];
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    let codes = throttled.map(|code| (code, 400, RateLimited)).into_iter();
    let codes = codes.chain(transient.map(|code| (code, 400, Network)));
    for (code, status, failure) in
        codes.chain([500, 502, 503, 504].map(|status| ("Unknown", status, Network)))
    {
        state.lock().unwrap().forced_error = Some((code, status));
        let error = storage.list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
        assert_eq!(error.failure(), failure, "{code} {status}");
        assert!(error.retryable());
    }
}

/// A reply cut off as it arrives is a network failure when S3 accepted the
/// request, and says what its status says when S3 refused it.
#[tokio::test]
async fn a_reply_that_breaks_off_is_retried_unless_its_status_answers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (status, failure) in [
        ("200 OK", StorageFailure::Network),
        ("400 Bad Request", StorageFailure::Network),
        ("429 Too Many Requests", StorageFailure::RateLimited),
    ] {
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
        assert_eq!(error.failure(), failure, "{status}");
        assert!(error.retryable());
    }
}

#[tokio::test]
async fn a_request_that_cannot_be_sent_is_invalid_configuration() {
    // Nothing listens there: a request sent would be a network failure.
    let storage = provider("http://127.0.0.1:1");
    for key in ["", "a/../b"] {
        let error = storage.provider().delete_key(key).await.unwrap_err();
        assert_eq!(error.failure(), StorageFailure::InvalidConfiguration, "{key:?}");
        assert!(!error.retryable());
        assert!(!error.answered());
    }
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

/// The SDK reads Amazon's own header, in milliseconds, before the standard one.
#[tokio::test]
async fn amazons_wait_in_milliseconds_comes_first() {
    use crate::RetryAfter;
    use std::time::Duration;
    for (milliseconds, expected) in [("1500", 1500), ("soon", 37_000)] {
        let server = TestServer::new(Router::new().fallback(move || async move {
            let mut reply = response(503, "<Error><Code>SlowDown</Code></Error>");
            reply.headers_mut().insert("x-amz-retry-after", milliseconds.parse().unwrap());
            reply.headers_mut().insert("retry-after", "37".parse().unwrap());
            reply
        }))
        .await;
        let error = provider(&server.url).list(&ObjectPrefix::all(STORE_ID)).await.unwrap_err();
        assert_eq!(error.retry_after(), Some(RetryAfter::Wait(Duration::from_millis(expected))));
    }
}

#[tokio::test]
async fn throttled_responses_retain_retry_after_seconds_dates_and_missing_basis() {
    use crate::RetryAfter;
    use std::time::Duration;
    for (retry, date, expected) in [
        ("37", None, RetryAfter::Wait(Duration::from_secs(37))),
        (
            "Wed, 21 Oct 2026 07:38:00 GMT",
            Some("Wed, 21 Oct 2026 07:28:00 GMT"),
            RetryAfter::Wait(Duration::from_secs(600)),
        ),
        ("not-a-date", None, RetryAfter::NoTimeBasis),
    ] {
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
}
