use super::*;
use crate::providers::s3::objects::{CopyObject, DeleteObject, Markers, PutObject};
use crate::providers::s3::uploads::CreateMultipartUpload;
use crate::providers::s3::{profile, tests::profile_provider};
use crate::providers::tests::{response, TestServer};
use crate::{
    ByteProgress, ObjectBody, ObjectPath, PublicationGate, S3ProfileName, Storage,
    StorageConnection,
};
use coven_crypto::SecretText;
use coven_foundation::clock::FixedClock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A client of a server a test runs at `address`.
fn client(address: std::net::SocketAddr, settings: S3Settings, clock: Arc<FixedClock>) -> S3Client {
    let endpoint = format!("http://{address}").parse().unwrap();
    S3Client::new(
        HttpClient::new(clock.clone()).unwrap(),
        Endpoint::new(Some(&endpoint), "us-east-1", "bucket").unwrap(),
        "us-east-1".into(),
        settings,
        S3Credentials {
            access_key_id: "access".into(),
            secret_access_key: SecretText::new("secret-key".into()),
        },
        clock,
        Arc::new(crate::NoCooldown),
    )
}

fn epoch() -> Arc<FixedClock> {
    Arc::new(FixedClock::new(UNIX_EPOCH))
}

/// The head of the request on `socket`, in lower case, and its body so far.
async fn head(socket: &mut TcpStream) -> (String, Vec<u8>) {
    let mut read = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        if let Some(end) = read.windows(4).position(|window| window == b"\r\n\r\n") {
            let body = read.split_off(end + 4);
            return (String::from_utf8(read).unwrap().to_ascii_lowercase(), body);
        }
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0, "connection closed before the request head ended");
        read.extend_from_slice(&chunk[..count]);
    }
}

/// The head of the request `operation` sends under `settings`.
async fn head_sent<O: Operation>(settings: S3Settings, operation: &O) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(listener.local_addr().unwrap(), settings, epoch());
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (head, _) = head(&mut socket).await;
        let reply = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
        socket.write_all(reply).await.unwrap();
        head
    };
    let request = operation.request().unwrap();
    let (head, reply) = tokio::join!(server, client.reply(&request, None, None));
    reply.unwrap();
    head
}

const COPY: CopyObject<'_> = CopyObject {
    bucket: "bucket",
    source: "from",
    key: "to",
    condition: ("x-amz-copy-source-if-match", "e"),
};

/// GCS refuses a POST or PUT without `Content-Length` with HTTP 411, and an
/// empty body gives the HTTP library nothing to state.
fn assert_zero_length(head: &str) {
    assert!(head.contains("\r\ncontent-length: 0\r\n"), "{head}");
}

#[tokio::test]
async fn an_empty_post_states_its_zero_length() {
    let create = CreateMultipartUpload { key: "a", markers: Markers::default() };
    assert_zero_length(&head_sent(profile::PLAIN, &create).await);
}

#[tokio::test]
async fn an_empty_put_states_its_zero_length() {
    assert_zero_length(&head_sent(profile::PLAIN, &COPY).await);
}

#[tokio::test]
async fn a_delete_states_no_length() {
    let head = head_sent(profile::PLAIN, &DeleteObject { key: "a" }).await;
    assert!(!head.contains("content-length"), "{head}");
}

#[tokio::test]
async fn a_request_names_coven_and_carries_its_signature_but_not_its_key() {
    let head = head_sent(profile::PLAIN, &COPY).await;
    assert!(head.starts_with("put /bucket/to?x-id=copyobject http/1.1\r\n"), "{head}");
    for line in [
        "user-agent: coven",
        "x-amz-date: 19700101t000000z",
        "x-amz-copy-source: /bucket/from",
        // Of an empty body.
        "x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    ] {
        assert!(head.contains(&format!("\r\n{line}\r\n")), "{line} in {head}");
    }
    assert!(head.contains(
        "\r\nauthorization: aws4-hmac-sha256 credential=access/19700101/us-east-1/s3/aws4_request, "
    ));
    assert!(!head.contains("secret-key") && !head.contains("amz-sdk"), "{head}");
}

/// GCS documents no reply to the two forms mixed in one request.
#[tokio::test]
async fn a_google_signed_request_has_googles_headers_alone() {
    let gcs = profile::CataloguedProfile::named(S3ProfileName::Gcs).settings;
    let head = head_sent(gcs, &COPY).await;
    assert!(head.contains("\r\nx-goog-copy-source: /bucket/from\r\n"), "{head}");
    assert!(head.contains("\r\nauthorization: goog4-hmac-sha256 credential=access/"), "{head}");
    assert!(!head.contains("x-amz-"), "{head}");
}

#[test]
fn a_signed_request_prints_no_signature() {
    let client = client(([127, 0, 0, 1], 1).into(), profile::PLAIN, epoch());
    let signed = client.signed(&COPY.request().unwrap()).unwrap();
    let printed = format!("{:?}", signed.headers());
    assert!(signed.headers().contains_key("authorization"));
    assert!(!printed.contains("Signature") && !printed.contains("secret-key"), "{printed}");
}

/// S3 shares the stall window: a GET whose body stops arriving fails once 61
/// seconds pass without a byte.
#[tokio::test]
async fn an_s3_download_that_stops_fails_after_the_stall_window() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let clock = epoch();
    let client = client(listener.local_addr().unwrap(), profile::PLAIN, clock.clone());
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        head(&mut socket).await;
        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: e\r\n\
            Last-Modified: Thu, 01 Jan 1970 00:00:00 GMT\r\n\r\na";
        socket.write_all(reply).await.unwrap();
        socket
    };
    let get = GetObject { key: "object", range: None, checksums: false };
    let (_socket, got) = tokio::join!(server, client.get(&get));
    let (_, mut body) = got.unwrap();
    let mut byte = [0; 1];
    assert_eq!(body.read(&mut byte).await.unwrap(), 1);
    let read = tokio::spawn(async move { body.read(&mut byte).await });
    clock.set(UNIX_EPOCH + Duration::from_secs(61));
    let error = read.await.unwrap().unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    let mut causes =
        std::iter::successors(Some(&error as &(dyn std::error::Error + 'static)), |error| {
            error.source()
        });
    assert!(causes.any(|cause| cause.is::<crate::providers::http_client::Stalled>()), "{error:?}");
}

/// A put of `bytes`, whose progress `sent` hears.
fn put<'a>(bytes: &'a [u8], sent: &'a ByteProgress) -> PutObject<'a> {
    PutObject { key: "object", bytes, markers: Markers::default(), condition: None, sent }
}

#[tokio::test]
async fn an_s3_body_is_heard_as_the_connection_takes_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(listener.local_addr().unwrap(), profile::PLAIN, epoch());
    let bytes = vec![1u8; 100 * 1024];
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (_, mut body) = head(&mut socket).await;
        let mut chunk = [0; 64 * 1024];
        while body.len() < bytes.len() {
            let count = socket.read(&mut chunk).await.unwrap();
            assert!(count > 0, "connection closed before the body ended");
            body.extend_from_slice(&chunk[..count]);
        }
        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        socket.write_all(reply).await.unwrap();
        body
    };
    let heard = Arc::new(Mutex::new(Vec::new()));
    let sent = ByteProgress::new({
        let heard = heard.clone();
        move |count| heard.lock().unwrap().push(count)
    });
    let put = put(&bytes, &sent);
    let (body, stored) = tokio::join!(server, client.send(&put, None));
    stored.unwrap();
    assert_eq!(body, bytes);
    assert_eq!(*heard.lock().unwrap(), [64 * 1024, bytes.len() as u64]);
}

/// A progress reader that panics as an S3 upload's body goes fails the
/// request with the bug, which nothing retries (E15).
#[tokio::test]
#[expect(clippy::let_underscore_must_use, reason = "the server only waits for the client to close")]
async fn a_panicking_progress_reader_fails_an_s3_request_with_its_bug() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(listener.local_addr().unwrap(), profile::PLAIN, epoch());
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = socket.read_to_end(&mut Vec::new()).await;
    });
    let sent = ByteProgress::new(|_count| panic!("the progress bar is gone"));
    let error = client.send(&put(b"data", &sent), None).await.unwrap_err();
    let StorageError::Bug(bug) = error else { panic!("expected the bug: {error:?}") };
    assert_eq!(bug.message, "the progress bar is gone");
}

struct ExpiresAfterConnectionCheck(AtomicUsize);
impl PublicationGate for ExpiresAfterConnectionCheck {
    fn check(&self, _: &ObjectPath) -> Result<(), StorageError> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(())
        } else {
            Err(StorageFailure::CatchUpRequired.into())
        }
    }
}

/// A server that answers `status` with `body`, and how many requests it had.
async fn counted(status: u16, body: &'static str) -> (TestServer, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let observed = requests.clone();
    let server = TestServer::new(axum::Router::new().fallback(move || {
        observed.fetch_add(1, Ordering::SeqCst);
        async move { response(status, body) }
    }))
    .await;
    (server, requests)
}

fn slot() -> ObjectPath {
    ObjectPath::slot(crate::test_utils::STORE_ID, std::num::NonZeroU64::MIN)
}

#[tokio::test]
async fn publication_authority_is_checked_again_as_the_request_goes_out() {
    let (server, requests) = counted(200, "stored").await;
    let raw = profile_provider(&server.url, profile::PLAIN);
    let gate = Arc::new(ExpiresAfterConnectionCheck(AtomicUsize::new(0)));
    let storage = StorageConnection::with_gate(
        raw.provider().clone(),
        crate::test_utils::DEVICE,
        gate.clone(),
        Arc::new(crate::NoCooldown),
        Arc::new(crate::TransferBudget::new(crate::TransferLimits::default())),
        epoch(),
    );
    let error = storage.create(&slot(), b"entry").await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::CatchUpRequired);
    assert_eq!(error.to_string(), "CatchUpRequired");
    assert_eq!(gate.0.load(Ordering::SeqCst), 2);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_failed_request_is_sent_once() {
    let (server, requests) = counted(503, "<Error><Code>ServiceUnavailable</Code></Error>").await;
    let storage = profile_provider(&server.url, profile::PLAIN);
    assert!(storage.create(&slot(), b"entry").await.is_err());
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// S3 can begin a copy's reply with status 200 and find only then that the
/// copy failed.
async fn an_error_document_with_status_200_is(body: &'static str, failure: StorageFailure) {
    let (server, _) = counted(200, body).await;
    let storage = profile_provider(&server.url, profile::PLAIN);
    let error = storage.provider().client.send(&COPY, None).await.unwrap_err();
    assert_eq!(error.failure(), failure);
    assert!(error.retryable());
}

coven_foundation::test_cases! {
    tokio::test;
    an_error_document_with_status_200_is;
    slow_down_with_status_200_is_a_rate_limit("<Error><Code>SlowDown</Code></Error>", StorageFailure::RateLimited);
    an_internal_error_with_status_200_is_a_network_failure("<Error><Code>InternalError</Code></Error>", StorageFailure::Network);
}

/// The ETag a service states comes back as a replacement's condition.
#[tokio::test]
async fn a_header_outside_ascii_is_refused_before_it_is_signed() {
    let client = client(([127, 0, 0, 1], 1).into(), profile::PLAIN, epoch());
    let sent = ByteProgress::unread();
    let put = PutObject { condition: Some(("if-match", "\u{e9}")), ..put(b"data", &sent) };
    let error = client.send(&put, None).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::InvalidConfiguration);
    assert!(error.to_string().contains("if-match"), "{error}");
}

/// coven refuses the reply by its headers, so its body is unread, not empty.
#[tokio::test]
async fn a_get_refused_by_its_headers_keeps_a_reply_without_its_body() {
    let (server, _) = counted(200, "object").await;
    let storage = profile_provider(&server.url, profile::PLAIN);
    let get = GetObject { key: "object", range: None, checksums: false };
    let error = storage.provider().client.get(&get).await.err().unwrap();
    assert_eq!(error.failure(), StorageFailure::Protocol);
    let refused = std::error::Error::source(&error).unwrap();
    let reply: &ProviderResponse = refused.source().unwrap().downcast_ref().unwrap();
    assert_eq!((reply.status(), reply.body()), (200, None));
}
