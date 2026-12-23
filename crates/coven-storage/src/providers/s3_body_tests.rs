use crate::providers::s3::objects::GetObject;
use crate::providers::s3::{profile, tests::profile_provider};
use crate::providers::tests::{response, TestServer};
use crate::{StorageError, StorageFailure};
use axum::Router;

/// GET an object of `body` whose reply states `checksum`.
async fn get(
    body: &'static [u8],
    checksum: (&'static str, &'static str),
    checksums: bool,
) -> Result<Vec<u8>, StorageError> {
    let server = TestServer::new(Router::new().fallback(move || async move {
        let mut reply = response(200, body);
        for (name, value) in [
            ("last-modified", "Tue, 06 Oct 2026 00:00:00 GMT"),
            ("etag", "e"),
            ("x-amz-checksum-type", "FULL_OBJECT"),
            checksum,
        ] {
            reply.headers_mut().insert(name, value.parse().unwrap());
        }
        reply
    }))
    .await;
    let storage = profile_provider(&server.url, profile::PLAIN);
    let get = GetObject { key: "object", range: None, checksums };
    storage.provider().client.get(&get).await?.1.read_to_end().await
}

/// A body that S3 stated `checksum` of is read, and another is refused.
async fn a_body_is_checked_against(checksum: (&'static str, &'static str)) {
    assert_eq!(get(b"Hello world", checksum, true).await.unwrap(), b"Hello world");
    let error = get(b"Hello w0rld", checksum, true).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    assert!(error.retryable());
    assert!(error.to_string().contains("checksum S3 stated"), "{error}");
}

const CRC32: (&str, &str) = ("x-amz-checksum-crc32", "i9aeUg==");

// The SDK's own checksums of `Hello world`.
coven_foundation::test_cases! {
    tokio::test;
    a_body_is_checked_against;
    a_body_is_checked_against_its_crc32(CRC32);
    a_body_is_checked_against_its_crc32c(("x-amz-checksum-crc32c", "crUfeA=="));
    a_body_is_checked_against_its_crc64nvme(("x-amz-checksum-crc64nvme", "OOJZ0D8xKts="));
    a_body_is_checked_against_its_sha1(("x-amz-checksum-sha1", "e1AsOh9IyGCa4hLN+2Od7jlnP14="));
    a_body_is_checked_against_its_sha256(("x-amz-checksum-sha256", "ZOyIygCyaOW6GjVnihtTFtIS9PNmskdyMlNKiuyjfzw="));
}

/// S3 returns the checksum of a multipart object's part checksums, which no
/// body can match.
#[tokio::test]
async fn a_checksum_of_part_checksums_checks_nothing() {
    let parts = ("x-amz-checksum-crc32", "i9aeUg==-3");
    assert_eq!(get(b"Hello w0rld", parts, true).await.unwrap(), b"Hello w0rld");
}

/// As in the SDK.
#[tokio::test]
async fn a_checksum_the_request_did_not_ask_for_checks_nothing() {
    assert_eq!(get(b"Hello w0rld", CRC32, false).await.unwrap(), b"Hello w0rld");
}

#[tokio::test]
async fn a_checksum_that_cannot_be_read_is_an_error_that_names_its_header() {
    let error = get(b"Hello world", ("x-amz-checksum-crc32", "i9aeUg-x"), true).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Protocol);
    assert!(error.to_string().contains("x-amz-checksum-crc32 is malformed"), "{error}");
}
