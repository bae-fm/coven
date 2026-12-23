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

/// The SDK's own checksums of `Hello world`.
const HELLO: [(&str, &str); 5] = [
    ("x-amz-checksum-crc32", "i9aeUg=="),
    ("x-amz-checksum-crc32c", "crUfeA=="),
    ("x-amz-checksum-crc64nvme", "OOJZ0D8xKts="),
    ("x-amz-checksum-sha1", "e1AsOh9IyGCa4hLN+2Od7jlnP14="),
    ("x-amz-checksum-sha256", "ZOyIygCyaOW6GjVnihtTFtIS9PNmskdyMlNKiuyjfzw="),
];

#[tokio::test]
async fn a_body_is_checked_against_each_checksum_s3_states() {
    for checksum in HELLO {
        assert_eq!(get(b"Hello world", checksum, true).await.unwrap(), b"Hello world");
        let error = get(b"Hello w0rld", checksum, true).await.unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Network, "{checksum:?}");
        assert!(error.retryable());
        assert!(error.to_string().contains("checksum S3 stated"), "{error}");
    }
}

/// S3 returns the checksum of a multipart object's part checksums, which no
/// body can match, and the SDK checks nothing the request didn't ask for.
#[tokio::test]
async fn a_checksum_of_part_checksums_or_one_not_asked_for_checks_nothing() {
    let parts = ("x-amz-checksum-crc32", "i9aeUg==-3");
    assert_eq!(get(b"Hello w0rld", parts, true).await.unwrap(), b"Hello w0rld");
    assert_eq!(get(b"Hello w0rld", HELLO[0], false).await.unwrap(), b"Hello w0rld");
}
