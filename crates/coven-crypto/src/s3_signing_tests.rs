use super::*;
use std::time::Duration;

#[path = "s3_signing_suite.rs"]
mod suite;

/// Amazon's scheme for the service that the signing suite names.
const SUITE: Scheme = Scheme { service: "service", ..AMAZON };
/// 2015-08-30T12:36:00Z, when the suite signs.
const SIGNED_AT: Duration = Duration::from_secs(1_440_938_160);

/// What each side of Amazon's own suite must agree on: the canonical request
/// and the signature.
#[test]
fn amazons_signing_suite_passes() {
    let secret = SecretText::new("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into());
    let key = S3SigningKey { access_key_id: "AKIDEXAMPLE", secret: &secret, region: "us-east-1" };
    let date = date_time(UNIX_EPOCH + SIGNED_AT).unwrap();
    for case in suite::CASES {
        let query = case
            .query
            .iter()
            .map(|(name, value)| format!("{}={}", s3_query_encoded(name), s3_query_encoded(value)))
            .collect::<Vec<_>>()
            .join("&");
        let names: Vec<_> = case.headers.iter().map(|(name, _)| name.to_lowercase()).collect();
        let mut headers: Vec<_> = names
            .iter()
            .zip(case.headers)
            .map(|(name, (_, value))| (name.as_str(), *value))
            .collect();
        headers.push(("x-amz-date", &date));
        let request = S3SignedRequest {
            method: case.method,
            host: "example.amazonaws.com",
            path: &s3_path_encoded(case.path),
            query: &query,
            headers: Vec::new(),
            body: case.body.as_bytes(),
        };
        let payload = hex::encode(Sha256::digest(request.body));
        if case.payload_header {
            headers.push(("x-amz-content-sha256", &payload));
        }
        let canonical = CanonicalRequest::new(&SUITE, &request, &headers, &payload);
        assert_eq!(canonical.text, case.canonical_request, "{}", case.name);
        let authorization = SUITE.authorization(&key, &date, &canonical);
        assert!(
            authorization.ends_with(&format!(", Signature={}", case.signature)),
            "{}: {authorization}",
            case.name
        );
    }
}

/// Amazon's published example of a GET signed for S3 (the "GET Object"
/// example of "Authenticating Requests: Using the Authorization Header").
#[test]
fn an_s3_get_carries_amazons_published_signature() {
    let secret = SecretText::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into());
    let key = S3SigningKey {
        access_key_id: "AKIAIOSFODNN7EXAMPLE",
        secret: &secret,
        region: "us-east-1",
    };
    let signed = sign_s3_request(
        S3Signature::Amazon,
        &key,
        // 2013-05-24T00:00:00Z
        UNIX_EPOCH + Duration::from_secs(1_369_353_600),
        &S3SignedRequest {
            method: "GET",
            host: "examplebucket.s3.amazonaws.com",
            path: "/test.txt",
            query: "",
            headers: vec![("range", "bytes=0-9"), ("user-agent", "unsigned")],
            body: b"",
        },
    )
    .unwrap();
    assert_eq!(
        signed,
        [
            ("x-amz-date", "20130524T000000Z".to_owned()),
            (
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_owned()
            ),
            (
                "authorization",
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
                 SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
                 Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
                    .to_owned()
            ),
        ]
    );
}

/// Google signs its own extension headers, the content headers and the host,
/// under its own names.
#[test]
fn google_signs_the_host_the_content_and_its_own_headers() {
    let secret = SecretText::new("secret".into());
    let key = S3SigningKey { access_key_id: "access", secret: &secret, region: "auto" };
    let signed = sign_s3_request(
        S3Signature::Google,
        &key,
        UNIX_EPOCH + SIGNED_AT,
        &S3SignedRequest {
            method: "PUT",
            host: "storage.googleapis.com",
            path: "/bucket/key",
            query: "",
            headers: vec![
                ("content-length", "4"),
                ("content-type", "application/octet-stream"),
                ("x-goog-if-generation-match", "0"),
            ],
            body: b"data",
        },
    )
    .unwrap();
    assert_eq!(signed[0], ("x-goog-date", "20150830T123600Z".to_owned()));
    assert_eq!(signed[1].0, "x-goog-content-sha256");
    let authorization = &signed[2].1;
    assert!(
        authorization.starts_with(
            "GOOG4-HMAC-SHA256 Credential=access/20150830/auto/storage/goog4_request, \
             SignedHeaders=content-type;host;x-goog-content-sha256;x-goog-date;\
             x-goog-if-generation-match, Signature="
        ),
        "{authorization}"
    );
}

/// V4 trims and folds spaces, and leaves other white space as it is.
#[test]
fn header_values_lose_extra_spaces_only() {
    for (value, expected) in [
        ("  Some  example   text  ", "Some example text"),
        ("a", "a"),
        (" ", ""),
        ("\ta \t b\t", "\ta \t b\t"),
        ("\u{a0}Some\u{a0}", "\u{a0}Some\u{a0}"),
    ] {
        assert_eq!(trimmed(value), expected);
    }
}

#[test]
fn a_year_past_9999_cannot_be_signed() {
    assert_eq!(date_time(UNIX_EPOCH).unwrap(), "19700101T000000Z");
    assert_eq!(date_time(UNIX_EPOCH - Duration::from_secs(1)).unwrap(), "19691231T235959Z");
    assert!(date_time(UNIX_EPOCH + Duration::from_secs(300_000_000_000)).is_none());
}
