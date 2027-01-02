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
fn it_signs_as_amazons_suite_does(case: &suite::Case) {
    let secret = SecretText::new("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into());
    let key = S3SigningKey { access_key_id: "AKIDEXAMPLE", secret: &secret, region: "us-east-1" };
    let date = date_time(UNIX_EPOCH + SIGNED_AT).unwrap();
    let query = case
        .query
        .iter()
        .map(|(name, value)| format!("{}={}", s3_query_encoded(name), s3_query_encoded(value)))
        .collect::<Vec<_>>()
        .join("&");
    let names: Vec<_> = case.headers.iter().map(|(name, _)| name.to_lowercase()).collect();
    let mut headers: Vec<_> =
        names.iter().zip(case.headers).map(|(name, (_, value))| (name.as_str(), *value)).collect();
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
    assert_eq!(canonical.text, case.canonical_request);
    let authorization = SUITE.authorization(&key, &date, &canonical);
    assert!(authorization.ends_with(&format!(", Signature={}", case.signature)), "{authorization}");
}

coven_foundation::test_cases! {
    test;
    it_signs_as_amazons_suite_does;
    get_header_key_duplicate(&suite::GET_HEADER_KEY_DUPLICATE);
    get_header_value_order(&suite::GET_HEADER_VALUE_ORDER);
    get_header_value_trim(&suite::GET_HEADER_VALUE_TRIM);
    get_relative_relative_unnormalized(&suite::GET_RELATIVE_RELATIVE_UNNORMALIZED);
    get_relative_unnormalized(&suite::GET_RELATIVE_UNNORMALIZED);
    get_slash_dot_slash_unnormalized(&suite::GET_SLASH_DOT_SLASH_UNNORMALIZED);
    get_slash_pointless_dot_unnormalized(&suite::GET_SLASH_POINTLESS_DOT_UNNORMALIZED);
    get_slash_unnormalized(&suite::GET_SLASH_UNNORMALIZED);
    get_slashes_unnormalized(&suite::GET_SLASHES_UNNORMALIZED);
    get_space_unnormalized(&suite::GET_SPACE_UNNORMALIZED);
    get_unreserved(&suite::GET_UNRESERVED);
    get_utf8(&suite::GET_UTF8);
    get_vanilla(&suite::GET_VANILLA);
    get_vanilla_empty_query_key(&suite::GET_VANILLA_EMPTY_QUERY_KEY);
    get_vanilla_query_order_encoded(&suite::GET_VANILLA_QUERY_ORDER_ENCODED);
    get_vanilla_query_order_key_case(&suite::GET_VANILLA_QUERY_ORDER_KEY_CASE);
    get_vanilla_query_unreserved(&suite::GET_VANILLA_QUERY_UNRESERVED);
    get_vanilla_utf8_query(&suite::GET_VANILLA_UTF8_QUERY);
    post_header_key_sort(&suite::POST_HEADER_KEY_SORT);
    post_header_value_case(&suite::POST_HEADER_VALUE_CASE);
    post_vanilla(&suite::POST_VANILLA);
    post_vanilla_query(&suite::POST_VANILLA_QUERY);
    post_x_www_form_urlencoded(&suite::POST_X_WWW_FORM_URLENCODED);
    post_x_www_form_urlencoded_parameters(&suite::POST_X_WWW_FORM_URLENCODED_PARAMETERS);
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

/// Amazon's published example of a link to a GET (the example of
/// "Authenticating Requests: Using Query Parameters").
#[test]
fn a_link_to_a_get_has_amazons_published_signature() {
    let secret = SecretText::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into());
    let key = S3SigningKey {
        access_key_id: "AKIAIOSFODNN7EXAMPLE",
        secret: &secret,
        region: "us-east-1",
    };
    let query = sign_s3_link(
        &key,
        // 2013-05-24T00:00:00Z
        UNIX_EPOCH + Duration::from_secs(1_369_353_600),
        &S3Link {
            method: "GET",
            host: "examplebucket.s3.amazonaws.com",
            path: "/test.txt",
            query: "",
            headers: Vec::new(),
            seconds: 86_400,
        },
    )
    .unwrap();
    assert_eq!(
        query,
        "X-Amz-Algorithm=AWS4-HMAC-SHA256\
         &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
         &X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\
         &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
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
fn a_header_value_is_signed_as(value: &str, expected: &str) {
    assert_eq!(trimmed(value), expected);
}

coven_foundation::test_cases! {
    test;
    a_header_value_is_signed_as;
    spaces_around_and_between_words_are_folded("  Some  example   text  ", "Some example text");
    a_value_without_spaces_is_kept("a", "a");
    a_value_of_one_space_is_empty(" ", "");
    tabs_are_kept("\ta \t b\t", "\ta \t b\t");
    no_break_spaces_are_kept("\u{a0}Some\u{a0}", "\u{a0}Some\u{a0}");
}

#[test]
fn a_year_past_9999_cannot_be_signed() {
    assert_eq!(date_time(UNIX_EPOCH).unwrap(), "19700101T000000Z");
    assert_eq!(date_time(UNIX_EPOCH - Duration::from_secs(1)).unwrap(), "19691231T235959Z");
    assert!(date_time(UNIX_EPOCH + Duration::from_secs(300_000_000_000)).is_none());
}
