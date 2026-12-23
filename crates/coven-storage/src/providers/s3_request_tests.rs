use super::*;
use crate::providers::s3::client::Operation;
use crate::providers::s3::uploads::AbortMultipartUpload;

/// The SDK encodes a key the same way, whatever characters it has.
#[test]
fn a_keys_reserved_and_wide_characters_are_encoded_but_its_slashes_are_kept() {
    let request = Request::object(Method::HEAD, "a/<> `?\u{1f431}~-_.b").unwrap();
    assert_eq!(request.key, "a/%3C%3E%20%60%3F%F0%9F%90%B1~-_.b");
}

#[test]
fn every_printable_query_character_is_encoded_or_unreserved() {
    let printable: String = (32u8..127).map(char::from).collect();
    let request = Request::bucket(Method::GET).flag("uploads").query("prefix", &printable);
    let encoded = request.query.strip_prefix("uploads&prefix=").unwrap();
    let mut decoded = encoded.to_owned();
    for (start, _) in encoded.match_indices('%').collect::<Vec<_>>().into_iter().rev() {
        let byte = u8::from_str_radix(&encoded[start + 1..start + 3], 16).unwrap();
        decoded.replace_range(start..start + 3, &char::from(byte).to_string());
    }
    assert_eq!(decoded, printable);
    assert!(encoded.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"%-_.~".contains(&byte)));
}

/// The SDK refuses these too: without them the request names the bucket.
#[test]
fn an_empty_key_or_upload_id_is_refused() {
    let refused = |request: Result<Request, RequestError>| request.err().unwrap().to_string();
    assert_eq!(refused(Request::object(Method::GET, "")), "the S3 request names no object key");
    let abort = AbortMultipartUpload { key: "object", upload: "" };
    assert_eq!(refused(abort.request()), "the S3 request names no upload id");
}

#[test]
fn a_header_value_with_a_line_end_is_refused_without_its_text() {
    let error = Request::bucket(Method::PUT).header("x-amz-meta-a", "secret\r\nx: y").err();
    let error = StorageError::from(error.unwrap());
    assert_eq!(error.failure(), StorageFailure::InvalidConfiguration);
    assert!(!format!("{error:?} {error}").contains("secret"));
    assert!(error.to_string().contains("x-amz-meta-a"));
}
