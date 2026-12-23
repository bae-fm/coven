use super::*;
use crate::providers::s3::profile;

/// The method, key, query and headers of `request`.
fn shown(request: &Request) -> (String, Vec<(&str, &str)>) {
    let headers =
        request.headers.iter().map(|(name, value)| (name.as_str(), value.to_str().unwrap()));
    (format!("{} {}?{}", request.method, request.key, request.query), headers.collect())
}

#[test]
fn get_and_head_name_the_range_and_the_checksums_they_ask_for() {
    let range = Some(ByteRange::new(1, 4).unwrap());
    let get = GetObject { key: "a/b", range, checksums: true }.request().unwrap();
    assert_eq!(
        shown(&get),
        (
            "GET a/b?x-id=GetObject".into(),
            vec![("range", "bytes=1-3"), ("x-amz-checksum-mode", "ENABLED")]
        )
    );
    let head = HeadObject { key: "a/b", checksums: false }.request().unwrap();
    assert_eq!(shown(&head), ("HEAD a/b?".into(), vec![]));
}

#[test]
fn a_put_carries_its_markers_condition_type_and_bytes() {
    let put = PutObject {
        key: "a",
        bytes: b"bytes",
        markers: Markers { upload: Some("u"), revision: Some("r") },
        condition: Some(("if-none-match", "*")),
        sent: &ByteProgress::unread(),
    };
    let request = put.request().unwrap();
    assert_eq!(
        shown(&request),
        (
            "PUT a?x-id=PutObject".into(),
            vec![
                ("x-amz-meta-coven-upload", "u"),
                ("x-amz-meta-coven-revision", "r"),
                ("if-none-match", "*"),
                ("content-type", "application/octet-stream"),
            ]
        )
    );
    assert_eq!(&request.body[..], b"bytes");
}

#[test]
fn a_delete_and_a_copy_have_no_body() {
    let delete = DeleteObject { key: "a" }.request().unwrap();
    assert_eq!(shown(&delete), ("DELETE a?x-id=DeleteObject".into(), vec![]));
    let copy = CopyObject {
        bucket: "bucket",
        source: "store/from",
        key: "store/to",
        condition: ("x-amz-if-generation-match", "0"),
    };
    let request = copy.request().unwrap();
    assert_eq!(
        shown(&request),
        (
            "PUT store/to?x-id=CopyObject".into(),
            vec![("x-amz-copy-source", "/bucket/store/from"), ("x-amz-if-generation-match", "0"),]
        )
    );
    assert!(delete.body.is_empty() && request.body.is_empty());
}

#[test]
fn a_copys_reply_is_its_result_or_empty() {
    let copy = CopyObject {
        bucket: "bucket",
        source: "from",
        key: "to",
        condition: ("if-none-match", "*"),
    };
    let read = |body: &str| {
        let reply = ProviderResponse::new(200, http::HeaderMap::new(), body.as_bytes().to_vec());
        copy.read(&reply, &profile::PLAIN)
    };
    read("").unwrap();
    read("<CopyObjectResult><ETag>e</ETag></CopyObjectResult>").unwrap();
    // A page a proxy answers with has copied no object.
    assert!(matches!(read("<html/>"), Err(ReplyError::OtherReply("CopyObjectResult"))));
    assert!(matches!(read("copied"), Err(ReplyError::NotXml(_))));
}

#[test]
fn a_head_reply_without_a_field_coven_needs_names_it() {
    let stated = [
        ("content-length", "5"),
        ("last-modified", "Tue, 06 Oct 2026 00:00:00 GMT"),
        ("etag", "\"e\""),
    ];
    let read = |stated: &[(&'static str, &'static str)]| {
        let headers = stated
            .iter()
            .map(|(name, value)| (http::HeaderName::from_static(name), value.parse().unwrap()))
            .collect();
        HeadObject { key: "a", checksums: false }
            .read(&ProviderResponse::new(200, headers, Vec::new()), &profile::PLAIN)
    };
    let object = read(&stated).unwrap();
    assert_eq!((object.length, object.etag.as_str()), (5, "\"e\""));
    assert_eq!(object.last_modified.seconds(), 1_791_244_800);
    for (index, (name, _)) in stated.iter().enumerate() {
        let mut missing = stated.to_vec();
        missing.remove(index);
        assert_eq!(read(&missing).err().unwrap().to_string(), format!("the reply omitted {name}"));
        let mut malformed = stated.to_vec();
        malformed[index].1 = "";
        assert!(read(&malformed).is_err(), "{name}");
    }
}
