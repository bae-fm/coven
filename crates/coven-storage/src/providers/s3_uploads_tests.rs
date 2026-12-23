use super::*;
use crate::providers::s3::profile;
use http::HeaderMap;

fn line(request: &Request) -> String {
    format!("{} {}?{}", request.method, request.key, request.query)
}

fn read<O: Operation>(operation: &O, body: &str) -> Result<O::Reply, ReplyError> {
    operation.read(&ProviderResponse::new(200, HeaderMap::new(), body.into()), &profile::PLAIN)
}

/// The SDK's cases: it escapes what a reader would otherwise change.
#[test]
fn text_is_escaped_for_an_element() {
    for (text, expected) in [
        ("<helo>&\"'", "&lt;helo&gt;&amp;&quot;&apos;"),
        ("\n \n", "&#xA; &#xA;"),
        ("a\r\n b\n c\r", "a&#xD;&#xA; b&#xA; c&#xD;"),
        ("a\r\u{85} b\u{85}", "a&#xD;&#x85; b&#x85;"),
        ("a\r\u{2028} b\u{85} c\u{2028}", "a&#xD;&#x2028; b&#x85; c&#x2028;"),
    ] {
        assert_eq!(escaped(text), expected);
        let document = format!("<T>{expected}</T>");
        let document = roxmltree::Document::parse(&document).unwrap();
        assert_eq!(document.root_element().text(), Some(text));
    }
}

#[test]
fn an_uploads_requests_name_it_and_its_parts() {
    let create = CreateMultipartUpload { key: "a", markers: Markers::default() };
    assert_eq!(line(&create.request().unwrap()), "POST a?uploads");
    let sent = &ByteProgress::unread();
    let part = UploadPart { key: "a", upload: "i/d", number: 2, bytes: b"x", sent };
    assert_eq!(line(&part.request().unwrap()), "PUT a?x-id=UploadPart&partNumber=2&uploadId=i%2Fd");
    let abort = AbortMultipartUpload { key: "a", upload: "id" };
    assert_eq!(line(&abort.request().unwrap()), "DELETE a?x-id=AbortMultipartUpload&uploadId=id");
    let list = ListParts { key: "a", upload: "id", marker: Some("7") };
    assert_eq!(
        line(&list.request().unwrap()),
        "GET a?x-id=ListParts&part-number-marker=7&uploadId=id"
    );
    let after = UploadMarker { key: "p/k".into(), id: "m".into() };
    let list = ListMultipartUploads { prefix: "p/", after: Some(&after) };
    assert_eq!(
        line(&list.request().unwrap()),
        "GET ?uploads&key-marker=p%2Fk&prefix=p%2F&upload-id-marker=m"
    );
}

#[test]
fn a_completion_names_each_part_in_order_and_refuses_an_occupied_path_when_asked() {
    let parts = [(1, "\"one\""), (2, "two")].map(|(number, etag)| S3Part {
        number,
        size: 1,
        etag: etag.into(),
    });
    for create_once in [false, true] {
        let complete =
            CompleteMultipartUpload { key: "a", upload: "id", parts: &parts, create_once };
        let request = complete.request().unwrap();
        assert_eq!(line(&request), "POST a?uploadId=id");
        assert_eq!(request.headers["content-type"], "application/xml");
        assert_eq!(request.headers.get("if-none-match").is_some(), create_once);
        assert_eq!(
            std::str::from_utf8(&request.body).unwrap(),
            "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Part><ETag>&quot;one&quot;</ETag><PartNumber>1</PartNumber></Part>\
             <Part><ETag>two</ETag><PartNumber>2</PartNumber></Part>\
             </CompleteMultipartUpload>"
        );
    }
}

#[test]
fn replies_are_read_by_the_result_they_name() {
    let create = CreateMultipartUpload { key: "a", markers: Markers::default() };
    let started =
        "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>";
    assert_eq!(read(&create, started).unwrap(), "id");
    assert_eq!(
        read(&create, "<InitiateMultipartUploadResult/>").unwrap_err().to_string(),
        "the reply omitted UploadId"
    );
    let complete =
        CompleteMultipartUpload { key: "a", upload: "id", parts: &[], create_once: false };
    read(&complete, "<CompleteMultipartUploadResult/>").unwrap();
    // A page a proxy answers with has not assembled an object.
    assert!(read(&complete, "<html/>").is_err());
}

#[test]
fn a_page_without_its_completion_or_its_marker_is_an_error() {
    let list = ListParts { key: "a", upload: "id", marker: None };
    let part = "<Part><PartNumber>3</PartNumber><Size>9</Size><ETag>e</ETag></Part>";
    let page =
        |rest: &str| read(&list, &format!("<ListPartsResult>{part}{rest}</ListPartsResult>"));
    let whole = page("<IsTruncated>false</IsTruncated>").unwrap();
    assert_eq!((whole.parts[0].number, whole.parts[0].size, whole.next), (3, 9, None));
    let truncated = "<IsTruncated>true</IsTruncated>";
    let more = page(&format!("{truncated}<NextPartNumberMarker>3</NextPartNumberMarker>"));
    assert_eq!(more.unwrap().next.as_deref(), Some("3"));
    assert!(matches!(page(""), Err(ReplyError::Omitted("IsTruncated"))));
    assert!(matches!(page(truncated), Err(ReplyError::Omitted("NextPartNumberMarker"))));

    let list = ListMultipartUploads { prefix: "", after: None };
    let page = |rest: &str| {
        let upload = "<Upload><Key>k</Key><UploadId>u</UploadId></Upload>";
        let body =
            format!("<ListMultipartUploadsResult>{upload}{rest}</ListMultipartUploadsResult>");
        read(&list, &body)
    };
    let whole = page("<IsTruncated>false</IsTruncated>").unwrap();
    assert_eq!(whole.uploads, [("k".to_owned(), "u".to_owned())]);
    assert!(whole.next.is_none());
    assert!(matches!(page(truncated), Err(ReplyError::Omitted("NextKeyMarker"))));
}
