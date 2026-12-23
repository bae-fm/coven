use super::*;
use crate::providers::s3::profile;
use http::HeaderMap;

fn line(request: &Request) -> String {
    format!("{} {}?{}", request.method, request.key, request.query)
}

fn read<O: Operation>(operation: &O, body: &str) -> Result<O::Reply, ReplyError> {
    operation.read(&ProviderResponse::new(200, HeaderMap::new(), body.into()), &profile::PLAIN)
}

/// The SDK escapes what a reader would otherwise change.
fn text_is_escaped_for_an_element(text: &str, expected: &str) {
    assert_eq!(escaped(text), expected);
    let document = format!("<T>{expected}</T>");
    let document = roxmltree::Document::parse(&document).unwrap();
    assert_eq!(document.root_element().text(), Some(text));
}

// The SDK's cases.
coven_foundation::test_cases! {
    test;
    text_is_escaped_for_an_element;
    markup_and_quotes_are_escaped("<helo>&\"'", "&lt;helo&gt;&amp;&quot;&apos;");
    line_feeds_are_escaped("\n \n", "&#xA; &#xA;");
    carriage_returns_are_escaped("a\r\n b\n c\r", "a&#xD;&#xA; b&#xA; c&#xD;");
    next_line_characters_are_escaped("a\r\u{85} b\u{85}", "a&#xD;&#x85; b&#x85;");
    line_separators_are_escaped("a\r\u{2028} b\u{85} c\u{2028}", "a&#xD;&#x2028; b&#x85; c&#x2028;");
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

fn a_completion_names_each_part_in_order(create_once: bool, condition: Option<&str>) {
    let parts = [(1, "\"one\""), (2, "two")].map(|(number, etag)| S3Part {
        number,
        size: 1,
        etag: etag.into(),
    });
    let complete = CompleteMultipartUpload { key: "a", upload: "id", parts: &parts, create_once };
    let request = complete.request().unwrap();
    assert_eq!(line(&request), "POST a?uploadId=id");
    assert_eq!(request.headers["content-type"], "application/xml");
    let stated = request.headers.get("if-none-match").map(|value| value.to_str().unwrap());
    assert_eq!(stated, condition);
    assert_eq!(
        std::str::from_utf8(&request.body).unwrap(),
        "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Part><ETag>&quot;one&quot;</ETag><PartNumber>1</PartNumber></Part>\
         <Part><ETag>two</ETag><PartNumber>2</PartNumber></Part>\
         </CompleteMultipartUpload>"
    );
}

coven_foundation::test_cases! {
    test;
    a_completion_names_each_part_in_order;
    a_completion_can_replace_an_object(false, None);
    a_completion_that_creates_once_refuses_an_occupied_path(true, Some("*"));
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
