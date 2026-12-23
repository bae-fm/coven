use super::*;

fn reply(status: u16, body: &str) -> ProviderResponse {
    ProviderResponse::new(status, HeaderMap::new(), body.into())
}

/// Values are read from elements in any namespace, with their entities.
fn its_values_are_read(body: &str) {
    let reply = reply(200, body);
    let document = xml(&reply).unwrap();
    let result = root(&document, "R").unwrap();
    assert_eq!(required(result, "A").unwrap(), "\"x&y\"");
    assert_eq!(value::<u64>(result, "N").unwrap(), 7);
    assert_eq!(text(result, "T"), Some(""));
    assert_eq!(text(result, "Absent"), None);
}

coven_foundation::test_cases! {
    test;
    its_values_are_read;
    a_reply_without_a_namespace_is_read("<R><A>&quot;x&amp;y&quot;</A><N>7</N><T/></R>");
    a_reply_in_a_default_namespace_is_read("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\n<R xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n\t<A>&quot;x&amp;y&quot;</A>\n\t<N>7</N>\n\t<T></T>\n</R>\n");
    a_reply_with_a_namespace_prefix_is_read("<s:R xmlns:s=\"urn:s\"><s:A>&#34;x&#38;y&#34;</s:A><s:N>7</s:N><s:T/></s:R>");
}

/// Each failure names the field, and none has the reply's own text.
#[test]
fn a_missing_empty_or_malformed_field_is_an_error_that_names_it() {
    let reply = reply(200, "<R><Empty/><N>credential-echo</N></R>");
    let document = xml(&reply).unwrap();
    let result = root(&document, "R").unwrap();
    for (error, expected) in [
        (required(result, "Key").unwrap_err(), "the reply omitted Key"),
        (required(result, "Empty").unwrap_err(), "the reply omitted Empty"),
        (value::<u64>(result, "N").unwrap_err(), "the reply's N is malformed"),
        (date(result, "N").unwrap_err(), "the reply's N is malformed"),
        (root(&document, "ListBucketResult").unwrap_err(), "the reply is not a ListBucketResult"),
    ] {
        assert_eq!(error.to_string(), expected);
        assert!(!format!("{error:?}").contains("credential-echo"));
    }
}

#[test]
fn a_body_that_is_not_xml_is_an_error_without_its_text() {
    let cut = xml(&reply(200, "<credential-echo")).unwrap_err();
    assert!(matches!(cut, ReplyError::NotXml(_)));
    assert!(!format!("{cut:?} {cut}").contains("credential-echo"));
    let bytes = ProviderResponse::new(200, HeaderMap::new(), vec![0xff, 0xfe]);
    assert!(matches!(xml(&bytes).unwrap_err(), ReplyError::NotText));
}

#[test]
fn an_error_document_is_told_from_a_result_and_from_a_page() {
    // The reply of the SDK's own test of an error with status 200.
    let slow = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>
        <Error>
            <Code>SlowDown</Code>
            <Message>Please reduce your request rate.</Message>
            <RequestId>K2H6N7ZGQT6WHCEG</RequestId>
        </Error>
";
    assert!(is_error(&reply(200, slow)));
    assert_eq!(error_code(&reply(200, slow)).unwrap().as_deref(), Some("SlowDown"));
    for other in ["", "<CopyObjectResult><Code>SlowDown</Code></CopyObjectResult>", "<html>"] {
        assert!(!is_error(&reply(200, other)), "{other}");
    }
}

#[test]
fn a_bodyless_refusal_has_a_code_for_absence_alone() {
    assert_eq!(error_code(&reply(404, "")).unwrap().as_deref(), Some("NotFound"));
    assert_eq!(error_code(&reply(403, "")).unwrap(), None);
}
