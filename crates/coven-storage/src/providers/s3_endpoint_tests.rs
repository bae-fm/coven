use super::*;
use http::Method;

fn sent_to(endpoint: Option<&str>, region: &str, key: &str) -> Result<Url, RequestError> {
    let endpoint = endpoint.map(|endpoint| endpoint.parse().unwrap());
    let endpoint = Endpoint::new(endpoint.as_ref(), region, "bucket").unwrap();
    let request = Request::object(Method::GET, key).unwrap().flag("uploads");
    let path = endpoint.path(&request);
    endpoint.url(&request, &path)
}

/// One region of each partition in the SDK's table.
#[test]
fn a_location_without_an_endpoint_is_at_its_regions_amazon_host() {
    for (region, host) in [
        ("us-east-1", "s3.us-east-1.amazonaws.com"),
        ("us-gov-west-1", "s3.us-gov-west-1.amazonaws.com"),
        ("cn-north-1", "s3.cn-north-1.amazonaws.com.cn"),
        ("eusc-de-east-1", "s3.eusc-de-east-1.amazonaws.eu"),
        ("us-iso-east-1", "s3.us-iso-east-1.c2s.ic.gov"),
        ("us-isob-east-1", "s3.us-isob-east-1.sc2s.sgov.gov"),
        ("eu-isoe-west-1", "s3.eu-isoe-west-1.cloud.adc-e.uk"),
        ("us-isof-south-1", "s3.us-isof-south-1.csp.hci.ic.gov"),
    ] {
        let url = sent_to(None, region, "a/b").unwrap();
        assert_eq!(url.as_str(), format!("https://{host}/bucket/a/b?uploads"));
    }
}

#[test]
fn a_region_that_is_no_host_label_is_refused() {
    for region in ["", "evil.example/", "us_east", "-a", "us east"] {
        let refused = Endpoint::new(None, region, "bucket").err().unwrap();
        assert_eq!(refused.failure(), StorageFailure::InvalidConfiguration, "{region}");
    }
}

#[test]
fn an_endpoints_port_and_path_come_before_the_bucket() {
    for (endpoint, expected) in [
        ("http://localhost:8333", "http://localhost:8333/bucket/k?uploads"),
        ("https://example.com:443/", "https://example.com/bucket/k?uploads"),
        ("https://example.com/s3/", "https://example.com/s3/bucket/k?uploads"),
        ("http://[::1]:9000", "http://[::1]:9000/bucket/k?uploads"),
    ] {
        assert_eq!(sent_to(Some(endpoint), "auto", "k").unwrap().as_str(), expected);
    }
}

/// The SDK sends such a path as it is. reqwest's URL folds the segments away,
/// which would name another object, so the request is refused instead.
#[test]
fn a_key_with_dot_segments_is_refused_and_a_dotted_name_is_kept() {
    for key in ["a/.././b.txt", "..", "./a", "a/.."] {
        assert!(matches!(sent_to(None, "auto", key), Err(RequestError::Path)), "{key}");
    }
    let kept = sent_to(None, "auto", ".coven/..a").unwrap();
    assert_eq!(kept.path(), "/bucket/.coven/..a");
}
