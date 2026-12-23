use super::*;
use http::Method;

fn sent_to(endpoint: Option<&str>, region: &str, key: &str) -> Result<Url, RequestError> {
    let endpoint = endpoint.map(|endpoint| endpoint.parse().unwrap());
    let endpoint = Endpoint::new(endpoint.as_ref(), region, "bucket").unwrap();
    let request = Request::object(Method::GET, key).unwrap().flag("uploads");
    let path = endpoint.path(&request);
    endpoint.url(&request, &path)
}

/// A location without an endpoint is at its region's Amazon host.
fn a_region_is_at(region: &str, host: &str) {
    let url = sent_to(None, region, "a/b").unwrap();
    assert_eq!(url.as_str(), format!("https://{host}/bucket/a/b?uploads"));
}

// One region of each partition in the SDK's table.
coven_foundation::test_cases! {
    test;
    a_region_is_at;
    the_standard_partition_has_its_host("us-east-1", "s3.us-east-1.amazonaws.com");
    the_us_government_partition_has_its_host("us-gov-west-1", "s3.us-gov-west-1.amazonaws.com");
    the_china_partition_has_its_host("cn-north-1", "s3.cn-north-1.amazonaws.com.cn");
    the_european_sovereign_partition_has_its_host("eusc-de-east-1", "s3.eusc-de-east-1.amazonaws.eu");
    the_iso_partition_has_its_host("us-iso-east-1", "s3.us-iso-east-1.c2s.ic.gov");
    the_iso_b_partition_has_its_host("us-isob-east-1", "s3.us-isob-east-1.sc2s.sgov.gov");
    the_iso_e_partition_has_its_host("eu-isoe-west-1", "s3.eu-isoe-west-1.cloud.adc-e.uk");
    the_iso_f_partition_has_its_host("us-isof-south-1", "s3.us-isof-south-1.csp.hci.ic.gov");
}

fn a_region_that_is_no_host_label_is_refused(region: &str) {
    let refused = Endpoint::new(None, region, "bucket").err().unwrap();
    assert_eq!(refused.failure(), StorageFailure::InvalidConfiguration);
}

coven_foundation::test_cases! {
    test;
    a_region_that_is_no_host_label_is_refused;
    an_empty_region_is_refused("");
    a_region_with_a_host_and_a_slash_is_refused("evil.example/");
    a_region_with_an_underscore_is_refused("us_east");
    a_region_that_starts_with_a_hyphen_is_refused("-a");
    a_region_with_a_space_is_refused("us east");
}

/// An endpoint's port and path come before the bucket.
fn an_endpoint_is_sent_to(endpoint: &str, expected: &str) {
    assert_eq!(sent_to(Some(endpoint), "auto", "k").unwrap().as_str(), expected);
}

coven_foundation::test_cases! {
    test;
    an_endpoint_is_sent_to;
    an_endpoints_port_is_kept("http://localhost:8333", "http://localhost:8333/bucket/k?uploads");
    the_schemes_own_port_is_left_out("https://example.com:443/", "https://example.com/bucket/k?uploads");
    an_endpoints_path_comes_before_the_bucket("https://example.com/s3/", "https://example.com/s3/bucket/k?uploads");
    an_ipv6_endpoint_keeps_its_brackets("http://[::1]:9000", "http://[::1]:9000/bucket/k?uploads");
}

/// The SDK sends such a path as it is. reqwest's URL folds the segments away,
/// which would name another object, so the request is refused instead.
fn a_key_with_dot_segments_is_refused(key: &str) {
    assert!(matches!(sent_to(None, "auto", key), Err(RequestError::Path)));
}

coven_foundation::test_cases! {
    test;
    a_key_with_dot_segments_is_refused;
    dot_segments_inside_a_key_are_refused("a/.././b.txt");
    a_key_of_two_dots_is_refused("..");
    a_key_that_starts_with_a_dot_segment_is_refused("./a");
    a_key_that_ends_with_a_dot_segment_is_refused("a/..");
}

#[test]
fn names_that_start_with_dots_are_kept() {
    let kept = sent_to(None, "auto", ".coven/..a").unwrap();
    assert_eq!(kept.path(), "/bucket/.coven/..a");
}
