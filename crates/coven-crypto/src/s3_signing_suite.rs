//! The V4 signing test suite's cases that S3's rules share.
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! From aws-sigv4 1.6.0, `aws-signing-test-suite/v4`. Changed for coven: each
//! case's folder is one constant, with its path and query decoded.
//! Left out are the cases that S3 or coven signs otherwise or not at all:
//! normalized and twice-encoded paths, session tokens, and a header value of
//! several lines.

pub(super) struct Case {
    pub(super) method: &'static str,
    pub(super) path: &'static str,
    pub(super) query: &'static [(&'static str, &'static str)],
    pub(super) headers: &'static [(&'static str, &'static str)],
    pub(super) body: &'static str,
    /// Whether the case sends the payload's hash as a header, as S3 needs.
    pub(super) payload_header: bool,
    pub(super) canonical_request: &'static str,
    pub(super) signature: &'static str,
}

pub(super) const GET_HEADER_KEY_DUPLICATE: Case = Case {
    method: "GET",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com"), ("My-Header1", "value2"), ("My-Header1", "value2"), ("My-Header1", "value1")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n\nhost:example.amazonaws.com\nmy-header1:value2,value2,value1\nx-amz-date:20150830T123600Z\n\nhost;my-header1;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "c9d5ea9f3f72853aea855b47ea873832890dbdd183b4468f858259531a5138ea",
};
pub(super) const GET_HEADER_VALUE_ORDER: Case = Case {
    method: "GET",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com"), ("My-Header1", "value4"), ("My-Header1", "value1"), ("My-Header1", "value3"), ("My-Header1", "value2")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n\nhost:example.amazonaws.com\nmy-header1:value4,value1,value3,value2\nx-amz-date:20150830T123600Z\n\nhost;my-header1;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "08c7e5a9acfcfeb3ab6b2185e75ce8b1deb5e634ec47601a50643f830c755c01",
};
pub(super) const GET_HEADER_VALUE_TRIM: Case = Case {
    method: "GET",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com"), ("My-Header1", " value1"), ("My-Header2", " \"a   b   c\"")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n\nhost:example.amazonaws.com\nmy-header1:value1\nmy-header2:\"a b c\"\nx-amz-date:20150830T123600Z\n\nhost;my-header1;my-header2;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "acc3ed3afb60bb290fc8d2dd0098b9911fcaa05412b367055dee359757a9c736",
};
pub(super) const GET_RELATIVE_RELATIVE_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "/example1/example2/../..",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/example1/example2/../..\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "dc33e0856fd4baca4d7aa2146c38958283844764f38c74252a333df5e613003b",
};
pub(super) const GET_RELATIVE_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "/example/..",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/example/..\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "eca7ead57bb5aa5c8e28007acd4ff04e1ff9a0ff3b237ec1554a184887ff9282",
};
pub(super) const GET_SLASH_DOT_SLASH_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "/./",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/./\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "68714168e6557f8f2de0ef956fc24dc2593a4bd2961f8df51898d8a134695145",
};
pub(super) const GET_SLASH_POINTLESS_DOT_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "/./example",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/./example\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "beb03f223f7deae4146464f06e29eebbee9c8afbe15c290cf07aa8b119e14cff",
};
pub(super) const GET_SLASH_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "//",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n//\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "c88bcd3d312d75078c0cd961d6deae3f4c754924b01669efcfcb439fd5e5b76e",
};
pub(super) const GET_SLASHES_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "//example//",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n//example//\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "87cca117541a147f6df867677d98a7d80dff226d2bfca9e4ffa899665623c7e5",
};
pub(super) const GET_SPACE_UNNORMALIZED: Case = Case {
    method: "GET",
    path: "/example space/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/example%20space/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "652487583200325589f1fba4c7e578f72c47cb61beeca81406b39ddec1366741",
};
pub(super) const GET_UNRESERVED: Case = Case {
    method: "GET",
    path: "/-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "07ef7494c76fa4850883e2b006601f940f8a34d404d0cfa977f52a65bbf5f24f",
};
pub(super) const GET_UTF8: Case = Case {
    method: "GET",
    path: "/ሴ",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/%E1%88%B4\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "8318018e0b0f223aa2bbf98705b62bb787dc9c0e678f255a891fd03141be5d85",
};
pub(super) const GET_VANILLA: Case = Case {
    method: "GET",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
};
pub(super) const GET_VANILLA_EMPTY_QUERY_KEY: Case = Case {
    method: "GET",
    path: "/",
    query: &[("Param1", "value1")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\nParam1=value1\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "a67d582fa61cc504c4bae71f336f98b97f1ea3c7a6bfe1b6e45aec72011b9aeb",
};
pub(super) const GET_VANILLA_QUERY: Case = Case {
    method: "GET",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
};
pub(super) const GET_VANILLA_QUERY_ORDER_ENCODED: Case = Case {
    method: "GET",
    path: "/",
    query: &[("Param-3", "Value3"), ("Param", "Value2"), ("ሴ", "Value1")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n%E1%88%B4=Value1&Param=Value2&Param-3=Value3\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "371d3713e185cc334048618a97f809c9ffe339c62934c032af5a0e595648fcac",
};
pub(super) const GET_VANILLA_QUERY_ORDER_KEY_CASE: Case = Case {
    method: "GET",
    path: "/",
    query: &[("Param2", "value2"), ("Param1", "value1")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\nParam1=value1&Param2=value2\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
};
pub(super) const GET_VANILLA_QUERY_UNRESERVED: Case = Case {
    method: "GET",
    path: "/",
    query: &[("-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", "-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz=-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "9c3e54bfcdf0b19771a7f523ee5669cdf59bc7cc0884027167c21bb143a40197",
};
pub(super) const GET_VANILLA_UTF8_QUERY: Case = Case {
    method: "GET",
    path: "/",
    query: &[("ሴ", "bar")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "GET\n/\n%E1%88%B4=bar\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "2cdec8eed098649ff3a119c94853b13c643bcf08f8b0a1d91e12c9027818dd04",
};
pub(super) const POST_HEADER_KEY_CASE: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b",
};
pub(super) const POST_HEADER_KEY_SORT: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com"), ("My-Header1", "value1")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\n\nhost:example.amazonaws.com\nmy-header1:value1\nx-amz-date:20150830T123600Z\n\nhost;my-header1;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "c5410059b04c1ee005303aed430f6e6645f61f4dc9e1461ec8f8916fdf18852c",
};
pub(super) const POST_HEADER_VALUE_CASE: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com"), ("My-Header1", "VALUE1")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\n\nhost:example.amazonaws.com\nmy-header1:VALUE1\nx-amz-date:20150830T123600Z\n\nhost;my-header1;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "cdbc9802e29d2942e5e10b5bccfdd67c5f22c7c4e8ae67b53629efa58b974b7d",
};
pub(super) const POST_VANILLA: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b",
};
pub(super) const POST_VANILLA_EMPTY_QUERY_VALUE: Case = Case {
    method: "POST",
    path: "/",
    query: &[("Param1", "value1")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\nParam1=value1\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "28038455d6de14eafc1f9222cf5aa6f1a96197d7deb8263271d420d138af7f11",
};
pub(super) const POST_VANILLA_QUERY: Case = Case {
    method: "POST",
    path: "/",
    query: &[("Param1", "value1")],
    headers: &[("Host", "example.amazonaws.com")],
    body: "",
    payload_header: false,
    canonical_request: "POST\n/\nParam1=value1\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    signature: "28038455d6de14eafc1f9222cf5aa6f1a96197d7deb8263271d420d138af7f11",
};
pub(super) const POST_X_WWW_FORM_URLENCODED: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Content-Type", "application/x-www-form-urlencoded"), ("Host", "example.amazonaws.com"), ("Content-Length", "13")],
    body: "Param1=value1",
    payload_header: true,
    canonical_request: "POST\n/\n\ncontent-length:13\ncontent-type:application/x-www-form-urlencoded\nhost:example.amazonaws.com\nx-amz-content-sha256:9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e\nx-amz-date:20150830T123600Z\n\ncontent-length;content-type;host;x-amz-content-sha256;x-amz-date\n9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e",
    signature: "d3875051da38690788ef43de4db0d8f280229d82040bfac253562e56c3f20e0b",
};
pub(super) const POST_X_WWW_FORM_URLENCODED_PARAMETERS: Case = Case {
    method: "POST",
    path: "/",
    query: &[],
    headers: &[("Content-Type", "application/x-www-form-urlencoded; charset=utf-8"), ("Host", "example.amazonaws.com"), ("Content-Length", "13")],
    body: "Param1=value1",
    payload_header: true,
    canonical_request: "POST\n/\n\ncontent-length:13\ncontent-type:application/x-www-form-urlencoded; charset=utf-8\nhost:example.amazonaws.com\nx-amz-content-sha256:9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e\nx-amz-date:20150830T123600Z\n\ncontent-length;content-type;host;x-amz-content-sha256;x-amz-date\n9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e",
    signature: "328d1b9eaadca9f5818ef05e8392801e091653bafec24fcab71e7344e7f51422",
};
