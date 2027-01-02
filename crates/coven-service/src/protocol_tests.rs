//! The text of each message (format.md D16): a device and a service that run
//! different builds of coven read it alike.

use super::*;
use coven_foundation::test_cases;
use std::fmt::Debug;

const SLOT: &str = r#"{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","size":700,"stored_at":{"seconds":1798848000,"nanos":5},"id":"7c1e0000-0000-4000-8000-000000000001","revision":"7c1e0000-0000-4000-8000-000000000002"}"#;

const UPLOAD: &str = r#"{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","id":"7c1e0000-0000-4000-8000-000000000001","size":2000000}"#;

const MEMBER: &str = "0a000000-0000-4000-8000-000000000001";

/// A public signing key.
const SIGNING: &str = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";

/// The text is read, and is what the value it gives is written as.
fn is_written_so<T>(text: &str)
where
    T: Serialize + for<'de> Deserialize<'de> + Debug,
{
    let value: T = serde_json::from_str(text).unwrap();
    assert_eq!(serde_json::to_string(&value).unwrap(), text, "{value:?}");
}

fn request(text: &str) {
    let message = format!(r#"{{"time":1798848000,"statements":[],"code":null,"request":{text}}}"#);
    is_written_so::<Message>(&message);
}

fn upload(text: &str) {
    request(&text.replace("UPLOAD", UPLOAD));
}

fn change(text: &str) {
    let text = text.replace("MEMBER", MEMBER).replace("SIGNING", SIGNING);
    upload(&format!(r#"{{"BeginUpload":{{"upload":UPLOAD,"note":{{"Membership":{text}}}}}}}"#));
}

fn reply(text: &str) {
    is_written_so::<Reply>(&text.replace("SLOT", SLOT));
}

test_cases! {
    test; request;
    a_request_for_the_amount_has_one_text(r#""Amount""#);
    a_request_for_a_status_has_one_text(
        r#"{"Status":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41"}}"#
    );
    a_create_has_one_text(
        r#"{"Create":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","note":"Plain"}}"#
    );
    a_read_of_a_range_has_one_text(
        r#"{"Read":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","range":[0,700]}}"#
    );
    a_permit_has_one_text(r#"{"Present":{"permit":"00"}}"#);
}

test_cases! {
    test; upload;
    the_beginning_of_a_bound_file_has_one_text(r#"{"BeginUpload":{"upload":UPLOAD,"note":"Bound"}}"#);
    a_resumed_upload_has_one_text(r#"{"ResumeUpload":UPLOAD}"#);
    a_part_to_sign_has_one_text(
        r#"{"SignPart":{"upload":UPLOAD,"number":1,"sha256":"00000000000000000000000000000000000000000000000000000000000000ff"}}"#
    );
}

test_cases! {
    test; change;
    an_admission_has_one_text(
        r#"{"AdmitMember":{"member":"MEMBER","signing":"SIGNING","admin":false,"device":4}}"#
    );
    a_role_has_one_text(r#"{"ChangeRole":{"member":"MEMBER","admin":true}}"#);
    a_registration_has_one_text(r#"{"AddDevice":{"replaces":null}}"#);
    new_keys_have_one_text(r#"{"ReplaceMemberKeys":{"member":"MEMBER","signing":"SIGNING"}}"#);
}

test_cases! {
    test; reply;
    a_created_object_has_one_text(r#"{"Created":SLOT}"#);
    an_absent_object_has_one_text(r#"{"Status":null}"#);
    a_link_to_read_at_has_one_text(r#"{"ReadAt":{"object":SLOT,"url":"https://storage.example/x","range":[0,9]}}"#);
    the_arrived_parts_have_one_text(r#"{"Resumed":{"Parts":[1,2]}}"#);
    a_published_upload_has_one_text(r#"{"Resumed":"Published"}"#);
    the_amount_has_one_text(r#"{"Amount":{"amount":100,"ends_at":1798848000,"used":7}}"#);
    a_full_store_has_one_text(r#"{"Failed":{"Full":{"limit":"Ended","amount":100,"used":7}}}"#);
    a_limited_store_has_one_text(r#"{"Failed":{"Limited":{"limit":"Downloads","seconds":60}}}"#);
    a_stop_has_one_text(r#"{"Refused":{"Stopped":{"kind":"DeviceRemoved","slot":60}}}"#);
    a_refused_permit_has_one_text(r#"{"Refused":{"Permit":"Replaced"}}"#);
}
