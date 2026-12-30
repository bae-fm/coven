use super::*;
use crate::providers::cloudkit::{prepare, watch_account, CloudKitStorage};
use crate::StorageConfig;
use coven_foundation::{id_source::UuidIds, task::LoggedBugs};
use objc2_core_foundation::CFType;
use std::sync::Arc;

fn allows(value: CFRetained<CFType>) {
    allows_cloudkit(Some(&value)).unwrap();
}

coven_foundation::test_cases! {
    test;
    allows;
    an_array_of_cloudkit_allows_it(array(&["CloudKit"]));
    an_array_that_lists_cloudkit_after_another_service_allows_it(
        array(&["CloudDocuments", "CloudKit"])
    );
}

fn refuses(value: Option<CFRetained<CFType>>) {
    assert_refused(allows_cloudkit(value.as_deref()).unwrap_err());
}

coven_foundation::test_cases! {
    test;
    refuses;
    an_absent_entitlement_refuses_cloudkit(None);
    an_empty_array_refuses_cloudkit(Some(array(&[])));
    an_array_of_cloud_documents_refuses_cloudkit(Some(array(&["CloudDocuments"])));
    an_array_of_anonymous_cloudkit_refuses_cloudkit(Some(array(&["CloudKit-Anonymous"])));
    a_profiles_wildcard_string_refuses_cloudkit(Some(string("*")));
    the_service_outside_an_array_refuses_cloudkit(Some(string("CloudKit")));
}

/// Set in the child process
/// `a_program_without_the_entitlement_is_refused_and_keeps_running` runs, which
/// makes each call that reaches `CKContainer`.
const UNENTITLED: &str = "COVEN_CLOUDKIT_TEST_UNENTITLED";

/// A test binary has no entitlement. CloudKit would end the child at its first
/// call of `CKContainer`.
#[tokio::test]
async fn a_program_without_the_entitlement_is_refused_and_keeps_running() {
    const CONTAINER: &str = "iCloud.test.coven.made-up";
    if std::env::var_os(UNENTITLED).is_some() {
        let store = crate::test_utils::STORE_ID;
        assert_refused(prepare(CONTAINER, store).await.unwrap_err());
        let location = StorageConfig::CloudKit {
            container: CONTAINER.to_owned(),
            owner: "owner".to_owned(),
            zone: format!("coven-{store}"),
        };
        assert_refused(CloudKitStorage::new(location, Arc::new(UuidIds)).await.err().unwrap());
        assert!(watch_account(CONTAINER, Arc::new(LoggedBugs)).is_none());
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "providers::cloudkit::entitlement::tests::\
             a_program_without_the_entitlement_is_refused_and_keeps_running",
        ])
        .env(UNENTITLED, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{:?}\n{stdout}", output.status);
    assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}");
}

fn assert_refused(error: StorageError) {
    assert_eq!(error.failure(), StorageFailure::InvalidConfiguration);
    assert!(error.to_string().contains(SERVICES), "{error}");
}

fn string(value: &str) -> CFRetained<CFType> {
    CFString::from_str(value).into()
}

fn array(values: &[&str]) -> CFRetained<CFType> {
    let values: Vec<_> = values.iter().map(|value| CFString::from_str(value)).collect();
    let array = CFArray::from_retained_objects(&values);
    // SAFETY: An array is a `CFType`.
    unsafe { CFRetained::cast_unchecked(array) }
}
