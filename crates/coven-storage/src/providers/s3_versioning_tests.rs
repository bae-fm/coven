use super::versioning::*;
use super::*;
use crate::providers::tests::{query, response, TestServer};
use axum::{
    http::{HeaderMap, Method, Uri},
    Router,
};

async fn a_versioning_state_is_read(
    signing: S3Signing,
    status: &'static str,
    expected: S3BucketVersioning,
) {
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap| async move {
            assert_eq!(method, Method::GET);
            assert_eq!(uri.path(), "/bucket/");
            assert!(query(&uri).contains_key("versioning"));
            assert_eq!(
                headers["authorization"].to_str().unwrap().starts_with("GOOG4-HMAC-SHA256"),
                signing == S3Signing::GoogleHmac
            );
            response(200, format!("<VersioningConfiguration>{status}</VersioningConfiguration>"))
        },
    ))
    .await;
    let s = profile_provider(&server.url, S3Settings { signing, ..profile::PLAIN });
    assert_eq!(s.provider().bucket_versioning().await.unwrap(), expected);
}

coven_foundation::test_cases! {
    tokio::test;
    a_versioning_state_is_read;
    disabled_versioning_is_read_with_sigv4(S3Signing::AwsSigV4, "", S3BucketVersioning::Disabled);
    enabled_versioning_is_read_with_sigv4(
        S3Signing::AwsSigV4,
        "<Status>Enabled</Status>",
        S3BucketVersioning::Enabled
    );
    suspended_versioning_is_read_with_sigv4(
        S3Signing::AwsSigV4,
        "<Status>Suspended</Status>",
        S3BucketVersioning::Suspended
    );
    disabled_versioning_is_read_with_googles_hmac(
        S3Signing::GoogleHmac,
        "",
        S3BucketVersioning::Disabled
    );
    enabled_versioning_is_read_with_googles_hmac(
        S3Signing::GoogleHmac,
        "<Status>Enabled</Status>",
        S3BucketVersioning::Enabled
    );
    suspended_versioning_is_read_with_googles_hmac(
        S3Signing::GoogleHmac,
        "<Status>Suspended</Status>",
        S3BucketVersioning::Suspended
    );
}

async fn an_unread_versioning_state_never_means_disabled(
    status: u16,
    body: &'static str,
    failure: StorageFailure,
) {
    let server =
        TestServer::new(Router::new().fallback(move || async move { response(status, body) }))
            .await;
    let s = profile_provider(&server.url, profile::PLAIN);
    let error = s.provider().bucket_versioning().await.unwrap_err();
    assert_eq!(error.failure(), failure);
    if failure == StorageFailure::Protocol {
        assert!(!unknown(&error), "malformed replies fail detection");
    }
}

coven_foundation::test_cases! {
    tokio::test;
    an_unread_versioning_state_never_means_disabled;
    a_denied_versioning_read_never_means_disabled(
        403,
        "<Error><Code>AccessDenied</Code></Error>",
        StorageFailure::PermissionDenied
    );
    an_unavailable_versioning_read_never_means_disabled(
        503,
        "<Error><Code>ServiceUnavailable</Code></Error>",
        StorageFailure::Network
    );
    an_unknown_versioning_state_never_means_disabled(
        200,
        "<VersioningConfiguration><Status>FutureState</Status></VersioningConfiguration>",
        StorageFailure::Protocol
    );
    a_malformed_versioning_reply_never_means_disabled(200, "malformed", StorageFailure::Protocol);
    a_malformed_unimplemented_versioning_reply_never_means_disabled(
        501,
        "malformed",
        StorageFailure::Protocol
    );
}

#[tokio::test]
async fn only_a_hosted_r2_refusal_establishes_that_versioning_is_unavailable() {
    for (status, body, failure) in [
        (403, "<Error><Code>AccessDenied</Code></Error>", StorageFailure::PermissionDenied),
        (501, "<Error><Code>NotImplemented</Code></Error>", StorageFailure::Network),
        (501, "malformed", StorageFailure::Protocol),
    ] {
        let server =
            TestServer::new(Router::new().fallback(move || async move { response(status, body) }))
                .await;
        for endpoint in [server.url.as_str(), "https://account.r2.cloudflarestorage.com"] {
            let mut connection = profile_provider(
                &server.url,
                profile::CataloguedProfile::named(S3ProfileName::R2).settings,
            );
            let storage = Arc::get_mut(connection.provider_mut()).unwrap();
            if let StorageConfig::S3 { endpoint: recorded, profile, .. } = &mut storage.config {
                *recorded = Some(endpoint.parse().unwrap());
                *profile = Some(S3Profile::Named(S3ProfileName::R2));
            }
            let result = storage.bucket_versioning().await;
            if endpoint == server.url || failure == StorageFailure::Protocol {
                assert_eq!(result.unwrap_err().failure(), failure);
            } else {
                assert_eq!(result.unwrap(), S3BucketVersioning::Unavailable);
            }
        }
    }
}

#[test]
fn uncertified_profiles_refuse_enabled_suspended_and_unknown_buckets() {
    let endpoint = "http://localhost:9000".parse().unwrap();
    let profiles = profile::PROFILES
        .iter()
        .filter(|entry| entry.versioned_buckets == profile::Certification::Uncertified)
        .map(|entry| Some(S3Profile::Named(entry.name)))
        .chain([None, Some(S3Profile::Custom(profile::PLAIN))]);
    for selected in profiles {
        for state in [S3BucketVersioning::Enabled, S3BucketVersioning::Suspended] {
            assert!(
                matches!(check(Some(&endpoint), selected.as_ref(), &Ok(state)), Err(StorageCheckError::S3VersioningUnsupported { state: observed }) if observed == state)
            );
        }
        let cause = Arc::new(
            StorageFailure::PermissionDenied.with_source("member lacks bucket metadata permission"),
        );
        match check(Some(&endpoint), selected.as_ref(), &Err(cause.clone())).unwrap_err() {
            StorageCheckError::S3VersioningUnknown { source } => {
                assert!(Arc::ptr_eq(&source, &cause))
            }
            other => panic!("{other}"),
        }
        check(Some(&endpoint), selected.as_ref(), &Ok(S3BucketVersioning::Disabled)).unwrap();
    }
}

#[test]
fn versioned_certification_admits_enabled_suspended_and_unknown_buckets() {
    let endpoint = "http://localhost:9000".parse().unwrap();
    let certified: Vec<_> = profile::PROFILES
        .iter()
        .filter(|entry| matches!(entry.versioned_buckets, profile::Certification::Passed { .. }))
        .collect();
    assert!(!certified.is_empty());
    for entry in certified {
        let selected = Some(S3Profile::Named(entry.name));
        for state in [
            S3BucketVersioning::Disabled,
            S3BucketVersioning::Enabled,
            S3BucketVersioning::Suspended,
        ] {
            check(Some(&endpoint), selected.as_ref(), &Ok(state)).unwrap();
        }
        let cause = Arc::new(StorageFailure::PermissionDenied.with_source("no bucket metadata"));
        check(Some(&endpoint), selected.as_ref(), &Err(cause)).unwrap();
        // Settings equal to the certified entry's never inherit its certificate.
        assert!(matches!(
            check(
                Some(&endpoint),
                Some(&S3Profile::Custom(entry.settings)),
                &Ok(S3BucketVersioning::Enabled)
            ),
            Err(StorageCheckError::S3VersioningUnsupported { .. })
        ));
    }
}
