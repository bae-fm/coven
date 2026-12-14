use super::*;

#[test]
fn guided_steps_fill_the_member_policy_for_the_recorded_bucket() {
    let location = StorageConfig::S3 {
        bucket: "household".into(),
        region: "us-east-1".into(),
        endpoint: None,
        profile: None,
    };
    let guided = guided_steps(Some(location)).unwrap();
    assert_eq!(guided.bucket, "household");
    let policy: serde_json::Value = serde_json::from_str(&guided.policy).unwrap();
    assert_eq!(policy["Statement"][0]["Resource"], "arn:aws:s3:::household/*");
}

/// A store with no location, or one on another provider, has no member keys.
#[test]
fn guided_steps_are_only_for_a_recorded_s3_location() {
    assert!(matches!(guided_steps(None), Err(SyncError::NoStorage)));
    let onedrive = StorageConfig::OneDrive {
        account_label: None,
        drive_id: "drive".into(),
        folder_id: "folder".into(),
        folder_label: None,
    };
    let refused = guided_steps(Some(onedrive)).unwrap_err();
    assert!(
        matches!(&refused, SyncError::Storage(error)
            if error.failure() == StorageFailure::InvalidConfiguration),
        "{refused:?}"
    );
}
