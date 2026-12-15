use super::*;

/// An installation whose custody holds no member keys can't unlock or sync,
/// and says so the one way: `StorageFailure::MemberKeysMissing` (E5).
#[tokio::test]
async fn a_device_without_member_keys_reports_member_keys_missing() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    ana.sequence.history.member.forget().unwrap();
    let missing = |result: Result<(), SyncError>| {
        matches!(
            &result,
            Err(SyncError::Storage(error))
                if error.failure() == coven_storage::StorageFailure::MemberKeysMissing
        )
    };
    assert!(missing(ana.sequence.unlock().await));
    assert!(missing(ana.sequence.pass().await.map(drop)));
    ana.database().close().await.unwrap();
}
