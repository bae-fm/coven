//! Provider access stays until the last member using the account is removed
//! (§14.2).
#![cfg(feature = "test-utils")]
use coven_format::admin::{MemberRole, StoreChange};
use coven_storage::Storage as _;
use coven_sync::test_support::group::*;

#[tokio::test]
async fn provider_access_stays_until_the_last_member_using_the_account_is_removed() {
    let group = Group::shared();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.storage.grant_access("shared@example.org").await.unwrap();
    for member in [&ben, &carol] {
        ana.sync
            .operations()
            .administer_admission(admission(
                member,
                MemberRole::Member,
                coven_format::MemberAccess::ProviderAccount("shared@example.org".into()),
                "phone",
            ))
            .await
            .unwrap();
    }
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    assert!(ana
        .database()
        .provider_access("shared@example.org".into())
        .await
        .unwrap()
        .unwrap()
        .request
        .is_none());
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: carol.identity.member() })
        .await
        .unwrap();
    let before =
        ana.database().provider_access("shared@example.org".into()).await.unwrap().unwrap();
    assert!(!before.intended);
    assert!(before.request.is_some());
    ana.sync.pass().await.unwrap();
    let after = ana.database().provider_access("shared@example.org".into()).await.unwrap().unwrap();
    assert_eq!(after.granted, Some(false));
    assert!(after.request.is_none());
    assert_eq!(
        ana.storage
            .request_trace()
            .iter()
            .filter(|request| matches!(
                request,
                coven_storage::test_utils::MemoryRequest::Other("revoke_access")
            ))
            .count(),
        1
    );
    for device in [&ana, &ben, &carol] {
        device.database().close().await.unwrap();
    }
}
