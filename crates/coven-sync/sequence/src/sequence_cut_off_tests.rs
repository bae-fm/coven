use crate::test_support::keys::KeysGroup;
use coven_format::admin::StoreChange;
use coven_sync_base::{CutOffRefusal, SyncError};

/// §20.9: on S3 nothing is shared with an account, so there is nothing to
/// take back.
#[tokio::test]
async fn confirming_is_refused_on_s3() {
    let group = KeysGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ana.keys
        .operations
        .administer(StoreChange::RemoveDevice { device: ben.keys.history.device })
        .await
        .unwrap();
    assert!(matches!(
        ana.keys.confirm_device_cut_off(ben.keys.history.device).await,
        Err(SyncError::CutOffRefused(CutOffRefusal::NoAccountShared))
    ));
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
