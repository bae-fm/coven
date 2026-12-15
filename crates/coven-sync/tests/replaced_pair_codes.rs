//! A replacement of a member's pair is unfinished until the restore code
//! naming the new pair commits, and a background pass finishes it (§11.5,
//! §12.3).

#![cfg(feature = "test-utils")]
use coven_crypto::custody::Keychain;
use coven_crypto::SecretBytes;
use coven_sync::test_support::group::{insert, Device, Group};
use coven_sync::{LastPass, RestoreCodes, SyncError, SyncLoop};

async fn run_background(ana: &Device, owner: RestoreCodes) {
    let mut last = LastPass::follow(ana.database());
    let control = SyncLoop::new(ana.sync.clone(), owner);
    control.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    control.close().await.unwrap();
}

// §11.5 and E9: identity installation is unfinished until code custody commits.
#[tokio::test]
async fn a_failed_code_refresh_keeps_the_replacement_paused_and_resumes_after_reopening() {
    let group = Group::new();
    let mut ana = group.device(1).await;
    group.create(&ana).await;
    let keychain = Keychain::in_memory("replacement-code").unwrap();
    let (owner, store) = ana.restore_codes(keychain.clone());
    let old = owner.restore_code().await.unwrap();
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    keychain.fail_operations_after(&[0]);
    let result = owner.replace_member_keys(ana.sync.keys().clone()).await;
    assert!(matches!(result, Err(SyncError::SecureStorage(_))), "{result:?}");
    let current = ana.member_identity();
    assert_ne!(current.keys().public_keys(), ana.identity.keys().public_keys());
    let operation = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "member-keys")
        .expect("refresh remains in the self-replacement journal")
        .id;
    assert!(matches!(
        ana.database()
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('held','until the code commits')", [])?;
                Ok(())
            })
            .await,
        Err(coven_database::DbError::MemberKeysChanging)
    ));
    assert_eq!(store.restore_code().unwrap().unwrap().as_bytes(), b"old code");
    owner.close().await;
    ana.identity = current;
    let ana = group.reopen(ana).await;
    let (owner, store) = ana.restore_codes(keychain);
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    // Custody failures on app operations wait for the app's retry (E6).
    ana.retry_pending_operation(operation).await.unwrap();
    run_background(&ana, owner.clone()).await;
    let code = coven_format::codes::KeychainRestoreCode::from_bytes(
        store.restore_code().unwrap().unwrap().as_bytes(),
    )
    .unwrap()
    .code;
    assert_eq!(code.member_keys.public_keys(), ana.identity.keys().public_keys());
    assert_ne!(owner.restore_code().await.unwrap(), old);
    assert!(ana.database().operations().await.unwrap().is_empty());
    insert(ana.database(), "after", "code committed").await;
    owner.close().await;
    ana.database().close().await.unwrap();
}

// §11.5: completing a binding in a background pass also commits its restore code.
#[tokio::test]
async fn a_background_replacement_refreshes_the_code_before_releasing_writes() {
    let group = Group::new();
    let mut ana = group.device(1).await;
    group.create(&ana).await;
    let keychain = Keychain::in_memory("background-replacement-code").unwrap();
    let (owner, store) = ana.restore_codes(keychain.clone());
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(
        owner.replace_member_keys(ana.sync.keys().clone()).await,
        Err(SyncError::Storage(_))
    ));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    owner.close().await;
    ana.identity = ana.member_identity();
    let ana = group.reopen(ana).await;
    let (owner, store) = ana.restore_codes(keychain);
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    run_background(&ana, owner.clone()).await;
    let code = coven_format::codes::KeychainRestoreCode::from_bytes(
        store.restore_code().unwrap().unwrap().as_bytes(),
    )
    .unwrap()
    .code;
    assert_eq!(code.member_keys.public_keys(), ana.member_identity().keys().public_keys());
    assert!(ana.database().operations().await.unwrap().is_empty());
    insert(ana.database(), "after", "code committed in background").await;
    owner.close().await;
    ana.database().close().await.unwrap();
}
