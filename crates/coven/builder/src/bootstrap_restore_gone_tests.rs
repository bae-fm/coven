//! A recorded restore whose call learns that its installation is gone for
//! good before its registration lands: its member's keys replaced, or its
//! member removed. The journaled registration can't count, so the restore
//! ends without its store (§13.1).

use super::*;

/// Longer than retention keeps what a floor covers (§5.2).
const PAST_GRACE: std::time::Duration = std::time::Duration::from_secs(31 * 24 * 60 * 60);

/// Ana's phone replaces her member keys while her laptop's registration is
/// on its way, and takes its slot. The laptop will never hold the new pair,
/// so the call fails with `MemberKeysReplaced` and leaves nothing behind, and
/// so does a call the app cancelled meanwhile.
async fn a_registration_that_loses_its_slot_to_new_member_keys_ends(cancelled: bool) {
    let owner = Owner::new(CloudProvider::S3, false).await;
    let install = Installation::new();
    let (stop, cancel) = watch::channel(false);
    let (started, release) = hold_registration(&owner).await;
    let builder = install.authenticated_builder(&owner, owner.storage.clone()).await;
    let replacing = async {
        started.await.unwrap();
        owner.handle.replace_member_keys().await.unwrap();
        stop.send_replace(cancelled);
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::time::timeout(HANG_GUARD, async {
        tokio::join!(restoring(&owner, builder, &cancel), replacing)
    })
    .await
    .unwrap();
    ended_by_new_keys(&install, &owner, result).await;
    owner.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_registration_that_loses_its_slot_to_new_member_keys_ends;
    a_restore_whose_registration_loses_its_slot_to_new_member_keys_ends(false);
    a_cancelled_restore_whose_registration_loses_its_slot_to_new_member_keys_ends(true);
}

/// The provider refuses the laptop's credentials as it sends its
/// registration, which waits for the app to call again: its installation, and
/// the path of the slot it was sent for.
async fn waiting_registration(owner: &Owner) -> (Installation, ObjectPath) {
    let install = Installation::new();
    let (_, cancel) = watch::channel(false);
    let slot = std::num::NonZeroU64::new(owner.applied().await + 1).unwrap();
    let path = ObjectPath::slot(owner.directory.id(), slot);
    owner
        .storage
        .set_faults(Faults {
            create_failures: [(path.clone(), (StorageFailure::Authentication, 403))].into(),
            ..Faults::none()
        })
        .await;
    let builder = install.authenticated_builder(owner, owner.storage.clone()).await;
    assert!(restoring(owner, builder, &cancel).await.is_err());
    owner.storage.set_faults(Faults::none()).await;
    (install, path)
}

/// Ana's phone replaces her member keys while her laptop's registration
/// waits, and takes its slot. Resuming fails with `MemberKeysReplaced`
/// without waiting for the registration.
#[tokio::test]
async fn a_waiting_registration_ends_once_its_member_keys_are_replaced() {
    let owner = Owner::new(CloudProvider::S3, false).await;
    let (install, _) = waiting_registration(&owner).await;
    owner.handle.replace_member_keys().await.unwrap();
    owner.sync().await;
    ended_by_new_keys(&install, &owner, resume(&install, &owner).await).await;
    owner.close().await;
}

/// As above, with Household's history aged into a floor written past the
/// replacement before Ana resumes. The floor's copies name her new pair
/// alone, so the resume opens no store key and reads no history.
#[tokio::test]
async fn a_waiting_registration_ends_past_a_floor_written_after_its_keys_were_replaced() {
    let owner = Owner::new(CloudProvider::S3, false).await;
    let (install, path) = waiting_registration(&owner).await;
    owner.handle.replace_member_keys().await.unwrap();
    for _ in 0..3 {
        owner.clock.set(owner.clock.now() + PAST_GRACE);
        owner.sync().await;
    }
    assert!(
        owner.storage.status(&path).await.unwrap().is_none(),
        "retention moved the floor past the replacement"
    );
    ended_by_new_keys(&install, &owner, resume(&install, &owner).await).await;
    owner.close().await;
}

/// Carol's new phone sends its registration and the call fails, so it waits.
/// Ana then removes Carol, and the store key rotates: the resume stops as it
/// loads Household, fails with `Removed` and leaves nothing behind.
#[tokio::test]
async fn a_waiting_registration_ends_once_its_member_is_removed() {
    let (owner, invite) = Owner::inviting(CloudProvider::S3).await;
    let joined = Installation::new();
    let (_, cancel) = watch::channel(false);
    let control = JoinControl::new();
    let joining = joined.run(
        &owner,
        Installation::join_request(&invite, &control),
        owner.recipient(),
        &cancel,
        |_| {},
    );
    let (result, carol) = owner.join_and_approve(joining, &control, |_| async {}).await;
    let carol_phone = result.unwrap().unwrap();
    let code = carol_phone.restore_code().await.unwrap();
    carol_phone.close().await.unwrap();
    owner.sync().await;
    let slot = std::num::NonZeroU64::new(owner.applied().await + 1).unwrap();
    owner
        .storage
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(owner.directory.id(), slot),
                (StorageFailure::Network, 503),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    let install = Installation::new();
    let builder = install.authenticated_builder(&owner, owner.storage.clone()).await;
    let ended = restore_from_code(
        builder,
        &code,
        Some(S3Credentials {
            access_key_id: "invited-key".into(),
            secret_access_key: SecretText::new("invited-secret".into()),
        }),
        "Carol’s new phone",
        |_| {},
        &cancel,
    )
    .await;
    assert!(matches!(ended, Err(BootstrapError::Sync(SyncError::Storage(_)))), "{ended:?}");
    owner.storage.set_faults(Faults::none()).await;
    crate::tests::landed(&owner.handle, owner.handle.remove_member(&carol).await.unwrap()).await;
    owner.sync().await;
    let resumed = resume(&install, &owner).await;
    assert!(
        matches!(
            resumed,
            Err(BootstrapError::Sync(SyncError::Removed(coven_database::Removal::Member)))
        ),
        "{resumed:?}"
    );
    install.absent(owner.directory.id()).await;
    assert!(!install.root.path().join("stores").join(owner.directory.id().to_string()).exists());
    owner.close().await;
}
