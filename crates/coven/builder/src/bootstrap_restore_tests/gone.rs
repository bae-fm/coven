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

/// Age Household's history until retention has written a floor past every
/// slot written so far.
pub(super) async fn age_into_a_floor(owner: &Owner) {
    for _ in 0..3 {
        owner.clock.set(owner.clock.now() + PAST_GRACE);
        owner.sync().await;
    }
}

/// As above, with Household's history aged into a floor written past the
/// replacement before Ana resumes. The floor's copies name her new pair
/// alone, so the resume opens no store key and reads no history.
#[tokio::test]
async fn a_waiting_registration_ends_past_a_floor_written_after_its_keys_were_replaced() {
    let owner = Owner::new(CloudProvider::S3, false).await;
    let (install, path) = waiting_registration(&owner).await;
    owner.handle.replace_member_keys().await.unwrap();
    age_into_a_floor(&owner).await;
    assert!(
        owner.storage.status(&path).await.unwrap().is_none(),
        "retention moved the floor past the replacement"
    );
    ended_by_new_keys(&install, &owner, resume(&install, &owner).await).await;
    owner.close().await;
}

/// Carol joins Ana's store on her phone, which then closes: her member id and
/// the restore code the phone shows.
async fn carol_joins(owner: &Owner, invite: &Invite) -> (MemberId, String) {
    let joined = Installation::new();
    let (_, cancel) = watch::channel(false);
    let control = JoinControl::new();
    let joining = joined.run(
        owner,
        Installation::join_request(invite, &control),
        owner.recipient(),
        &cancel,
        |_| {},
    );
    let (result, carol) = owner.join_and_approve(joining, &control, |_| async {}).await;
    let phone = result.unwrap().unwrap();
    let code = phone.restore_code().await.unwrap().to_string();
    phone.close().await.unwrap();
    owner.sync().await;
    (carol, code)
}

/// Carol restores on a new phone from `code`, with the S3 key her invite made.
async fn carol_restores(
    builder: CovenBuilder,
    code: &str,
    cancel: &watch::Receiver<bool>,
) -> Result<CovenHandle, BootstrapError> {
    let credentials = S3Credentials {
        access_key_id: "invited-key".into(),
        secret_access_key: SecretText::new("invited-secret".into()),
    };
    restore_from_code(builder, code, Some(credentials), "Carol’s new phone", |_| {}, cancel).await
}

/// Ana replaces Carol's keys, and the provider refuses the rotation of the
/// store key that follows, so Carol's old pair still opens what her new one
/// does. A restore from Carol's current code leaves its registration waiting,
/// and she retries with her old code. That call fails with
/// `MemberKeysReplaced` before it records its code: the restore keeps the
/// current one, and resuming finishes it (§13.1).
#[tokio::test]
async fn a_recorded_restore_keeps_its_code_when_retried_before_the_key_rotates() {
    let (owner, invite) = Owner::inviting(CloudProvider::S3).await;
    let (carol, stale) = carol_joins(&owner, &invite).await;
    // The replacement claims a slot for its key copy and one for its entry
    // (§12.3). Ana's pass sends the rotation for the slot after them, and the
    // restore sends its registration for that slot too.
    let slot = std::num::NonZeroU64::new(owner.applied().await + 3).unwrap();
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
    let pair = coven_crypto::MemberKeys::generate().unwrap();
    let replaced = owner.handle.replace_member_keys_for(&carol, pair.public_keys()).await.unwrap();
    let replaced = crate::tests::landed(&owner.handle, replaced).await;
    assert_eq!(replaced.get() + 1, slot.get(), "the rotation follows the replacement");
    crate::tests::last_pass(&owner.handle, |last| {
        matches!(last, Some(LastPass::Failed { failure: StatusFailure::Operation(record), .. })
            if matches!(record.subject, PendingSubject::Operation { kind: OperationKind::RotateKey, .. }))
    })
    .await;
    let old = coven_sync::read_restore_code(&stale).unwrap();
    let current = coven_format::codes::RestoreCode { member_keys: pair, ..old }.to_text().unwrap();
    let install = Installation::new();
    let (_, cancel) = watch::channel(false);
    let builder = install.authenticated_builder(&owner, owner.storage.clone()).await;
    let ended = carol_restores(builder, current.as_str(), &cancel).await;
    assert!(matches!(ended, Err(BootstrapError::Sync(SyncError::Storage(_)))), "{ended:?}");
    owner.storage.set_faults(Faults::none()).await;
    let builder = install.authenticated_builder(&owner, owner.storage.clone()).await;
    let retried = carol_restores(builder, &stale, &cancel).await;
    assert!(
        matches!(&retried, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { member, .. })) if *member == carol),
        "{retried:?}"
    );
    let handle = resume(&install, &owner).await.unwrap();
    assert_eq!(handle.restore_code().await.unwrap().as_str(), current.as_str());
    handle.close().await.unwrap();
    owner.close().await;
}

/// Carol's new phone sends its registration and the call fails, so it waits.
/// Ana then removes Carol, and the store key rotates: the resume stops as it
/// loads Household, fails with `Removed` and leaves nothing behind.
#[tokio::test]
async fn a_waiting_registration_ends_once_its_member_is_removed() {
    let (owner, invite) = Owner::inviting(CloudProvider::S3).await;
    let (carol, code) = carol_joins(&owner, &invite).await;
    let (_, cancel) = watch::channel(false);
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
    let ended = carol_restores(builder, &code, &cancel).await;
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

/// Ana replaces her keys, the store key rotates, and she writes past the
/// rotation. She restores her laptop from her new code, and the call fails
/// with her restore recorded and its registration `landed` or waiting. She
/// retries with her old code, at once or `past_floor`, a floor written after
/// the replacement. That call fails with `MemberKeysReplaced`, naming the
/// device that wrote the replacement the laptop applied (§12.3). It says
/// nothing about the pair the restore recorded: the restore stays listed with
/// that pair, and resuming finishes it (§13.1).
async fn a_recorded_restore_retried_with_a_stale_code_stays(landed: bool, past_floor: bool) {
    let owner = Owner::new(CloudProvider::S3, false).await;
    let stale = owner.code.to_text().unwrap();
    owner.handle.replace_member_keys().await.unwrap();
    owner.sync().await;
    owner
        .handle
        .write(|sql| {
            sql.execute("INSERT INTO notes(id,body) VALUES('rotated',X'01')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    owner.sync().await;
    let current = owner.handle.restore_code().await.unwrap();
    let written_by = Some(crate::tests::replacer(&owner.handle).await);
    let install = Installation::new();
    let (_, cancel) = watch::channel(false);
    let restore = |code: String| {
        let (install, owner, cancel) = (&install, &owner, &cancel);
        async move {
            let builder = install.authenticated_builder(owner, owner.storage.clone()).await;
            let credentials = owner.s3_credentials();
            restore_from_code(builder, &code, credentials, "Ana’s laptop", |_| {}, cancel).await
        }
    };
    let slot = std::num::NonZeroU64::new(owner.applied().await + 1).unwrap();
    let faults = match landed {
        true => Faults { refuse_after_storing: 1, ..Faults::none() },
        false => Faults {
            create_failures: [(
                ObjectPath::slot(owner.directory.id(), slot),
                (StorageFailure::Network, 503),
            )]
            .into(),
            ..Faults::none()
        },
    };
    owner.storage.set_faults(faults).await;
    assert!(restore(current.clone()).await.is_err());
    owner.storage.set_faults(Faults::none()).await;
    if past_floor {
        age_into_a_floor(&owner).await;
    }
    let retried = restore(stale.to_string()).await;
    assert!(
        matches!(&retried, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { by, .. })) if *by == written_by),
        "{retried:?}"
    );
    assert_eq!(listed(&install, &owner).await, [owner.directory.id()]);
    let device = laptop(&install, &owner);
    let handle = resume(&install, &owner).await.unwrap();
    assert_eq!(handle.restore_code().await.unwrap(), current);
    handle.close().await.unwrap();
    assert!(ana_devices(&owner).await.iter().any(|known| known.id == device));
    assert!(listed(&install, &owner).await.is_empty());
    owner.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_recorded_restore_retried_with_a_stale_code_stays;
    a_registered_restore_retried_with_a_stale_code_stays(true, false);
    a_waiting_restore_retried_with_a_stale_code_stays(false, false);
    a_registered_restore_retried_past_a_floor_with_a_stale_code_stays(true, true);
    a_waiting_restore_retried_past_a_floor_with_a_stale_code_stays(false, true);
}

/// Carol's new phone sends its registration and the call fails, the
/// registration `landed` or waiting. Ana then removes Carol, the store key
/// rotates, and retention writes a floor past the removal. No copy of the
/// floor's key names Carol, whom the phone's history names, so resuming fails
/// with `Removed` and leaves nothing behind (§13.1).
async fn a_restore_ends_past_a_floor_written_after_its_member_was_removed(landed: bool) {
    let (owner, invite) = Owner::inviting(CloudProvider::S3).await;
    let (carol, code) = carol_joins(&owner, &invite).await;
    let (_, cancel) = watch::channel(false);
    owner.sync().await;
    let slot = std::num::NonZeroU64::new(owner.applied().await + 1).unwrap();
    let faults = match landed {
        true => Faults { refuse_after_storing: 1, ..Faults::none() },
        false => Faults {
            create_failures: [(
                ObjectPath::slot(owner.directory.id(), slot),
                (StorageFailure::Network, 503),
            )]
            .into(),
            ..Faults::none()
        },
    };
    owner.storage.set_faults(faults).await;
    let install = Installation::new();
    let builder = install.authenticated_builder(&owner, owner.storage.clone()).await;
    let ended = carol_restores(builder, &code, &cancel).await;
    assert!(matches!(ended, Err(BootstrapError::Sync(SyncError::Storage(_)))), "{ended:?}");
    owner.storage.set_faults(Faults::none()).await;
    owner.sync().await;
    let removal = owner.handle.remove_member(&carol).await.unwrap();
    let removal = crate::tests::landed(&owner.handle, removal).await;
    age_into_a_floor(&owner).await;
    let path = ObjectPath::slot(owner.directory.id(), removal.into());
    assert!(
        owner.storage.status(&path).await.unwrap().is_none(),
        "retention moved the floor past the removal"
    );
    let resumed = resume(&install, &owner).await;
    assert!(
        matches!(
            resumed,
            Err(BootstrapError::Sync(SyncError::Removed(coven_database::Removal::Member)))
        ),
        "{resumed:?}"
    );
    assert!(listed(&install, &owner).await.is_empty());
    install.absent(owner.directory.id()).await;
    assert!(!install.root.path().join("stores").join(owner.directory.id().to_string()).exists());
    owner.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_restore_ends_past_a_floor_written_after_its_member_was_removed;
    a_waiting_registration_ends_past_a_floor_written_after_its_member_was_removed(false);
    a_registered_restore_ends_past_a_floor_written_after_its_member_was_removed(true);
}
