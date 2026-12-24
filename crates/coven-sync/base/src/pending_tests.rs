use super::*;
use coven_database::test_utils::BUILD;
use coven_database::WriteCutoff;
use coven_merge::slot;
use coven_storage::{OAuthAccess, RetainedAccessReason};

#[test]
fn cleanup_retains_both_causes_and_obeys_the_unfinished_causes_retry_gate() {
    assert_eq!(
        PendingReason::Rejected(crate::OperationRejection::NotAllowed).retry(),
        Retry::Never
    );
    let update = RequiredUpdate::AppSchema { version: 3 };
    for (cause, retry, before, after) in [
        (
            PendingReason::Storage {
                provider: CloudProvider::S3,
                failure: StorageFailure::Network,
                answered: false,
            },
            Retry::Automatic,
            true,
            true,
        ),
        (PendingReason::Paused, Retry::AppAction, false, false),
        (PendingReason::UpdateRequired(update), Retry::AfterUpdate, false, true),
        (PendingReason::Removed(coven_database::Removal::Device), Retry::Never, false, false),
    ] {
        let error = crate::SyncError::Cleanup {
            operation: Box::new(crate::SyncError::Rejected(crate::OperationRejection::NotAllowed)),
            cleanup: Box::new(crate::SyncError::Pending(Box::new(PendingRecord::new(
                PendingSubject::Connection,
                cause.clone(),
            )))),
        };
        let record = PendingRecord::new(
            PendingSubject::Operation { id: OperationId(1), kind: OperationKind::Invite },
            error.pending_reason(CloudProvider::S3),
        );
        let encoded = serde_json::to_vec(&record).unwrap();
        let reopened: PendingRecord = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(reopened, record);
        assert_eq!(
            reopened.reason,
            PendingReason::Cleanup {
                operation: Box::new(PendingReason::Rejected(crate::OperationRejection::NotAllowed)),
                cleanup: Box::new(cause),
            }
        );
        assert_eq!(reopened.retry(), retry);
        assert_eq!(reopened.can_retry(BUILD, BUILD, 2), before);
        assert_eq!(reopened.can_retry(BUILD, BUILD, 3), after);
    }
}

#[test]
fn conditional_conflicts_retry_without_becoming_throttling() {
    let record = PendingRecord::new(
        PendingSubject::Connection,
        PendingReason::Storage {
            provider: CloudProvider::S3,
            failure: StorageFailure::Conflict,
            answered: true,
        },
    );
    assert_eq!(record.retry(), Retry::Automatic);
}

/// Coven's own operation retries as its failure clears: by itself under
/// backoff, after a person acts, or never (E5).
#[test]
fn operation_failures_retry_as_they_clear_and_only_app_operations_wait_for_it() {
    let record = |subject, reason| PendingRecord::new(subject, reason);
    let operation = |kind| PendingSubject::Operation { id: OperationId(1), kind };
    let storage =
        |failure| PendingReason::Storage { provider: CloudProvider::S3, failure, answered: true };
    for (reason, coven) in [
        (PendingReason::Failed(LocalFailure::DiskOther), Retry::Automatic),
        (PendingReason::Failed(LocalFailure::Database), Retry::Automatic),
        (PendingReason::Failed(LocalFailure::KeyCustody), Retry::Automatic),
        (PendingReason::Failed(LocalFailure::Operation), Retry::Never),
        (storage(StorageFailure::Network), Retry::Automatic),
        (storage(StorageFailure::QuotaExceeded), Retry::Automatic),
        (storage(StorageFailure::File), Retry::Automatic),
        (storage(StorageFailure::Authentication), Retry::AppAction),
        (storage(StorageFailure::PermissionDenied), Retry::AppAction),
        (storage(StorageFailure::Refused), Retry::Never),
        (storage(StorageFailure::Protocol), Retry::Never),
    ] {
        for kind in [
            OperationKind::WriteSnapshot,
            OperationKind::RequiredReload,
            OperationKind::RotateKey,
            OperationKind::RevokeAccess,
        ] {
            assert_eq!(
                record(operation(kind), reason.clone()).retry(),
                coven,
                "{kind:?} {reason:?}"
            );
        }
        let app = match &reason {
            PendingReason::Storage { failure: StorageFailure::Network, .. } => Retry::Automatic,
            _ => Retry::AppAction,
        };
        for kind in [
            OperationKind::AddCircleMember,
            OperationKind::ReloadFromSnapshot,
            OperationKind::SchemaChange,
            OperationKind::Reset,
        ] {
            assert_eq!(record(operation(kind), reason.clone()).retry(), app, "{kind:?} {reason:?}");
        }
    }
    assert_eq!(
        record(
            PendingSubject::Slot(slot(1)),
            PendingReason::Removed(coven_database::Removal::Device)
        )
        .retry(),
        Retry::Never
    );
}

/// No app call asks again for a slot or a pass, so a local failure that
/// clears by itself, such as a locked keychain, retries them under the shared
/// backoff. A lasting one still waits for the app (E5).
#[test]
fn local_failures_retry_slots_and_passes_as_they_clear() {
    for subject in [PendingSubject::Slot(slot(4)), PendingSubject::Connection] {
        for (failure, retry) in [
            (LocalFailure::Database, Retry::Automatic),
            (LocalFailure::DiskFull, Retry::Automatic),
            (LocalFailure::DiskDenied, Retry::Automatic),
            (LocalFailure::DiskOther, Retry::Automatic),
            (LocalFailure::KeyCustody, Retry::Automatic),
            (LocalFailure::Crypto, Retry::AppAction),
            (LocalFailure::Operation, Retry::AppAction),
        ] {
            let record = PendingRecord::new(subject.clone(), PendingReason::Failed(failure));
            assert_eq!(record.retry(), retry, "{record:?}");
            assert_eq!(record.can_retry(BUILD, BUILD, 1), retry == Retry::Automatic);
        }
    }
}

/// An upload retries by itself as its failure clears; a download only on the
/// app's next read or pin, which its call's failure tells it to make (E5).
#[test]
fn uploads_retry_by_themselves_and_downloads_on_the_apps_next_call() {
    let (device, object) = (DeviceId(1), ObjectId(uuid::Uuid::from_u128(1)));
    let upload = PendingSubject::Upload { device, object };
    let download = PendingSubject::Download { device, object };
    let storage =
        |failure| PendingReason::Storage { provider: CloudProvider::S3, failure, answered: false };
    for (reason, uploads, downloads) in [
        (storage(StorageFailure::Network), Retry::Automatic, Retry::AppAction),
        (storage(StorageFailure::QuotaExceeded), Retry::Automatic, Retry::AppAction),
        (storage(StorageFailure::File), Retry::Automatic, Retry::AppAction),
        (storage(StorageFailure::Authentication), Retry::AppAction, Retry::AppAction),
        (storage(StorageFailure::Protocol), Retry::Never, Retry::Never),
        (PendingReason::Failed(LocalFailure::DiskOther), Retry::Automatic, Retry::AppAction),
        (PendingReason::Waits(Prerequisite::SequenceCatchUp), Retry::Automatic, Retry::AppAction),
        (PendingReason::Waits(Prerequisite::Floor), Retry::Automatic, Retry::AppAction),
        (PendingReason::NoStorage, Retry::AppAction, Retry::AppAction),
        (
            PendingReason::FileUnavailable(FileMissingReason::Lost),
            Retry::AppAction,
            Retry::AppAction,
        ),
        (
            PendingReason::Refused(crate::Refusal::ContentHash),
            Retry::AfterUpdate,
            Retry::AfterUpdate,
        ),
    ] {
        let uploaded = PendingRecord::new(upload.clone(), reason.clone());
        let downloaded = PendingRecord::new(download.clone(), reason);
        assert_eq!(uploaded.retry(), uploads, "{uploaded:?}");
        assert_eq!(downloaded.retry(), downloads, "{downloaded:?}");
        assert!(!downloaded.can_retry(BUILD, BUILD, 1));
    }
    let source = PendingReason::FileUnavailable(FileMissingReason::Source(
        crate::FileSourceFailure::Missing,
    ));
    assert_eq!(PendingRecord::new(upload, source).retry(), Retry::Automatic);
}

#[test]
fn pending_subjects_keep_their_variant_and_snapshot_order() {
    use coven_foundation::id_source::{CircleId, StoreId};
    use uuid::Uuid;

    let snapshot = |audience, device, number| {
        PendingSubject::Snapshot(SnapshotId { audience, device: DeviceId(device), number })
    };
    let expected = vec![
        PendingSubject::Write(WriteId { device: DeviceId(9), number: 9 }),
        PendingSubject::Slot(slot(1)),
        PendingSubject::KeyCopy {
            audience: Audience::Store,
            key: KeyId(Uuid::from_u128(1)),
            member: MemberId(Uuid::from_u128(1)),
            sealing: coven_crypto::SealingKey::from_bytes([1; 32]),
        },
        snapshot(Audience::Store, 1, 1),
        snapshot(Audience::Store, 1, 2),
        snapshot(Audience::Store, 2, 1),
        snapshot(Audience::Circle(CircleId(Uuid::from_u128(1))), 1, 9),
        snapshot(Audience::Circle(CircleId(Uuid::from_u128(2))), 1, 1),
        PendingSubject::Upload { device: DeviceId(1), object: ObjectId(Uuid::from_u128(1)) },
        PendingSubject::Download { device: DeviceId(1), object: ObjectId(Uuid::from_u128(1)) },
        PendingSubject::Operation { id: OperationId(1), kind: OperationKind::CreateStore },
        PendingSubject::Retention { path: ObjectPath::floor(StoreId(Uuid::from_u128(1))) },
        PendingSubject::Audience(Audience::Store),
        PendingSubject::Connection,
    ];
    let mut subjects: Vec<_> = expected.iter().rev().cloned().collect();
    subjects.sort();
    assert_eq!(subjects, expected);
    let encoded = r#"{"Snapshot":["store",2,1]}"#;
    assert_eq!(serde_json::to_string(&subjects[5]).unwrap(), encoded);
    assert_eq!(serde_json::from_str::<PendingSubject>(encoded).unwrap(), subjects[5]);
}

/// Only a network failure no provider answered is offline (E5); its wait is
/// the one a network report ends (§6.7).
#[test]
fn only_an_unanswered_network_failure_is_offline() {
    let storage = |failure, answered| PendingReason::Storage {
        provider: CloudProvider::S3,
        failure,
        answered,
    };
    assert!(storage(StorageFailure::Network, false).offline());
    // A server's error response is an answer.
    assert!(!storage(StorageFailure::Network, true).offline());
    assert!(!storage(StorageFailure::RateLimited, true).offline());
    assert!(!storage(StorageFailure::File, false).offline());
    assert!(!PendingReason::Failed(LocalFailure::DiskOther).offline());
}

fn retry_of(reason: PendingReason) -> Retry {
    PendingRecord::new(PendingSubject::Connection, reason).retry()
}

#[test]
fn missing_prerequisites_retry_automatically() {
    let path = ObjectPath::floor(coven_storage::test_utils::STORE_ID);
    for prerequisite in
        [Prerequisite::SequenceCatchUp, Prerequisite::Reload(Audience::Store), Prerequisite::Floor]
    {
        assert_eq!(retry_of(PendingReason::Waits(prerequisite)), Retry::Automatic);
    }
    for reason in [
        PendingReason::Missing { path },
        PendingReason::KeyUnavailable {
            audience: Audience::Store,
            key: KeyId(uuid::Uuid::from_u128(1)),
            holders: None,
        },
        PendingReason::ProviderPending {
            action: ProviderAccessAction::Grant,
            account: "member@example.org".into(),
        },
        PendingReason::ProviderPending {
            action: ProviderAccessAction::Revoke,
            account: "member@example.org".into(),
        },
        PendingReason::AccountInUse { account: "shared@example.org".into() },
    ] {
        assert_eq!(retry_of(reason.clone()), Retry::Automatic, "{reason:?}");
    }
}

#[test]
fn storage_pending_retry_distinguishes_transient_failures_from_app_actions() {
    for (expected, failures) in [
        (
            Retry::Automatic,
            vec![
                StorageFailure::Network,
                StorageFailure::Conflict,
                StorageFailure::RateLimited,
                StorageFailure::NotFound,
                StorageFailure::SessionExpired,
                StorageFailure::Corrupted,
                StorageFailure::CatchUpRequired,
                StorageFailure::QuotaExceeded,
                StorageFailure::File,
                StorageFailure::Bug,
            ],
        ),
        (
            Retry::AppAction,
            vec![
                StorageFailure::ProviderUnavailable,
                StorageFailure::AccessNotRegistered { required: OAuthAccess::OneDrive },
                StorageFailure::AccessNotGranted { required: OAuthAccess::OneDrive },
                StorageFailure::DropboxAppFolderNotShareable,
                StorageFailure::Authentication,
                StorageFailure::PermissionDenied,
                StorageFailure::AlreadyExists,
                StorageFailure::ContainerNotFound,
                StorageFailure::RegionMismatch,
                StorageFailure::InvalidConfiguration,
                StorageFailure::Refused,
                StorageFailure::Protocol,
                StorageFailure::InvalidPath,
                StorageFailure::InvalidRange,
                StorageFailure::NotStoreOwner,
                StorageFailure::InviteeIsStoreOwner,
                StorageFailure::AccountIdUnavailable,
                StorageFailure::InvitationMismatch,
                StorageFailure::SessionMismatch,
                StorageFailure::InvalidPart,
                StorageFailure::SingleRequestTooLarge { size: 2, limit: 1 },
                StorageFailure::Encoding,
                StorageFailure::MemberKeysMissing,
            ],
        ),
    ] {
        for failure in failures {
            assert_eq!(
                retry_of(PendingReason::Storage {
                    provider: CloudProvider::S3,
                    failure,
                    answered: true,
                }),
                expected,
                "{failure:?}"
            );
        }
    }
}

/// An operation the app started returns its failure to the app's call, so
/// the app calls again, even for a failure that clears by itself.
fn assert_an_app_operation_waits(failure: StorageFailure) {
    let subject =
        PendingSubject::Operation { id: OperationId(3), kind: OperationKind::CreateCircle };
    let record = PendingRecord::new(
        subject,
        PendingReason::Storage { provider: CloudProvider::S3, failure, answered: true },
    );
    assert_eq!(record.retry(), Retry::AppAction, "{failure:?}");
}

#[test]
fn an_app_operation_waits_for_the_app_after_full_storage() {
    assert_an_app_operation_waits(StorageFailure::QuotaExceeded);
}

#[test]
fn an_app_operation_waits_for_the_app_after_a_file_failure() {
    assert_an_app_operation_waits(StorageFailure::File);
}

#[test]
fn an_app_operation_waits_for_the_app_after_a_catch_up() {
    assert_an_app_operation_waits(StorageFailure::CatchUpRequired);
}

#[test]
fn an_app_operation_waits_for_the_app_after_a_storage_bug() {
    assert_an_app_operation_waits(StorageFailure::Bug);
}

#[test]
fn immutable_refusals_and_required_versions_wait_for_an_update() {
    for refusal in [
        Refusal::Decryption { cause: None },
        Refusal::Signature { cause: None },
        Refusal::Parse { cause: None },
        Refusal::InvalidWrite { cause: None },
        Refusal::NotAuthorized,
        Refusal::InvalidCausality { cause: None },
        Refusal::WrongIdentity { cause: None },
        Refusal::ContentHash,
    ] {
        assert_eq!(retry_of(PendingReason::Refused(refusal)), Retry::AfterUpdate);
    }
    for update in [
        RequiredUpdate::AppSchema { version: u32::MAX },
        RequiredUpdate::CovenFormat { version: u16::MAX },
    ] {
        assert_eq!(retry_of(PendingReason::UpdateRequired(update)), Retry::AfterUpdate);
    }
}

#[test]
fn access_and_lasting_local_failures_require_app_action() {
    for reason in [
        PendingReason::NoStorage,
        PendingReason::AccessRemains {
            account: "member@example.org".into(),
            shares: vec![RetainedAccess {
                provider_id: "parent-folder".into(),
                reason: RetainedAccessReason::Inherited,
            }],
        },
        PendingReason::FileUnavailable(FileMissingReason::Lost),
        PendingReason::FileUnavailable(FileMissingReason::Source(FileSourceFailure::Missing)),
        PendingReason::FileUnavailable(FileMissingReason::Source(FileSourceFailure::Changed)),
        PendingReason::FileUnavailable(FileMissingReason::Source(FileSourceFailure::Integrity)),
        PendingReason::Failed(LocalFailure::Crypto),
        PendingReason::Failed(LocalFailure::Operation),
        PendingReason::Paused,
    ] {
        assert_eq!(retry_of(reason.clone()), Retry::AppAction, "{reason:?}");
    }
    // A pass that fails on a local failure that clears by itself, such as a
    // locked keychain, retries on its own: no app call asks for it again.
    for failure in [
        LocalFailure::Database,
        LocalFailure::DiskFull,
        LocalFailure::DiskDenied,
        LocalFailure::DiskOther,
        LocalFailure::KeyCustody,
    ] {
        assert_eq!(retry_of(PendingReason::Failed(failure)), Retry::Automatic);
    }
    assert_eq!(retry_of(PendingReason::Removed(coven_database::Removal::Device)), Retry::Never);
    // This installation never sends again with a retired pair; restoring
    // with the current keys is a new installation (§13.1).
    let member = MemberId(uuid::Uuid::from_u128(3));
    assert_eq!(retry_of(PendingReason::MemberKeysReplaced { member, by: None }), Retry::Never);
}

#[test]
fn cut_off_writes_are_final_and_rejected_operations_wait_for_the_app() {
    for cause in
        [WriteCutoff::DeviceRemoved, WriteCutoff::MemberRemoved, WriteCutoff::MemberKeysReplaced]
    {
        let record = PendingRecord::new(
            PendingSubject::Slot(slot(7)),
            PendingReason::WritesRefused { cutoff: slot(5), cause },
        );
        assert_eq!(record.retry(), Retry::Never, "{record:?}");
    }
    // A refused administrative operation records its local category; an
    // app's operation waits for the app, coven's own never clears.
    for (kind, expected) in
        [(OperationKind::CreateCircle, Retry::AppAction), (OperationKind::RotateKey, Retry::Never)]
    {
        let record = PendingRecord::new(
            PendingSubject::Operation { id: OperationId(3), kind },
            PendingReason::Failed(LocalFailure::Operation),
        );
        assert_eq!(record.retry(), expected, "{record:?}");
    }
}
