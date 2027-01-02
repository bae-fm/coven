use super::*;
use coven_database::test_utils::BUILD;
use coven_database::{DownloadId, WriteCutoff};
use coven_foundation::files::OriginalProblem;
use coven_merge::slot;
use coven_storage::{ComputerStop, ComputerStopKind, OAuthAccess, RetainedAccessReason};
use std::num::NonZeroU64;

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
        (PendingReason::UpdateRequired(update.clone()), Retry::AfterUpdate, false, true),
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
        (storage(StorageFailure::CatchUpRequired), Retry::Automatic),
        (storage(StorageFailure::Bug), Retry::Automatic),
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
            OperationKind::SchemaChange,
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

/// An upload and a download retry by themselves what clears by itself. A download
/// waits for the app over a full disk, which trying again can't free, and over a
/// folder that refuses it (§17.8).
#[test]
fn a_download_retries_what_an_upload_does_except_over_its_disk() {
    let (device, object) = (DeviceId(1), ObjectId(uuid::Uuid::from_u128(1)));
    let upload = PendingSubject::Upload { device, object };
    let download = PendingSubject::Download { id: DownloadId(1) };
    let storage =
        |failure| PendingReason::Storage { provider: CloudProvider::S3, failure, answered: false };
    for (reason, uploads, downloads) in [
        (storage(StorageFailure::Network), Retry::Automatic, Retry::Automatic),
        (storage(StorageFailure::RateLimited), Retry::Automatic, Retry::Automatic),
        (storage(StorageFailure::Corrupted), Retry::Automatic, Retry::Automatic),
        (storage(StorageFailure::File), Retry::Automatic, Retry::Automatic),
        (storage(StorageFailure::Authentication), Retry::AppAction, Retry::AppAction),
        (storage(StorageFailure::Protocol), Retry::Never, Retry::Never),
        (PendingReason::Failed(LocalFailure::DiskFull), Retry::Automatic, Retry::AppAction),
        (PendingReason::Failed(LocalFailure::DiskDenied), Retry::Automatic, Retry::AppAction),
        (PendingReason::Failed(LocalFailure::FileTooLarge), Retry::Automatic, Retry::AppAction),
        (PendingReason::Failed(LocalFailure::DiskOther), Retry::Automatic, Retry::Automatic),
        (PendingReason::Waits(Prerequisite::SequenceCatchUp), Retry::Automatic, Retry::Automatic),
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
    }
    let source = PendingReason::FileUnavailable(FileMissingReason::Source(
        crate::FileSourceFailure::Missing,
    ));
    assert_eq!(PendingRecord::new(upload, source).retry(), Retry::Automatic);
}

/// A download waits for an original that the computer keeping the store can't
/// read, whatever is wrong with it (§20.3).
fn a_download_waits_for_an_original(problem: OriginalProblem) {
    let reason = PendingReason::FileUnavailable(FileMissingReason::Original(problem));
    let download = PendingSubject::Download { id: DownloadId(1) };
    assert_eq!(PendingRecord::new(download, reason).retry(), Retry::Automatic);
}

coven_foundation::test_cases! {
    test;
    a_download_waits_for_an_original;
    a_download_waits_for_a_missing_original(OriginalProblem::Missing);
    a_download_waits_for_a_changed_original(OriginalProblem::Changed);
    a_download_waits_for_permission_to_an_original(OriginalProblem::PermissionDenied);
    a_download_waits_for_an_unreadable_original(OriginalProblem::Unreadable);
}

#[test]
fn pending_subjects_keep_their_variant_and_snapshot_order() {
    use coven_foundation::id_source::{CircleId, StoreId};
    use uuid::Uuid;

    let snapshot = |audience, device, number| {
        PendingSubject::SnapshotFile(SnapshotFileId { audience, device: DeviceId(device), number })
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
        PendingSubject::Download { id: DownloadId(1) },
        PendingSubject::Operation { id: OperationId(1), kind: OperationKind::CreateStore },
        PendingSubject::Retention { path: ObjectPath::floor(StoreId(Uuid::from_u128(1))) },
        PendingSubject::Audience(Audience::Store),
        PendingSubject::Connection,
    ];
    let mut subjects: Vec<_> = expected.iter().rev().cloned().collect();
    subjects.sort();
    assert_eq!(subjects, expected);
    let encoded = r#"{"SnapshotFile":["store",2,1]}"#;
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
    // No address of the computer that keeps the store answered.
    assert!(storage(StorageFailure::ComputerNotReached, false).offline());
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
                StorageFailure::ComputerNotReached,
                StorageFailure::ComputerUnavailable,
            ],
        ),
        (
            Retry::AppAction,
            vec![
                StorageFailure::ProviderUnavailable,
                StorageFailure::AccessNotRegistered { required: OAuthAccess::OneDrive },
                StorageFailure::AccessNotGranted { required: OAuthAccess::OneDrive },
                StorageFailure::DropboxAppFolderNotShareable,
                StorageFailure::AnotherStore,
                StorageFailure::Stopped(ComputerStop {
                    kind: ComputerStopKind::DeviceRemoved,
                    slot: NonZeroU64::MIN,
                }),
                StorageFailure::NotAdmitted { ended: false },
                StorageFailure::InviteEnded,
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
        RequiredUpdate::SyncedTable { table: "drafts".into() },
    ] {
        assert_eq!(retry_of(PendingReason::UpdateRequired(update)), Retry::AfterUpdate);
    }
}

/// Only another build of the app declares other tables, at the same schema
/// version or a later one.
#[test]
fn a_table_the_app_does_not_declare_is_checked_again_by_another_build() {
    let record = PendingRecord::new(
        PendingSubject::Connection,
        PendingReason::UpdateRequired(RequiredUpdate::SyncedTable { table: "drafts".into() }),
    );
    assert!(!record.can_retry(BUILD, BUILD, u32::MAX));
    assert!(record.can_retry(BUILD, coven_database::BuildId(2), 1));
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
        PendingReason::FileUnavailable(FileMissingReason::Original(OriginalProblem::Missing)),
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
