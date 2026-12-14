use super::*;
use coven_database::{types, RowKey};
use coven_foundation::id_source::KeyId;
use coven_merge::slot;
use coven_storage::CloudProvider;
use coven_storage::{
    OAuthAccess, ObjectPath, RetainedAccess, RetainedAccessReason, StorageFailure,
};
use coven_sync::{
    FileMissingReason, FileSourceFailure, LocalFailure, OperationKind, PendingReason,
    PendingRecord, PendingSubject, Prerequisite, ProviderAccessAction, Refusal, RequiredUpdate,
    Retry, WriteCutoff,
};

#[test]
fn row_keys_preserve_column_order_and_sql_storage_classes() {
    use types::Value;
    assert_eq!(RowKey::from("track").values(), &[Value::Text("track".into())]);
    assert_eq!(
        RowKey::from(("album".to_owned(), 7_i64)).values(),
        &[Value::Text("album".into()), Value::Integer(7)]
    );
    let values = vec![
        Value::Blob(vec![0, 255]),
        Value::Integer(i64::MIN),
        Value::Real(1.5),
        Value::Text("track\0title".into()),
        Value::Null,
    ];
    assert_eq!(RowKey::from(values.clone()).values(), values.as_slice());
    assert!(RowKey::from(Vec::<Value>::new()).values().is_empty());
}

fn retry(reason: PendingReason) -> Retry {
    PendingRecord::new(PendingSubject::Connection, reason).retry()
}

#[test]
fn missing_prerequisites_retry_automatically() {
    let path = ObjectPath::floor(coven_storage::test_utils::STORE_ID);
    for prerequisite in
        [Prerequisite::SequenceCatchUp, Prerequisite::Reload(Audience::Store), Prerequisite::Floor]
    {
        assert_eq!(retry(PendingReason::Waits(prerequisite)), Retry::Automatic);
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
        assert_eq!(retry(reason.clone()), Retry::Automatic, "{reason:?}");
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
                StorageFailure::QuotaExceeded,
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
                StorageFailure::File,
                StorageFailure::MemberKeysMissing,
            ],
        ),
    ] {
        for failure in failures {
            assert_eq!(
                retry(PendingReason::Storage {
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
        assert_eq!(retry(PendingReason::Refused(refusal)), Retry::AfterUpdate);
    }
    for update in [
        RequiredUpdate::AppSchema { version: u32::MAX },
        RequiredUpdate::CovenFormat { version: u16::MAX },
    ] {
        assert_eq!(retry(PendingReason::UpdateRequired(update)), Retry::AfterUpdate);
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
        assert_eq!(retry(reason.clone()), Retry::AppAction, "{reason:?}");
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
        assert_eq!(retry(PendingReason::Failed(failure)), Retry::Automatic);
    }
    assert_eq!(retry(PendingReason::Removed(coven_database::Removal::Device)), Retry::Never);
    // This installation never sends again with a retired pair; restoring
    // with the current keys is a new installation (§13.1).
    let member = MemberId(uuid::Uuid::from_u128(3));
    assert_eq!(retry(PendingReason::MemberKeysReplaced { member, by: None }), Retry::Never);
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
