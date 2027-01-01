//! The device that shows a pairing's code: starting one, the status the
//! screen follows, and what approving, declining and closing it do (§13.2).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_format::admin::MemberRole;
use coven_format::objects::{JoinRequest as AskRequest, Joiner as Asking};
use coven_foundation::clock::within;
use coven_foundation::id_source::DeviceId;
use coven_storage::{CloudProvider, S3Credentials, Storage, StorageCredentials};
use coven_sync::{CodeInfo, OperationRejection};
use tokio::sync::watch;

/// A network of one device on `provider`, Ana's, with its storage set up.
async fn ana_on(provider: CloudProvider) -> Network {
    Network::with_schema(provider, Vec::new(), migrations()).await
}

/// A copy of Ana's network on S3 that the test process makes once.
async fn ana_on_s3() -> Network {
    static MADE: MadeNetwork = MadeNetwork::new();
    MADE.copy(|| async { (ana_on(CloudProvider::S3).await, ()) }).await.0
}

/// The S3 key Ana's device connects with.
fn kept_key(owner: &Device) -> S3Credentials {
    let kept = owner.app.store_keychain(owner.store).storage_credentials().unwrap().unwrap();
    let StorageCredentials::S3(key) = StorageCredentials::decode(kept.as_bytes()).unwrap() else {
        panic!("S3 credentials")
    };
    key
}

/// Ana's phone: another installation, restored from her code.
struct Phone {
    app: Coven,
    handle: CovenHandle,
    store: StoreId,
    _root: tempfile::TempDir,
}

impl Phone {
    async fn restore(network: &Network) -> Self {
        let owner = &network.devices[0];
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let code = owner.handle.restore_code().await.unwrap();
        let (_, cancel) = watch::channel(false);
        let handle = restore_from_code(
            network.installation(&app, std::sync::Arc::new(owner.storage.for_device())),
            &code,
            Some(kept_key(owner)),
            "Ana’s phone",
            |_| {},
            &cancel,
        )
        .await
        .unwrap();
        Self { app, handle, store: owner.store, _root: root }
    }
}

/// The S3 key the pairing code carries, if it carries one.
fn carried_key(code: &str) -> Option<S3Credentials> {
    let code = coven_sync::read_pairing_code(code).unwrap();
    coven_storage::RestoreStorage::decode(code.storage.as_bytes()).unwrap().s3_key().cloned()
}

fn same_key(actual: &S3Credentials, expected: &S3Credentials) {
    assert_eq!(actual.access_key_id, expected.access_key_id);
    assert_eq!(actual.secret_access_key.as_str(), expected.secret_access_key.as_str());
}

/// The new device writes its request to the pairing's one path, with fresh
/// keys, naming `device`.
async fn ask(owner: &Device, pairing: &AddDevice, device: DeviceId) -> coven_crypto::MemberKeys {
    let code = coven_sync::read_pairing_code(&pairing.shared_code).unwrap();
    let keys = coven_crypto::MemberKeys::generate().unwrap();
    let request = AskRequest {
        invite: code.pairing,
        member: code.member,
        keys: keys.public_keys(),
        device,
        device_name: "Ana’s laptop".into(),
        joiner: Asking::OwnDevice,
    };
    let bytes =
        coven_sync::sealed_join_request(&code.secret, &code.request_path(), &request, &keys)
            .unwrap();
    owner.storage.create(&code.request_path(), &bytes).await.unwrap();
    keys
}

/// The request the pairing offers, once Ana's pass has read it.
async fn offered(network: &Network, pairing: &AddDevice) -> AddDeviceRequest {
    let owner = &network.devices[0];
    network.pass(0).await;
    match owner.handle.add_device_status(pairing.id).await.unwrap() {
        Some(AddDeviceStatus::Waiting { request: Some(request) }) => request,
        status => panic!("a checked request was expected: {status:?}"),
    }
}

async fn status(owner: &Device, pairing: &AddDevice) -> Option<AddDeviceStatus> {
    owner.handle.add_device_status(pairing.id).await.unwrap()
}

#[tokio::test]
async fn an_s3_pairings_qr_code_carries_the_key_this_device_uses_now() {
    let network = ana_on_s3().await;
    let owner = &network.devices[0];
    let phone = Phone::restore(&network).await;
    let handle = phone.handle.clone();
    let pairing = handle.add_device().await.unwrap();
    same_key(&carried_key(&pairing.qr_code).unwrap(), &kept_key(owner));
    // The code to share carries none, and the new device asks for it.
    assert!(carried_key(&pairing.shared_code).is_none());
    assert_ne!(pairing.qr_code, pairing.shared_code);
    let CodeInfo::Pairing(info) = decode_code_info(&pairing.qr_code).unwrap() else {
        panic!("a pairing code")
    };
    assert!(info.metadata.carries_s3_key);
    assert_eq!(info.expires_at, pairing.expires_at);
    let CodeInfo::Pairing(info) = decode_code_info(&pairing.shared_code).unwrap() else {
        panic!("a pairing code")
    };
    assert!(!info.metadata.carries_s3_key);
    // The key this device takes, and then another, is the key the next pairing carries.
    let replaced = S3Credentials {
        access_key_id: "replaced".into(),
        secret_access_key: SecretText::new("replaced-secret".into()),
    };
    handle
        .use_access_key(
            replaced.access_key_id.clone(),
            replaced.secret_access_key.clone(),
            &uncancelled(),
        )
        .await
        .unwrap();
    same_key(&carried_key(&handle.add_device().await.unwrap().qr_code).unwrap(), &replaced);
    let updated = S3Credentials {
        access_key_id: "updated".into(),
        secret_access_key: SecretText::new("updated-secret".into()),
    };
    handle
        .use_access_key(
            updated.access_key_id.clone(),
            updated.secret_access_key.clone(),
            &uncancelled(),
        )
        .await
        .unwrap();
    same_key(&carried_key(&handle.add_device().await.unwrap().qr_code).unwrap(), &updated);
    handle.close().await.unwrap();
    let handle = network
        .installation(&phone.app, std::sync::Arc::new(owner.storage.for_device()))
        .open(phone.store, |_| ())
        .await
        .unwrap();
    same_key(&carried_key(&handle.add_device().await.unwrap().qr_code).unwrap(), &updated);
    handle.close().await.unwrap();
    network.close().await;
}

async fn the_two_codes_are_equal_and_carry_no_key(provider: CloudProvider) {
    let network = ana_on(provider).await;
    let owner = &network.devices[0];
    let pairing = owner.handle.add_device().await.unwrap();
    assert_eq!(pairing.qr_code, pairing.shared_code, "{provider:?}");
    assert!(carried_key(&pairing.qr_code).is_none(), "{provider:?}");
    let CodeInfo::Pairing(info) = decode_code_info(&pairing.qr_code).unwrap() else {
        panic!("a pairing code")
    };
    assert_eq!(info.metadata.cloud_provider, provider);
    assert!(!info.metadata.carries_s3_key);
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    the_two_codes_are_equal_and_carry_no_key;
    on_dropbox_the_two_codes_are_equal_and_carry_no_key(CloudProvider::Dropbox);
    on_onedrive_the_two_codes_are_equal_and_carry_no_key(CloudProvider::OneDrive);
    on_icloud_the_two_codes_are_equal_and_carry_no_key(CloudProvider::CloudKit);
}

#[tokio::test]
async fn a_member_who_is_no_admin_can_start_a_pairing() {
    let network = Network::new(2).await;
    let carols = &network.devices[1].handle;
    let members = carols.members().await.unwrap();
    let carol = members.iter().find(|member| member.is_self).unwrap();
    assert_eq!(carol.role, MemberRole::Member);
    let pairing = carols.add_device().await.unwrap();
    assert_eq!(coven_sync::read_pairing_code(&pairing.shared_code).unwrap().member, carol.id);
    network.close().await;
}

#[tokio::test]
async fn a_removed_device_cannot_start_a_pairing() {
    let network = ana_on_s3().await;
    let owner = &network.devices[0];
    let phone = Phone::restore(&network).await;
    let handle = phone.handle;
    handle.start_sync().await.unwrap();
    let (removal, _) = owner.handle.remove_device(handle.device_id()).await.unwrap();
    landed(&owner.handle, removal).await;
    handle.sync_now();
    within(
        handle
            .test_sync_status()
            .wait_for(|status| matches!(status.state, SyncState::Removed { .. })),
    )
    .await
    .expect("the phone hears of its removal");
    let started = handle.add_device().await;
    assert!(
        matches!(
            started,
            Err(SyncError::Rejected(OperationRejection::NotAllowed)) | Err(SyncError::Removed(_))
        ),
        "{started:?}"
    );
    handle.close().await.unwrap();
    network.close().await;
}

/// Approving a request the pairing doesn't show, or after expiry, fails; the
/// approved pairing can't be declined, and closing it still ends it.
#[tokio::test]
async fn approval_takes_the_request_shown_and_declining_an_approved_pairing_fails() {
    let network = ana_on_s3().await;
    let owner = &network.devices[0];
    let pairing = owner.handle.add_device().await.unwrap();
    assert_eq!(status(owner, &pairing).await, Some(AddDeviceStatus::Waiting { request: None }));
    let keys = ask(owner, &pairing, DeviceId(70)).await;
    let request = offered(&network, &pairing).await;
    assert_eq!(request.device_name, "Ana’s laptop");
    assert_eq!(
        request.confirmation,
        coven_crypto::ConfirmationNumber::of(
            coven_foundation::id_source::InviteId::from(pairing.id),
            &keys.public_keys()
        )
    );
    // A request the pairing doesn't hold is refused.
    let mut other = request.clone();
    other.pairing = AddDeviceId(uuid::Uuid::from_u128(1));
    assert!(matches!(
        owner.handle.approve_add_device(&other).await,
        Err(SyncError::InvitationChanged)
    ));
    owner.handle.approve_add_device(&request).await.unwrap();
    assert_eq!(
        status(owner, &pairing).await,
        Some(AddDeviceStatus::Approved { request: request.clone() })
    );
    // Once approved, declining fails, and so does approving again.
    assert!(matches!(
        owner.handle.decline_add_device(&request).await,
        Err(SyncError::InvitationChanged)
    ));
    assert!(matches!(
        owner.handle.approve_add_device(&request).await,
        Err(SyncError::InvitationChanged)
    ));
    // A pass puts the handover in the request's place, which opens with the
    // request's key and holds this member's pair.
    network.pass(0).await;
    let code = coven_sync::read_pairing_code(&pairing.shared_code).unwrap();
    let stored = owner.storage.read(&code.request_path()).await.unwrap();
    let (member, pair) = coven_format::handover::Handover::decode(&stored)
        .unwrap()
        .open(&code.request_path(), &keys)
        .unwrap();
    let ana = owner.handle.members().await.unwrap().into_iter().find(|m| m.is_self).unwrap();
    assert_eq!(member, ana.id);
    assert_eq!(pair.public_keys(), ana.keys);
    // Closing the screen still ends it, and forgets it.
    owner.handle.end_add_device(pairing.id).await.unwrap();
    assert_eq!(status(owner, &pairing).await, None);
    network.pass(0).await;
    let marker = owner.storage.read(&code.request_path()).await.unwrap();
    assert!(coven_format::invite_end::InviteEnd::decode(&marker).is_ok());
    // Closing again, or a pairing never made, succeeds and changes nothing.
    owner.handle.end_add_device(pairing.id).await.unwrap();
    network.close().await;
}

#[tokio::test]
async fn an_expired_pairing_refuses_approval_and_reports_how_it_ended() {
    let network = ana_on_s3().await;
    let owner = &network.devices[0];
    let pairing = owner.handle.add_device().await.unwrap();
    ask(owner, &pairing, DeviceId(70)).await;
    let request = offered(&network, &pairing).await;
    network.clock.set(pairing.expires_at);
    assert!(matches!(
        owner.handle.approve_add_device(&request).await,
        Err(SyncError::InvitationChanged)
    ));
    assert!(matches!(
        owner.handle.decline_add_device(&request).await,
        Err(SyncError::InvitationChanged)
    ));
    network.pass(0).await;
    assert_eq!(status(owner, &pairing).await, Some(AddDeviceStatus::Ended(AddDeviceEnd::Expired)));
    network.close().await;
}

/// The status the screen follows moves forward only: waiting, with the
/// request, approved, ended and then forgotten.
#[tokio::test]
async fn the_live_status_moves_forward_and_ends_forgotten() {
    let network = ana_on_s3().await;
    let owner = &network.devices[0];
    let pairing = owner.handle.add_device().await.unwrap();
    let mut live =
        coven_database::test_utils::Followed::new(owner.handle.follow_add_device(pairing.id));
    live.wait_for(|status| matches!(status, Some(AddDeviceStatus::Waiting { request: None })))
        .await;
    ask(owner, &pairing, DeviceId(70)).await;
    let request = offered(&network, &pairing).await;
    live.wait_for(|status| matches!(status, Some(AddDeviceStatus::Waiting { request: Some(_) })))
        .await;
    owner.handle.decline_add_device(&request).await.unwrap();
    live.wait_for(|status| matches!(status, Some(AddDeviceStatus::Ended(AddDeviceEnd::Declined))))
        .await;
    network.pass(0).await;
    owner.handle.end_add_device(pairing.id).await.unwrap();
    live.wait_for(|status| status.is_none()).await;
    network.close().await;
}
