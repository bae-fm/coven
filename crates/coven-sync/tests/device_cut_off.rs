//! The person's word that a lost owner device is cut off takes back what the
//! device shared, and says why it refuses (§14.2, §20.9).

#![cfg(feature = "test-utils")]
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::MemberAccess;
use coven_storage::test_utils::MemoryRequest;
use coven_sync::test_support::group::{admission, Device, Group};
use coven_sync::{CutOffRefusal, InviteAccess, InviteLifetime, PendingRecord, SyncError};

const CAROL: &str = "carol@example.org";

/// Ana's phone makes Household on Dropbox and admits Ben, an admin with his
/// own account; then Ana's laptop, holding the same account that holds the
/// store, registers.
async fn household(group: &Group) -> (Device, Device, Device) {
    let phone = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&phone).await;
    phone
        .sync
        .operations()
        .administer_admission(admission(
            &ben,
            MemberRole::Admin,
            MemberAccess::ProviderAccount("ben@example.org".into()),
            "Ben's phone",
        ))
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    let laptop = group.laptop(&phone).await;
    phone.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    (phone, ben, laptop)
}

/// The account's row on `device`: whether it is meant to be shared, and
/// whether a grant is confirmed.
async fn row(device: &Device, account: &str) -> Option<(bool, Option<bool>)> {
    device
        .database()
        .provider_access(account.into())
        .await
        .unwrap()
        .map(|access| (access.intended, access.granted))
}

fn grants(device: &Device) -> usize {
    device
        .storage
        .request_trace()
        .into_iter()
        .filter(|request| *request == MemoryRequest::Other("grant_access"))
        .count()
}

/// The device's invite for Carol, a new member, through Carol's account.
async fn invite(device: &Device) {
    device
        .invites()
        .create_invite(
            MemberRole::Member,
            InviteAccess::ProviderAccount { email: "Carol@example.org".into() },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
}

/// §20.9: Ana's phone has shared Carol's account with a grant still in
/// flight when Ben removes the phone. Her laptop reads the removal, which
/// ends the phone's share, and takes Carol's account back; then the phone's
/// grant lands, and the phone stops. Nothing of Ana's is listed or running,
/// yet Carol's account is shared with nobody to take it back. Once Ana signs
/// the phone out at the provider and tells the laptop, the laptop takes it
/// back.
#[tokio::test]
async fn confirming_a_lost_device_cut_off_takes_back_a_share_that_landed_late() {
    let group = Group::shared();
    let (phone, ben, laptop) = household(&group).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    phone.storage.hold_next_access(CAROL, true, entered, released).await;
    let invites = phone.invites();
    let making = invites.create_invite(
        MemberRole::Member,
        InviteAccess::ProviderAccount { email: CAROL.into() },
        InviteLifetime::SevenDays,
    );
    let meanwhile = async {
        entering.await.unwrap();
        laptop.sync.pass().await.unwrap();
        ben.sync.pass().await.unwrap();
        ben.sync
            .operations()
            .administer(StoreChange::RemoveDevice { device: phone.device_id() })
            .await
            .unwrap();
        laptop.sync.pass().await.unwrap();
        assert_eq!(row(&laptop, CAROL).await, Some((false, Some(false))));
        release.send(()).unwrap();
    };
    let (made, ()) = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
        tokio::join!(making, meanwhile)
    })
    .await
    .expect("the held grant and the removal finish");
    assert!(made.is_err(), "the phone stops reading its removal");
    assert_eq!(grants(&laptop), 0);
    assert!(group.storage.shared_with(CAROL).await, "the late grant landed");

    laptop.sync.pass().await.unwrap();
    assert!(group.storage.shared_with(CAROL).await, "no pass of the laptop takes it back");

    laptop.sync.keys().confirm_device_cut_off(phone.device_id()).await.unwrap();
    assert_eq!(row(&laptop, CAROL).await.map(|(intended, _)| intended), Some(false));
    laptop.sync.pass().await.unwrap();
    assert!(!group.storage.shared_with(CAROL).await);
    assert_eq!(row(&laptop, CAROL).await, Some((false, Some(false))));
    assert!(laptop.database().operations().await.unwrap().is_empty());
    assert!(laptop.database().pending::<PendingRecord>().await.unwrap().is_empty());
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// §20.9: an account another open invite of the laptop's names stays shared.
#[tokio::test]
async fn confirming_a_device_cut_off_leaves_an_account_something_still_uses() {
    let group = Group::shared();
    let (phone, ben, laptop) = household(&group).await;
    invite(&phone).await;
    invite(&laptop).await;
    ben.sync.pass().await.unwrap();
    ben.sync
        .operations()
        .administer(StoreChange::RemoveDevice { device: phone.device_id() })
        .await
        .unwrap();
    laptop.sync.pass().await.unwrap();
    laptop.sync.keys().confirm_device_cut_off(phone.device_id()).await.unwrap();
    laptop.sync.pass().await.unwrap();
    assert!(group.storage.shared_with(CAROL).await);
    assert_eq!(row(&laptop, CAROL).await.map(|(intended, _)| intended), Some(true));
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// §20.9: a device whose removal this device hasn't read can be confirmed
/// after the next pass; one of a member who doesn't hold the store's account
/// never can, and the answers say which.
#[tokio::test]
async fn confirming_names_why_a_device_is_refused() {
    let group = Group::shared();
    let (phone, ben, laptop) = household(&group).await;
    invite(&phone).await;
    assert!(matches!(
        laptop.sync.keys().confirm_device_cut_off(phone.device_id()).await,
        Err(SyncError::CutOffRefused(CutOffRefusal::DeviceNotGone))
    ));
    ben.sync.pass().await.unwrap();
    ben.sync
        .operations()
        .administer(StoreChange::RemoveDevice { device: phone.device_id() })
        .await
        .unwrap();
    assert!(matches!(
        ben.sync.keys().confirm_device_cut_off(phone.device_id()).await,
        Err(SyncError::CutOffRefused(CutOffRefusal::NotStoreOwner))
    ));
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// §20.9: the member whose account holds the store is the only one whose
/// devices can confirm a cut-off; a device says whether its member is that
/// member, and on S3 none is.
#[tokio::test]
async fn a_device_says_whether_its_member_holds_the_store() {
    let group = Group::shared();
    let (phone, ben, laptop) = household(&group).await;
    assert!(phone.sync.keys().holds_store().await.unwrap());
    assert!(laptop.sync.keys().holds_store().await.unwrap());
    assert!(!ben.sync.keys().holds_store().await.unwrap());
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
    let s3 = Group::new();
    let ana = s3.device(1).await;
    s3.create(&ana).await;
    assert!(!ana.sync.keys().holds_store().await.unwrap());
    ana.database().close().await.unwrap();
}
