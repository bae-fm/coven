//! The whole store group's invite fixtures: the invite and the shared
//! household that the tests of parts above invites build on.

use super::group::{admission, Device, Group};
use crate::sequence_sync::sequence_invites::Invite;
use coven_format::{admin::MemberRole, MemberAccess};
use coven_storage::test_utils::MemoryRequest;
use coven_foundation::files::StoreDirAccess;
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::{read_invite_code, InviteAccess, InviteLifetime, JoiningIdentity};

use super::invites::{accepted_invitation, carol_for};

pub const CAROL: &str = "carol@example.org";

/// Ana's invite for Carol, a new member, through Carol's provider account,
/// spelled as a person may type it: the invite keeps it normalized.
pub async fn carol_invite(ana: &Device, lifetime: InviteLifetime) -> Invite {
    ana.sync
        .invites()
        .create_invite(
            MemberRole::Member,
            InviteAccess::ProviderAccount { email: "Carol@example.org".into() },
            lifetime,
        )
        .await
        .unwrap()
}

/// Ana's invite for Carol, open for a day (`carol_invite`).
pub async fn invite(ana: &Device) -> Invite {
    carol_invite(ana, InviteLifetime::SevenDays).await
}

/// A joining device that has sent its request to an open invite.
pub struct Joining {
    pub device: Device,
    pub request: JoiningIdentity,
}

/// Carol's phone joins with `invite`, an account invite: it prepares its
/// request, accepts the provider's share and sends the request.
pub async fn join(group: &Group, invite: &Invite) -> Joining {
    let code = read_invite_code(invite.shown_code()).unwrap();
    let invitation = accepted_invitation(&code);
    let (temp, directory) = group.directory();
    let request = JoiningIdentity::prepare_for_test(
        &directory,
        &code,
        directory.settings().unwrap().device_id,
        "Carol's phone",
        carol_for(&code),
    )
    .unwrap();
    let storage = MemoryStorage::for_recipient(&group.storage, CAROL).unwrap();
    let device = group.open_with(temp, request.identity(), None, storage).await;
    device.sync.invites().accept_join(&invitation).await.unwrap();
    assert!(device.sync.invites().submit_join(&request).await.unwrap(), "the invite is open");
    Joining { device, request }
}

/// Ana's phone makes Household on Dropbox and admits Ben, an admin with his
/// own account; then
/// Ana's laptop, holding the same account that holds the store, registers.
pub async fn household(group: &Group) -> (Device, Device, Device) {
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
pub async fn row(device: &Device, account: &str) -> Option<(bool, Option<bool>)> {
    device
        .database()
        .provider_access(account.into())
        .await
        .unwrap()
        .map(|access| (access.intended, access.granted))
}

pub fn grants(device: &Device) -> usize {
    device
        .storage
        .request_trace()
        .into_iter()
        .filter(|request| *request == MemoryRequest::Other("grant_access"))
        .count()
}
