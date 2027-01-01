use super::Invitee;
use crate::test_support::{household, listed, InvitesGroup};
use coven_format::admin::MemberRole;
use coven_foundation::clock::Clock;
use coven_sync_base::*;
use std::time::Duration;

/// An account invite's code names the account the folder was shared with, as
/// the provider names it, spelled as the inviting person typed it only to be
/// normalized (§13.2).
#[tokio::test]
async fn an_account_invite_code_names_the_account_it_was_shared_with() {
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = ana
        .invites
        .create_invite(
            coven_format::admin::MemberRole::Member,
            InviteAccess::ProviderAccount { email: "Dan@Example.com ".into() },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
    let CodeInfo::Invite(info) = decode_code_info(invite.shown_code()).unwrap() else {
        panic!("an invite code");
    };
    let shared = info.shared_with.expect("a Dropbox or OneDrive invite names its account");
    assert_eq!(shared.address(), "dan@example.com");
    assert_eq!(
        shared.id(),
        Some(coven_storage::test_utils::account_id("dan@example.com").as_str())
    );
}

/// Ana's list says what each invite gives: the role that she picked for a new
/// person, and no role for a member's new keys. It also says when she made
/// each, and says the same once she opens the store again later (§13.2).
#[tokio::test]
async fn the_list_says_what_each_invite_gives_and_when_it_was_made() {
    let group = InvitesGroup::shared();
    let (ana, ben, laptop) = household(&group).await;
    let first = group.clock.now();
    let minute = Duration::from_secs(60);
    let account = |email: &str| InviteAccess::ProviderAccount { email: email.into() };
    let week = InviteLifetime::SevenDays;
    for (role, email) in
        [(MemberRole::Admin, "dan@example.org"), (MemberRole::Member, "eve@example.org")]
    {
        ana.invites.create_invite(role, account(email), week).await.unwrap();
        group.clock.set(group.clock.now() + minute);
    }
    let member = ben.identity.member();
    ana.invites.add_device_for(member, account("ben@example.org"), week).await.unwrap();

    group.clock.set(group.clock.now() + minute);
    let ana = group.reopen(ana).await;
    let shown: Vec<_> =
        listed(&ana).await.into_iter().map(|invite| (invite.admits, invite.made_at)).collect();
    assert_eq!(
        shown,
        [
            (Invitee::NewPerson { role: MemberRole::Admin }, first),
            (Invitee::NewPerson { role: MemberRole::Member }, first + minute),
            (Invitee::MemberKeys, first + 2 * minute),
        ]
    );
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}
