use crate::sequence_sync::tests::Group;
use coven_sync_base::*;
/// An account invite's code names the account the folder was shared with, as
/// the provider names it, spelled as the inviting person typed it only to be
/// normalized (§13.2).
#[tokio::test]
async fn an_account_invite_code_names_the_account_it_was_shared_with() {
    let group = Group::shared();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let invite = ana
        .sync
        .invites()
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
