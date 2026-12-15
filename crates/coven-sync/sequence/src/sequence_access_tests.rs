use crate::test_support::keys::{admission, KeysGroup};
use coven_format::{
    admin::{MemberRole, StoreChange},
    MemberAccess,
};
use coven_foundation::id_source::DeviceId;
use coven_sync_base::OperationRejection;
use coven_sync_objects::test_support::{account, member, share, Household};

/// Ana's account holds Household on Dropbox; Ben, an admin with his own
/// account, removes Dan. Only Ana's device changes sharing, and Ben's can't
/// see it happen, so Ben's device records no provider work and shows no
/// wait it could never see end. Ana's device takes Dan's access back (§14.2).
#[tokio::test]
async fn only_the_owners_device_records_the_work_a_removal_needs() {
    let group = KeysGroup::shared();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let dan = group.device(3).await;
    group.create(&ana).await;
    for (device, account) in [(&ben, "ben@example.org"), (&dan, "dan@example.org")] {
        ana.keys
            .operations
            .administer_admission(admission(
                device,
                MemberRole::Admin,
                MemberAccess::ProviderAccount(account.into()),
                "phone",
            ))
            .await
            .unwrap();
    }
    ben.pass().await.unwrap();
    ben.keys
        .operations
        .administer(StoreChange::RemoveMember { member: dan.identity.member() })
        .await
        .unwrap();
    ben.pass().await.unwrap();
    assert!(ben.database().operations().await.unwrap().is_empty());
    assert!(ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    ana.pass().await.unwrap();
    ana.pass().await.unwrap();
    let access = ana.database().provider_access("dan@example.org".into()).await.unwrap().unwrap();
    assert_eq!((access.intended, access.granted), (false, Some(false)));
    for device in [&ana, &ben, &dan] {
        device.database().close().await.unwrap();
    }
}

/// Dan's access was recorded with two accounts, and each keeps a grant the
/// owner's device can't take back. Ben, another admin, removes Dan; Ana's
/// device, applying that with no app call waiting on it, lists one revocation
/// per account, each with the grants it left, and later passes keep both
/// (§14.2, E9).
#[tokio::test]
async fn retained_grants_stay_one_record_per_account_whoever_removed_the_member() {
    let group = KeysGroup::shared();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let dan = group.device(3).await;
    group.create(&ana).await;
    for (device, role, account) in [
        (&ben, MemberRole::Admin, "ben@example.org"),
        (&dan, MemberRole::Member, "dan@example.org"),
    ] {
        ana.keys
            .operations
            .administer_admission(admission(
                device,
                role,
                MemberAccess::ProviderAccount(account.into()),
                "phone",
            ))
            .await
            .unwrap();
    }
    for device in [&ben, &dan] {
        device.pass().await.unwrap();
    }
    dan.keys
        .operations
        .administer(StoreChange::SetAccess {
            member: dan.identity.member(),
            access: MemberAccess::ProviderAccount("dan-work@example.org".into()),
        })
        .await
        .unwrap();
    ben.keys
        .operations
        .administer(StoreChange::RemoveMember { member: dan.identity.member() })
        .await
        .unwrap();

    let inherited = vec![coven_storage::RetainedAccess {
        provider_id: "parent-folder".into(),
        reason: coven_storage::RetainedAccessReason::Inherited,
    }];
    for account in ["dan@example.org", "dan-work@example.org"] {
        group.storage.set_retained_access(account, inherited.clone()).await;
    }
    let remaining = |records: Vec<coven_sync_base::PendingRecord>| {
        let mut remaining: Vec<_> = records
            .into_iter()
            .filter_map(|record| match (record.subject, record.reason) {
                (
                    coven_sync_base::PendingSubject::Operation {
                        kind: coven_sync_base::OperationKind::RevokeAccess,
                        ..
                    },
                    coven_sync_base::PendingReason::AccessRemains { account, shares },
                ) => Some((account, shares)),
                _ => None,
            })
            .collect();
        remaining.sort_by(|a, b| a.0.cmp(&b.0));
        remaining
    };
    let expected = vec![
        ("dan-work@example.org".to_owned(), inherited.clone()),
        ("dan@example.org".to_owned(), inherited),
    ];
    for _ in 0..3 {
        // A retained grant keeps its revocation failing, so each pass ends in
        // that pending reason.
        drop(ana.pass().await);
        assert_eq!(remaining(ana.database().pending().await.unwrap()), expected);
    }
    assert!(remaining(ben.database().pending().await.unwrap()).is_empty());
    for device in [&ana, &ben, &dan] {
        device.database().close().await.unwrap();
    }
}

fn admit_ben(access: coven_format::MemberAccess) -> StoreChange {
    StoreChange::AdmitMember {
        member: member(2),
        keys: coven_format::test_utils::keys_from_seed(2).public_keys(),
        role: MemberRole::Admin,
        access,
        device: DeviceId(2),
        device_name: "Ben's phone".into(),
        person: "Person".into(),
        circle: coven_sync_base::test_support::effects::circle(2),
    }
}

/// The store's creator is a member with no storage access until Set up
/// storage records it; before it, nobody is admitted, given access or
/// invited, since the store has no kind of access to keep to (§10.3).
#[test]
fn no_access_entry_admission_or_invite_share_applies_before_set_up_storage() {
    let household = Household::created();
    let ana = household.ana;
    assert_eq!(household.history.state.members[&ana].access, None);
    assert_eq!(household.history.store_access(), None);
    for change in [
        admit_ben(account("ben@example.org")),
        admit_ben(coven_sync_base::test_support::access("ben")),
        StoreChange::SetAccess { member: ana, access: account("ana@example.org") },
        StoreChange::SetAccess {
            member: ana,
            access: coven_sync_base::test_support::access("ana"),
        },
        share(1, "dan@example.org"),
    ] {
        assert_eq!(
            household.check(1, ana, change.clone()).err(),
            Some(OperationRejection::NotAllowed),
            "{change:?}"
        );
    }
    let set_up = StoreChange::SetUpStorage { access: account("ana@example.org") };
    assert!(household.check(1, ana, set_up).unwrap().is_some());
}

/// Set up storage records its author's access, once. The same author
/// recording the same credential again is satisfied; any other second entry
/// is refused (§10.3).
#[test]
fn set_up_storage_applies_once() {
    let mut household = Household::created();
    let ana = household.ana;
    let set_up = |email: &str| StoreChange::SetUpStorage { access: account(email) };
    household.entry(1, ana, set_up("ana@example.org"));
    assert_eq!(household.history.state.members[&ana].access, Some(account("ana@example.org")));
    assert_eq!(household.history.store_access(), Some(&account("ana@example.org")));
    // The same credential spelled another way is the same one.
    assert!(household.check(1, ana, set_up(" ANA@example.org")).unwrap().is_none());
    assert_eq!(
        household.check(1, ana, set_up("ana@work.example")).err(),
        Some(OperationRejection::NotAllowed)
    );
    assert_eq!(
        household
            .check(
                1,
                ana,
                StoreChange::SetUpStorage { access: coven_sync_base::test_support::access("ana") }
            )
            .err(),
        Some(OperationRejection::NotAllowed)
    );
    // Ben, admitted after it, is no author of a second one.
    household.entry(1, ana, admit_ben(account("ben@example.org")));
    let ben = household.ben;
    assert_eq!(
        household.check(2, ben, set_up("ben@example.org")).err(),
        Some(OperationRejection::NotAllowed)
    );
    assert_eq!(
        household.check(2, ben, set_up("ana@example.org")).err(),
        Some(OperationRejection::NotAllowed)
    );
}

/// The member whose account Set up storage recorded holds the store: they
/// can't be removed (§10.1, §20.9).
#[test]
fn the_member_whose_account_set_up_storage_recorded_holds_the_store() {
    let household = Household::shared();
    let ana = household.ana;
    assert!(household.history.holds_store(ana));
    assert!(!household.history.holds_store(household.ben));
    assert_eq!(
        household.check(2, household.ben, StoreChange::RemoveMember { member: ana }).err(),
        Some(OperationRejection::StoreOwner)
    );
}
