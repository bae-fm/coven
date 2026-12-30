use crate::test_support::OperationsGroup;
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SyncError};
use coven_sync_sequence::test_support::{pin, pins};

/// §5.4, §12.1: Ana, an admin outside Gifts, replaces Ben's keys. Ben's new
/// phone opens before Carol's Gifts copy lands and stops at Carol's Gifts
/// write, whose key it has no copy of, and its record names the Gifts key.
/// Carol's pass sends the copy in a later slot; the stuck phone scans ahead
/// for it and reads on, with no fresh restore.
#[tokio::test]
async fn a_stuck_reader_finds_a_late_circle_copy_and_reads_on() {
    let group = OperationsGroup::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.operations.create_circle(&carol.ids, "Gifts").await.unwrap();
    carol
        .operations
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    pin(carol.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
    carol.operations.pass().await.unwrap();
    let write = carol.history.lock().await.through();
    ana.operations.pass().await.unwrap();
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.operations
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();

    let phone = group.newcomer(replacement, group.storage.for_device()).await;
    assert!(matches!(phone.operations.pass().await, Err(SyncError::KeyUnavailable { .. })));
    assert_eq!(phone.database().applied_slot().await.unwrap(), write - 1);
    let stuck = coven_merge::slot(write);
    let pending = phone.database().pending::<PendingRecord>().await.unwrap();
    assert!(pending.iter().any(|record| {
        record.subject == PendingSubject::Slot(stuck)
            && matches!(record.reason, PendingReason::KeyUnavailable {
                audience: Audience::Circle(circle), ..
            } if circle == gifts)
    }));
    // The record names the member who can send the copy, and her device, as
    // the history the phone applied does.
    let name = carol.history.lock().await.history().state.devices[&carol.device].name.clone();
    let holders = pending
        .iter()
        .find_map(|record| match &record.reason {
            PendingReason::KeyUnavailable { holders, .. }
                if record.subject == PendingSubject::Slot(stuck) =>
            {
                holders.clone()
            }
            _ => None,
        })
        .expect("the stuck slot's record lists its holders");
    assert_eq!(
        holders,
        [coven_sync_base::KeyHolder {
            member: carol.identity.member(),
            reads_audience: true,
            devices: vec![coven_sync_base::NamedDevice { id: carol.device, name }],
        }]
    );

    carol.operations.pass().await.unwrap();
    phone.operations.pass().await.unwrap();
    assert_eq!(
        pins(phone.database()).await,
        [("00000000-0000-4000-8000-000000000001".into(), "scarf".into())]
    );
    assert!(phone
        .database()
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .iter()
        .all(|record| record.subject != PendingSubject::Slot(stuck)));
    for device in [&ana, &ben, &carol, &phone] {
        device.database.close().await.unwrap();
    }
}

/// Carol owes Ben a copy of a circle's key while one of her own operations
/// has its claim open: her pass journals no copy, and the pass that ends the
/// claim sends it. A bug the copy's send hits reaches the sink once, with the
/// claim it left open (§11.4, E15).
#[tokio::test]
async fn an_owed_copy_waits_for_an_open_claim() {
    let group = OperationsGroup::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.operations.create_circle(&carol.ids, "Gifts").await.unwrap();
    carol
        .operations
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    ana.operations.pass().await.unwrap();
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.operations.replace_member_keys_for(ben.identity.member(), keys).await.unwrap();

    // Carol's pass reads the replacement after a rename of hers has claimed.
    let rename = carol.operations.journal(StoreChange::RenameStore { name: "Ours".into() }).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let failed = coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap());
    carol
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                failed.clone(),
                (coven_storage::StorageFailure::ProviderUnavailable, 503),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    carol.operations.pass().await.unwrap();
    let claim = carol.database().current_claim().await.unwrap().unwrap();
    assert_eq!(claim.work, coven_database::ClaimWork::Operation(rename));
    let copies = |records: Vec<coven_database::OperationRecord>| {
        records.iter().filter(|record| record.id != rename).count()
    };
    assert_eq!(copies(carol.database().operations().await.unwrap()), 0);

    let bug = coven_foundation::task::Bug::new("create an object", "the provider broke");
    let after = coven_storage::ObjectPath::slot(group.store, (next + 1).try_into().unwrap());
    carol
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            create_bugs: [(after, bug.clone())].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    carol.operations.retry_pending_operation(rename).await.unwrap();
    assert!(matches!(
        carol.operations.outcome(rename).await,
        Some(coven_sync_base::ChangeOutcome::Landed(_))
    ));
    assert_eq!(copies(carol.database().operations().await.unwrap()), 1);
    assert_eq!(group.bugs.take(), [bug]);
    for device in [&ana, &ben, &carol] {
        device.database.close().await.unwrap();
    }
}

/// §12.1: a member who holds no copy of a circle's key has nothing to send,
/// and an admin outside the circle owes none of its keys.
#[tokio::test]
async fn a_device_without_the_key_owes_nothing() {
    let group = OperationsGroup::new();
    let (ana, ben) = group.admitted().await;
    ben.operations.create_circle(&ben.ids, "Ben's").await.unwrap();
    ana.operations.pass().await.unwrap();
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.operations.replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
    let session = ana.history.lock().await;
    let ana_ring = ana.keys.read().unwrap().unwrap();
    // Ana is outside the circle.
    assert!(session.history().owed_copies(&ana_ring, ana.identity.member()).is_empty());
    // Ben belongs to it, but Ana's ring holds none of its keys.
    assert!(session
        .history()
        .owed_copies(&ana_ring, ben.identity.member())
        .iter()
        .all(|route| route.audience == Audience::Store));
    drop(session);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana approves a join in a store that has made 22,500 store keys. Her
/// admission would carry a copy of each to the joiner, more than one slot
/// holds, so it is refused with `AdmissionTooLarge` before anything is
/// claimed; with 100 keys it fits (format.md D2, §13.2).
#[test]
fn an_admission_over_a_slots_size_is_refused_with_its_own_rejection() {
    use coven_crypto::{StoreKey, StoreKeyring};
    use coven_format::sealed_key::KeyCopyPrefix;
    use coven_foundation::id_source::{KeyId, MemberId, StoreId};
    let id = |n: u128| KeyId(uuid::Uuid::from_u128(n));
    let mut ring = StoreKeyring::new(StoreKey::generate(id(1)).unwrap());
    let joiner = MemberId(uuid::Uuid::from_u128(91));
    let sealing = coven_format::test_utils::keys_from_seed(3).public_keys().sealing;
    let mut copies =
        vec![KeyCopyPrefix { audience: Audience::Store, key: id(1), member: joiner, sealing }];
    for n in 2..=22_500 {
        ring.insert_store_key(StoreKey::generate(id(n)).unwrap()).unwrap();
        copies.push(KeyCopyPrefix {
            audience: Audience::Store,
            key: id(n),
            member: joiner,
            sealing,
        });
    }
    let path =
        coven_storage::ObjectPath::slot(StoreId(uuid::Uuid::from_u128(7)), 5.try_into().unwrap());
    let admission = {
        let (change, own) = coven_sync_base::admitting(
            StoreId(uuid::Uuid::from_u128(7)),
            joiner,
            coven_format::test_utils::keys_from_seed(3).public_keys(),
            coven_format::admin::MemberRole::Member,
            coven_format::MemberAccess::ProviderAccount("carol@example.org".into()),
            coven_foundation::id_source::DeviceId(9),
            "Carol's phone",
            &coven_foundation::id_source::UuidIds,
        )
        .unwrap();
        super::ApprovedAdmission::new(change, own)
    };
    let refused = coven_sync_history::admission_prefix(
        &ring,
        &path,
        id(1),
        copies.clone(),
        Some(admission.own()),
        200,
    )
    .unwrap();
    assert!(matches!(refused, Err(coven_sync_base::OperationRejection::AdmissionTooLarge)));
    copies.truncate(100);
    let prefix = coven_sync_history::admission_prefix(
        &ring,
        &path,
        id(1),
        copies,
        Some(admission.own()),
        200,
    )
    .unwrap()
    .unwrap();
    // The hundred copies and the member's own circle box.
    assert_eq!(prefix.kind.boxes().count(), 101);
}

/// A member who replaces their own keys sends the new sealing key a copy of
/// every key they hold, the circle their admission made for them included: the
/// own copy was sealed to the pair being replaced, so no other box carries the
/// key to the new one (§10.4, §12.1, §13.2).
#[tokio::test]
async fn a_member_replacing_their_keys_copies_their_admitted_circles_key_to_the_new_pair() {
    let group = OperationsGroup::new();
    let (ana, ben) = group.admitted().await;
    let member = ben.identity.member();
    let state = ben.database.store_state().await.unwrap();
    let (circle, _) =
        state.circles.iter().find(|(_, held)| held.members == [member].into()).unwrap();
    let fresh = coven_format::test_utils::keys_from_seed(12).public_keys();
    let change = StoreChange::ReplaceMemberKeys {
        member,
        expected: ben.identity.keys().public_keys(),
        keys: fresh,
    };
    let ring = ben.keys.read().unwrap().unwrap();
    let session = ben.history.lock().await;
    let routes = coven_sync_history::required_copies(session.history(), &ring, &change, member);
    assert!(
        routes
            .iter()
            .any(|route| route.audience == Audience::Circle(*circle)
                && route.sealing == fresh.sealing),
        "{routes:?}"
    );
    assert!(routes.iter().any(|route| route.audience == Audience::Store));
    assert!(routes.iter().all(|route| route.member == member && route.sealing == fresh.sealing));
    drop(session);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}
