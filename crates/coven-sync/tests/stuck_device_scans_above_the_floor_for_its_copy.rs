//! A device stuck on a circle key scans the slots above the floor for its
//! copy (§6.1, §12.1, §16.4).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::Storage;
use coven_sync::test_support::group::*;
use coven_sync::{PendingReason, PendingRecord, PendingSubject, SyncError};

/// §6.1, §12.1, §16.4: Carol snapshots Gifts and the store after her Gifts
/// write. Ana replaces Ben's keys and snapshots the store under its new key. The
/// floor write of her next pass loses an upload part and waits, journaled and
/// listed in `coven_pending` with its cause, so the floor names no snapshot covering Carol's write, and Ben's
/// new phone reads up to that write and stops there. Ana's next
/// pass, past grace, writes the floor and deletes that slot while Carol is
/// away, so Carol's copy for Ben lands above the floor. The phone scans the
/// kept slots for it and loads the floor.
#[tokio::test]
async fn a_device_stuck_on_a_circle_key_scans_above_the_floor_for_its_copy() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.invites().create_circle("Gifts".into()).await.unwrap();
    carol
        .sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    pin(carol.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
    carol.sync.pass().await.unwrap();
    let write = carol.through().await;
    ana.sync.pass().await.unwrap();
    carol.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    carol.sync.operations().snapshot(Audience::Store).await.unwrap();
    let floor = coven_storage::ObjectPath::floor(group.store);
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.invites()
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            drop_part: true,
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    let before = group.storage.status(&floor).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(group.storage.status(&floor).await.unwrap(), before, "the floor write failed");
    // The app sees the waiting floor write as its operation's record, with
    // the error behind it (§19.1).
    let listed = ana
        .database()
        .read(|sql| {
            Ok::<_, coven_database::DbError>(sql.query(
                "SELECT record,cause FROM coven_pending",
                [],
                |row| Ok((row.get::<_, PendingRecord>(0)?, row.get::<_, Option<String>>(1)?)),
            )?)
        })
        .await
        .unwrap();
    let (record, cause) = listed
        .iter()
        .find(|(record, _)| {
            matches!(
                record.subject,
                PendingSubject::Operation {
                    kind: coven_sync_base::OperationKind::RetainSequence,
                    ..
                }
            )
        })
        .unwrap_or_else(|| panic!("the floor write's record: {listed:?}"));
    assert!(matches!(
        record.reason,
        PendingReason::Storage { failure: coven_storage::StorageFailure::Network, .. }
    ));
    let cause = cause.as_deref().expect("the record keeps its error's text");
    assert!(cause.contains("Network"), "{cause}");
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let phone = group.newcomer(replacement, group.storage.for_device()).await;
    assert!(matches!(phone.sync.pass().await, Err(SyncError::KeyUnavailable { .. })));
    assert_eq!(phone.database().applied_slot().await.unwrap(), write - 1);

    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    // The first pass finishes the floor write the recovery's pass left
    // journaled; the next one moves the floor's first kept slot.
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let stuck = coven_storage::ObjectPath::slot(group.store, write.try_into().unwrap());
    assert!(group.storage.status(&stuck).await.unwrap().is_none(), "retention deleted the stop");
    assert!(phone.sync.pass().await.is_err(), "no copy of the Gifts key has landed yet");
    let deleting = group.storage.status(&floor).await.unwrap().unwrap();

    // Carol's pass sends the copy; its own floor write loses an upload part
    // and waits, so the floor's history stops below the copy.
    carol
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            drop_part: true,
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    carol.sync.pass().await.unwrap();
    carol.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    assert!(group.storage.status(&floor).await.unwrap().is_some_and(|stored| stored == deleting));
    phone.sync.pass().await.unwrap();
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
        .all(|record| record.subject != PendingSubject::Slot(coven_merge::slot(write))));
    for device in [&ana, &ben, &carol, &phone] {
        device.database().close().await.unwrap();
    }
}
