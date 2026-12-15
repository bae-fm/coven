//! Publishing a store's creation sends slot 1 exactly as its creator decided
//! it, and a copy of the creator's installation that sends its own slot 1
//! first stops the original.
#![cfg(feature = "test-utils")]
use coven_storage::{test_utils::Faults, ObjectPath, Storage};
use coven_sync::test_support::group::{decide_for, Group};
use coven_sync::SyncError;

/// Slot 1's bytes in storage.
async fn stored_slot_1(group: &Group) -> Option<Vec<u8>> {
    let path = ObjectPath::slot(group.store, std::num::NonZeroU64::MIN);
    match group.storage.read(&path).await {
        Ok(bytes) => Some(bytes),
        Err(error) if error.failure() == coven_storage::StorageFailure::NotFound => None,
        Err(error) => panic!("{error:?}"),
    }
}

/// Setup sends slot 1 exactly as creation decided it, and its history is the
/// creation alone until Set up storage claims the next slot (§10.3).
#[tokio::test]
async fn publishing_a_creation_sends_the_kept_bytes() {
    let group = Group::new();
    let ana = group.device(1).await;
    decide_for(&group, &ana).await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), 1);
    assert_eq!(stored_slot_1(&group).await, None);
    let kept = ana.kept_slot_1().await;

    group.storage.claim_location(group.store).await.unwrap();
    ana.sync.operations().publish_creation().await.unwrap();
    assert_eq!(stored_slot_1(&group).await, Some(kept));
    assert!(ana.database().current_claim().await.unwrap().is_none());
    // Publishing again, with the operation ended, sends nothing more.
    ana.sync.operations().publish_creation().await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), 1);
    ana.database().close().await.unwrap();
}

/// Slot 1 is stored but its reply is lost: the retry reads the slot, finds
/// the kept bytes and settles the claim as won, with no second slot.
#[tokio::test]
async fn a_lost_reply_on_slot_1_settles_as_won_on_retry() {
    let group = Group::new();
    let ana = group.device(1).await;
    decide_for(&group, &ana).await.unwrap();
    let kept = ana.kept_slot_1().await;
    group.storage.claim_location(group.store).await.unwrap();
    ana.storage.set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
    assert!(ana.sync.operations().publish_creation().await.is_err());
    ana.storage.set_faults(Faults::none()).await;
    ana.sync.operations().publish_creation().await.unwrap();
    assert_eq!(stored_slot_1(&group).await, Some(kept));
    assert_eq!(ana.database().applied_slot().await.unwrap(), 1);
    ana.database().close().await.unwrap();
}

/// A copy of Ana's installation decides its own slot 1 and sends it first:
/// the original finds its device id on other bytes and stops (§19.3).
#[tokio::test]
async fn a_copy_of_the_device_sending_its_own_slot_1_first_stops_the_original() {
    let group = Group::new();
    let ana = group.device(1).await;
    let (ana, copy) = group.copy(ana).await;
    decide_for(&group, &ana).await.unwrap();
    decide_for(&group, &copy).await.unwrap();
    group.storage.claim_location(group.store).await.unwrap();
    copy.sync.operations().publish_creation().await.unwrap();

    let result = ana.sync.operations().publish_creation().await;
    assert!(matches!(result, Err(SyncError::DeviceIdInUse(_))), "{result:?}");
    for device in [&ana, &copy] {
        device.database().close().await.unwrap();
    }
}
