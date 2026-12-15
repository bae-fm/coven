use coven_database::test_utils::BUILD;
use coven_database::BuildId;
use coven_merge::slot;
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::*;
/// A refusal is a verdict on bytes that never change, so only coven's own
/// code can change it: the record names the build that refused it, and each
/// other build checks the slot again, once (§19.1). Ben's device refuses
/// damaged bytes at slot `n`: the same build never checks them again, and
/// another build does, and refusing again records its own build. Cal's device
/// holds a refusal of the honest slot, as a build with a wrong check recorded
/// it: the same build keeps the slot refused, and another build applies it.
#[tokio::test]
async fn a_refused_slot_is_rechecked_once_by_another_build() {
    use crate::sequence_sync::tests::{insert, Device, Group};
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let cal = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &cal).await;
    ben.sync.pass().await.unwrap();
    cal.sync.pass().await.unwrap();
    insert(ana.database(), "a", "refused").await;
    ana.sync.pass().await.unwrap();
    let n = ana.database().applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, n.try_into().unwrap());
    let subject = PendingSubject::Slot(slot(n));
    let another = BuildId(!BUILD.0);
    let blocked = |result: Result<coven_sync_base::SequenceStatus, coven_sync_base::SyncError>| {
        matches!(result, Err(coven_sync_base::SyncError::Pending(record))
            if record.subject == subject && matches!(record.reason, PendingReason::Refused(_)))
    };
    let rechecks = |device: &Device| {
        let (subject, database) = (subject.clone(), device.database().clone());
        async move { database.pending_can_retry::<PendingRecord>(subject).await.unwrap() }
    };

    group.storage.corrupt_byte(&path, 0).await.unwrap();
    let refused = ben.sync.pass().await.unwrap_err();
    assert!(matches!(refused, coven_sync_base::SyncError::Damaged(_)), "{refused:?}");
    // The same build doesn't check the slot again, reopened or not.
    assert!(!rechecks(&ben).await);
    let ben = group.reopen(ben).await;
    assert!(blocked(ben.sync.pass().await));
    // Another build checks it again; refused again, the record names that
    // build, which doesn't check it a second time.
    ben.database().set_pending_build(another).await.unwrap();
    let ben = group.reopen(ben).await;
    assert!(rechecks(&ben).await);
    let refused = ben.sync.pass().await.unwrap_err();
    assert!(matches!(refused, coven_sync_base::SyncError::Damaged(_)), "{refused:?}");
    assert!(!rechecks(&ben).await);
    assert!(blocked(ben.sync.pass().await));
    group.storage.corrupt_byte(&path, 0).await.unwrap();

    // Cal's build refused the honest slot. It keeps it refused; another
    // build applies it.
    let wrong = coven_sync_base::Refusal::WrongIdentity { cause: None };
    cal.database()
        .record_pending(PendingRecord::new(subject.clone(), PendingReason::Refused(wrong)))
        .await
        .unwrap();
    let cal = group.reopen(cal).await;
    assert!(blocked(cal.sync.pass().await));
    assert_eq!(cal.database().applied_slot().await.unwrap(), n - 1);
    cal.database().set_pending_build(another).await.unwrap();
    let cal = group.reopen(cal).await;
    cal.sync.pass().await.unwrap();
    assert_eq!(cal.database().applied_slot().await.unwrap(), n);
    let pending = cal.database().pending::<PendingRecord>().await.unwrap();
    assert!(pending.iter().all(|record| record.subject != subject), "{pending:?}");
    for device in [&ana, &ben, &cal] {
        device.database().close().await.unwrap();
    }
}

/// A refusal judges the stored slot, not one read of it, and nothing checks
/// a slot's transfer: a slot whose bytes a fault changed on the way is read
/// again, and the second read decides (§19.1). Ben's first read of slot `n`
/// arrives garbled: his pass fails as a read, records no refusal, and his
/// next pass applies the slot. Cal kept a garbled read of slot `n` that an
/// earlier build refused: the build he installs next rechecks it, finds the
/// stored slot differs from his copy, and applies the slot on the pass after.
#[tokio::test]
async fn a_slot_garbled_on_the_way_is_read_again_not_refused() {
    use crate::sequence_sync::tests::{insert, Group};
    use coven_storage::test_utils::{Faults, Garble};
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let cal = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &cal).await;
    ben.sync.pass().await.unwrap();
    cal.sync.pass().await.unwrap();
    insert(ana.database(), "a", "garbled").await;
    ana.sync.pass().await.unwrap();
    let n = ana.database().applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, n.try_into().unwrap());
    let subject = PendingSubject::Slot(slot(n));
    let garble = |reads| {
        let garble = Garble { at: 0, reads };
        let (storage, garbled) = (group.storage.clone(), [(path.clone(), garble)].into());
        async move { storage.set_faults(Faults { garbled_reads: garbled, ..Faults::none() }).await }
    };
    let refused = |device: &crate::sequence_sync::tests::Device| {
        let (subject, database) = (subject.clone(), device.database().clone());
        async move {
            database.pending::<PendingRecord>().await.unwrap().into_iter().any(|record| {
                record.subject == subject && matches!(record.reason, PendingReason::Refused(_))
            })
        }
    };

    garble(1).await;
    let failed = ben.sync.pass().await.unwrap_err();
    assert!(
        matches!(&failed, coven_sync_base::SyncError::Storage(error)
        if error.failure() == StorageFailure::Corrupted),
        "{failed:?}"
    );
    assert!(!refused(&ben).await);
    assert_eq!(ben.database().applied_slot().await.unwrap(), n - 1);
    ben.sync.pass().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), n);

    // Cal's copy is a garbled read, refused by an earlier build.
    garble(1).await;
    cal.sync.history.read_slot(&path).await.unwrap().unwrap();
    let wrong = coven_sync_base::Refusal::Decryption { cause: None };
    cal.database()
        .record_pending(PendingRecord::new(subject.clone(), PendingReason::Refused(wrong)))
        .await
        .unwrap();
    cal.database().set_pending_build(BuildId(!BUILD.0)).await.unwrap();
    let cal = group.reopen(cal).await;
    let failed = cal.sync.pass().await.unwrap_err();
    assert!(
        matches!(&failed, coven_sync_base::SyncError::Storage(error)
        if error.failure() == StorageFailure::Corrupted),
        "{failed:?}"
    );
    assert!(!refused(&cal).await);
    cal.sync.pass().await.unwrap();
    assert_eq!(cal.database().applied_slot().await.unwrap(), n);
    for device in [&ana, &ben, &cal] {
        device.database().close().await.unwrap();
    }
}
