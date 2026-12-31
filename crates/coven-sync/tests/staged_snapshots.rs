//! A snapshot a device stages before it loads it: damage on the device's own
//! disk is not the snapshot's, and a refusal is judged once (§16.2, §19.1).
#![cfg(feature = "test-utils")]
use coven_database::StagedDamage;
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync_base::DamagedObject;
use coven_sync_base::Refusal;
use coven_sync_base::SyncError;
use coven_sync_sequence::test_support::MadeStores;

/// Ana has written a row and made a snapshot of the store, and Ben has read
/// up to it: a copy of the store this test process made.
async fn snapshotted() -> (Group, Device, Device) {
    static SNAPSHOTTED: MadeStores = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], ()) = SNAPSHOTTED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = group.admitted().await;
            insert(ana.database(), "a", "in the snapshot").await;
            ana.sync.pass().await.unwrap();
            ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            ben.sync.pass().await.unwrap();
            group.made([&ana, &ben], ()).await
        })
        .await;
    let (ana, ben) = (group.open_copy(ana).await, group.open_copy(ben).await);
    (group, ana, ben)
}

/// Ben's reload fails here, refusing nothing, and the next one loads the
/// snapshot.
async fn reloads_after_local_damage(ana: &Device, ben: &Device) {
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(&result, Err(SyncError::Database(coven_database::DbError::DamagedDatabase))),
        "{result:?}"
    );
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    assert_eq!(rows(ben.database()).await.len(), 1);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// Ben's staged copy of Ana's snapshot changes on his disk before his load
/// reads it. The snapshot is what Ana wrote, so it is not refused (§19.1).
#[tokio::test]
async fn a_staged_snapshot_damaged_before_its_load_is_not_refused() {
    let (_group, ana, ben) = snapshotted().await;
    ben.database().damage_next_staged_read(coven_database::StagedDamage::Record).await.unwrap();
    reloads_after_local_damage(&ana, &ben).await;
}

/// A row of Ben's staged copy is lost on his disk before his load reads it,
/// leaving records that are all valid. The load must not install the
/// snapshot without that row: staging kept a digest of its records, and the
/// load finds them changed (§16.2).
#[tokio::test]
async fn a_staged_snapshot_changed_to_valid_records_is_not_loaded() {
    let (_group, ana, ben) = snapshotted().await;
    ben.database().damage_next_staged_read(StagedDamage::Row).await.unwrap();
    reloads_after_local_damage(&ana, &ben).await;
}

/// The same while his staging checks the writes it staged (§19.1).
#[tokio::test]
async fn a_staged_snapshot_damaged_while_it_stages_is_not_refused() {
    let (_group, ana, ben) = snapshotted().await;
    ben.database().damage_staged_finishes(StagedDamage::Writes, 1).await.unwrap();
    reloads_after_local_damage(&ana, &ben).await;
}

/// A row that his staging wrote is gone from his disk before the staging ends,
/// leaving records that are all valid. The digest is of the records as staging
/// wrote them, so the load finds them changed and installs nothing (§16.2).
#[tokio::test]
async fn a_staged_snapshot_damaged_before_its_staging_ends_is_not_loaded() {
    let (_group, ana, ben) = snapshotted().await;
    ben.database().damage_staged_finishes(StagedDamage::Row, 1).await.unwrap();
    reloads_after_local_damage(&ana, &ben).await;
}

/// A fact Ben's own store holds stops decoding in his load: the reload fails
/// with his store's damage, which refuses nothing of the snapshot, and the
/// next one loads it (§19.1, §19.3).
#[tokio::test]
async fn a_store_damaged_in_a_load_fails_the_reload() {
    let (_group, ana, ben) = snapshotted().await;
    ben.database().inspect_writer(|db, _| {
        db.on_test_point(|db, name| {
            if name == "load began" {
                // The load's own transaction, which rolls it back.
                coven_database::damage_applied(db);
            }
        })
    });
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(&result, Err(SyncError::Database(coven_database::DbError::DamagedDatabase))),
        "{result:?}"
    );
    assert_eq!(ben.database().staged_snapshot_records().await.unwrap(), 0);
    ben.database().inspect_writer(|db, _| db.on_test_point(|_, _| {}));
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// Both stagings of the snapshot hold the same failing records, as every
/// staging of a snapshot whose own records fail does: the refusal stands,
/// as the staging's check or as the load's (§19.1).
async fn agreeing_stagings_refuse_the_snapshot(
    fail: impl AsyncFnOnce(&coven_database::StoreDatabase),
    refused: impl FnOnce(&Refusal) -> bool,
) {
    let (_group, ana, ben) = snapshotted().await;
    fail(ben.database()).await;
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(DamagedObject { failure, .. })) if refused(failure)
        ),
        "{result:?}"
    );
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn a_snapshot_whose_stagings_agree_on_invalid_writes_is_refused() {
    agreeing_stagings_refuse_the_snapshot(
        async |ben| ben.damage_staged_finishes(StagedDamage::Writes, 2).await.unwrap(),
        |failure| matches!(failure, Refusal::InvalidWrite { .. }),
    )
    .await;
}

#[tokio::test]
async fn a_snapshot_whose_stagings_agree_on_an_unreadable_record_is_refused() {
    agreeing_stagings_refuse_the_snapshot(
        async |ben| ben.cut_staged_records(2).await.unwrap(),
        |failure| matches!(failure, Refusal::Parse { .. }),
    )
    .await;
}

/// The stored snapshot's last byte differs from its announcement: Ben's
/// read of it and a second read agree on that, which refuses it. That second
/// read is the confirmation, so no second staging streams it again (§19.1).
#[tokio::test]
async fn a_refusal_a_second_read_confirmed_is_not_staged_again() {
    use coven_storage::{test_utils::MemoryRequest, Storage};
    let (group, ana, ben) = snapshotted().await;
    let history = ben.history().await;
    let announced = history.announcements.values().find(|a| a.audience == Audience::Store);
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(announced.unwrap()),
    )
    .unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    group.storage.corrupt_byte(&path, size as usize - 1).await.unwrap();
    let before = ben.storage.request_trace().len();
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(DamagedObject { failure: Refusal::WrongIdentity { .. }, .. }))
        ),
        "{result:?}"
    );
    let streams = ben.storage.request_trace()[before..]
        .iter()
        .filter(|request| {
            matches!(request, MemoryRequest::Read(read, range)
            if *read == path && range.is_some_and(|range| range.end() == size))
        })
        .count();
    // The body's stream, and the second read that confirms its digest.
    assert_eq!(streams, 2, "{:?}", &ben.storage.request_trace()[before..]);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// A chunk of the stored snapshot fails to open, and its announcement names
/// the digest of the bytes as stored, so they are the announced bytes: the
/// refusal judges them alone, and no second staging streams them again
/// (§19.1).
#[tokio::test]
async fn a_refusal_of_announced_bytes_is_not_staged_again() {
    use coven_storage::{test_utils::MemoryRequest, Storage};
    let (group, ana, ben) = snapshotted().await;
    let history = ben.history().await;
    let announcement =
        history.announcements.values().find(|a| a.audience == Audience::Store).unwrap().clone();
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(&announcement),
    )
    .unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    // Inside the first chunk, past the prefix and its signature.
    group.storage.corrupt_byte(&path, 200).await.unwrap();
    let stored = group.storage.read_object(&path, None).await.unwrap().bytes;
    let mut hash = coven_crypto::ObjectHasher::new();
    hash.update(&stored);
    let digest = *hash.finish().as_bytes();
    let announcement =
        coven_format::test_utils::with_newest_file(announcement, |file| file.digest = digest);
    let before = ben.storage.request_trace().len();
    let result = ben.select_snapshot(announcement).await.err();
    assert!(
        matches!(
            &result,
            Some(SyncError::Damaged(DamagedObject { failure: Refusal::Decryption { .. }, .. }))
        ),
        "{result:?}"
    );
    let streams = ben.storage.request_trace()[before..]
        .iter()
        .filter(|request| {
            matches!(request, MemoryRequest::Read(read, range)
            if *read == path && range.is_some_and(|range| range.end() == size))
        })
        .count();
    assert_eq!(streams, 1, "{:?}", &ben.storage.request_trace()[before..]);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// Ben's load of the snapshot fails its check, and removing the staging it
/// ends fails too. That removal is local and says nothing about the
/// snapshot's bytes, so the check is judged as it would be alone, and the
/// failed removal is reported beside the verdict (§19.1): stagings that
/// agree refuse the snapshot, and a staging damaged here fails locally, and
/// the next reload loads the snapshot.
async fn a_body_failure_is_judged_beside_a_failed_removal(agreeing: bool) {
    let (_group, ana, ben) = snapshotted().await;
    if agreeing {
        ben.database().cut_staged_records(2).await.unwrap();
    } else {
        ben.database().damage_next_staged_read(coven_database::StagedDamage::Record).await.unwrap();
    }
    ben.database().fail_next_staging_removal().await.unwrap();
    let result = ben.sync.sequence().reload_from_snapshot().await;
    let Err(SyncError::Cleanup { operation, cleanup }) = &result else {
        panic!("{agreeing}: {result:?}");
    };
    assert!(
        matches!(**cleanup, SyncError::Database(coven_database::DbError::Sqlite(_))),
        "{agreeing}: {cleanup:?}"
    );
    let judged = match agreeing {
        true => matches!(
            **operation,
            SyncError::Damaged(DamagedObject { failure: Refusal::Parse { .. }, .. })
        ),
        false => {
            matches!(**operation, SyncError::Database(coven_database::DbError::DamagedDatabase))
        }
    };
    assert!(judged, "{agreeing}: {operation:?}");
    if !agreeing {
        ben.sync.sequence().reload_from_snapshot().await.unwrap();
        assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    }
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_body_failure_is_judged_beside_a_failed_removal;
    agreeing_stagings_refuse_the_snapshot_when_removing_a_staging_fails(true);
    a_staging_damaged_here_fails_locally_when_removing_it_fails(false);
}
