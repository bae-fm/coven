//! What a snapshot's upload, announcement and load do (§16.2, §16.3, §19.1).

use super::*;

#[tokio::test]
async fn a_counted_announcement_names_a_stored_body_and_the_covered_slot() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.database.applied_slot().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    assert_eq!(announced.get(), covered + 1);
    ben.retention.pass().await.unwrap();
    let session = ben.history.lock().await;
    let announcement = &session.history().announcements[&announced];
    assert_eq!(announcement.covers, covered);
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(announcement),
    )
    .unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert!(ana.database.operations().await.unwrap().is_empty());
    ana.database.close().await.unwrap();
    ben.database.close().await.unwrap();
}

/// §19.3: a copy of Ana's id restored from a backup left a snapshot body at the
/// path Ana numbers next. Ana finds other bytes there, burns that number and
/// announces her snapshot under the next one; the other copy's body stays
/// where it is, and no slot names it.
#[tokio::test]
async fn a_snapshot_whose_path_holds_another_copys_body_takes_the_next_number() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    let burned = ana.database.reserve_snapshot_number().await.unwrap().get() + 1;
    let taken = ObjectPath::snapshot(
        group.store,
        coven_merge::Audience::Store,
        ana.device,
        burned.try_into().unwrap(),
    );
    let other = b"another copy's body, never announced".to_vec();
    group.storage.plant(&taken, &other).await.unwrap();

    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let session = ana.history.lock().await;
    let named =
        &coven_format::test_utils::newest_file(&session.history().announcements[&announced]);
    assert_eq!(named.number, burned + 1);
    let path = coven_sync_objects::snapshot_object::path(group.store, named).unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert_eq!(
        coven_sync_base::identity::stored_digest(&group.storage, &taken).await.unwrap(),
        coven_sync_base::identity::digest(&other),
        "the burned path keeps the other copy's bytes"
    );
    assert!(ana.database.operations().await.unwrap().is_empty());
    drop(session);
    ana.database.close().await.unwrap();
}

/// How many sequence operations `device`'s journal holds.
async fn sequence_operations(device: &RetentionDevice) -> usize {
    let records = device.database.operations().await.unwrap();
    records.iter().filter(|record| record.kind == coven_database::operation_kind::SEQUENCE).count()
}

/// A reset preparation that a later announcement covers is abandoned: the
/// journal deletes its uploaded body, and a deletion that fails stays in the
/// journal with a pending record until the retry deletes it (§16.3, §11.3).
#[tokio::test]
async fn an_abandoned_preparation_deletes_its_body_and_keeps_a_failed_deletion() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    ben.retention.pass().await.unwrap();
    let prepared = ana.database.applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.operations.reset(coven_merge::Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let body = ana
        .storage
        .request_trace()
        .into_iter()
        .find_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_file_id().is_some() =>
            {
                Some(path)
            }
            _ => None,
        })
        .expect("the preparation's body was uploaded");
    assert!(group.storage.status(&body).await.unwrap().is_some());
    // Ben's ordinary snapshot covers more than the preparation, so Ana's
    // retry abandons the preparation and starts another.
    ben.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let operation = ana.database.operations().await.unwrap()[0].id;
    group
        .storage
        .set_faults(Faults {
            delete_failures: [(body.clone(), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_some());
    // The pass goes on to retention, which journals work of its own.
    assert_eq!(sequence_operations(&ana).await, 1);
    let pending = ana.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(
        pending.iter().any(|record| matches!(
            record.reason,
            coven_sync_base::PendingReason::Storage { failure: StorageFailure::Network, .. }
        )),
        "{pending:?}"
    );
    group.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_none());
    assert_eq!(sequence_operations(&ana).await, 0);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana and Ben are admitted and have read through the same slot. Ben takes
/// an ordinary snapshot of it whose announcement can't land yet: the claim's
/// slot is refused, so his journal keeps the uploaded body and its
/// announcement. Returns the group, both devices, the slot Ben read through
/// and his operation.
async fn ben_with_an_unannounced_snapshot(
) -> (RetentionGroup, RetentionDevice, RetentionDevice, u64, coven_database::OperationId) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    let (covers, operation) = leave_unannounced(&group, &ana, &ben).await;
    (group, ana, ben, covers, operation)
}

/// [`ben_with_an_unannounced_snapshot`], where Ana had announced a snapshot
/// before. By Ben's clock its file was old enough for a whole one to take its
/// place, and the clock went back once he had uploaded that.
async fn ben_with_an_unannounced_whole_file(
) -> (RetentionGroup, RetentionDevice, RetentionDevice, u64, coven_database::OperationId) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let before = coven_foundation::clock::Clock::now(&*group.clock);
    group.age_snapshot_files();
    let (covers, operation) = leave_unannounced(&group, &ana, &ben).await;
    group.clock.set(before);
    (group, ana, ben, covers, operation)
}

/// Ana writes, and Ben uploads a file whose announcement can't land. Returns
/// the slot he read through and his operation.
async fn leave_unannounced(
    group: &RetentionGroup,
    ana: &RetentionDevice,
    ben: &RetentionDevice,
) -> (u64, coven_database::OperationId) {
    insert_large_note(&ana.database, "large").await;
    insert(&ana.database, "a", "before the snapshot").await;
    // Without retention, which takes snapshots of its own.
    ana.operations.pass().await.unwrap();
    ben.operations.pass().await.unwrap();
    let covers = ben.database.applied_slot().await.unwrap();
    let claimed = ObjectPath::slot(group.store, (covers + 1).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(claimed, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.operations.snapshot(coven_merge::Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let operation = ben.database.operations().await.unwrap()[0].id;
    (covers, operation)
}

/// The announcement `ben` could send for the store, covering `covers`, of a
/// snapshot for `purpose`.
fn announcement_by(
    ben: &RetentionDevice,
    covers: u64,
    purpose: coven_format::sequence::Purpose,
) -> (coven_format::sequence::SnapshotAnnouncement, coven_format::sequence::SlotHeader) {
    (
        coven_format::test_utils::announced(
            coven_format::admin::SnapshotFileId {
                audience: coven_merge::Audience::Store,
                device: ben.device,
                number: 99,
            },
            covers,
            purpose,
        ),
        coven_format::sequence::SlotHeader {
            device: ben.device,
            claim: 99,
            author: ben.identity.member(),
            after: 0,
        },
    )
}

/// An announcement counts only if its coverage is no lower than what its
/// audience already announced and no lower than the latest raise or reset's
/// entry; equal coverage counts, and the later slot is the one used. An
/// honest device recaptures a stale snapshot before claiming (so only a
/// stale claim already on its way reaches this rule), hence the rule is
/// asked about the history a device holds (§16.2, §16.3).
#[tokio::test]
async fn an_announcement_counts_only_at_or_above_the_coverage_and_the_latest_reset() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the snapshot").await;
    ana.retention.pass().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let covers = ana.history.lock().await.history().announcements[&announced].covers;
    let allowed = |history: &coven_sync_objects::history::History, covers: u64| {
        let (announcement, header) =
            announcement_by(&ben, covers, coven_format::sequence::Purpose::Ordinary);
        history.announcement_allowed(coven_merge::slot(1_000), &header, &announcement)
    };
    let history = ana.history.lock().await.history().clone();
    assert!(allowed(&history, covers), "equal coverage counts");
    assert!(allowed(&history, covers + 1));
    assert!(!allowed(&history, covers - 1), "lower coverage does not");

    ana.operations.reset(coven_merge::Audience::Store).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    let entry = history.boundaries.last().unwrap().boundary.entry().get();
    assert!(allowed(&history, entry), "covering the reset's entry counts");
    assert!(!allowed(&history, entry - 1), "covering less than the reset does not");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Of two announcements with the same coverage, the later one is the one a
/// reload uses (§16.2).
#[tokio::test]
async fn of_two_announcements_with_equal_coverage_a_reload_uses_the_later() {
    // Ben's file is whole, and Ana's has the slots after the last snapshot's.
    // She announces hers first.
    let (group, ana, ben, covers, operation) = ben_with_an_unannounced_whole_file().await;
    let first = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.retention.retry_pending_operation(operation).await.unwrap();
    ben.retention.pass().await.unwrap();
    let (later, bodies) = {
        let session = ben.history.lock().await;
        let counted: Vec<_> = session
            .history()
            .announcements
            .iter()
            .map(|(slot, announcement)| (*slot, announcement.covers))
            .collect();
        assert_eq!(counted.len(), 3, "{counted:?}");
        assert_eq!(counted[1], (first, covers));
        assert_eq!(counted[2].1, covers);
        let paths: Vec<_> = session
            .history()
            .announcements
            .values()
            .map(|announcement| {
                coven_sync_objects::snapshot_object::path(
                    group.store,
                    &coven_format::test_utils::newest_file(announcement),
                )
                .unwrap()
            })
            .collect();
        (counted[2].0, paths)
    };
    assert!(later > first);
    let before = ben.storage.request_trace().len();
    ben.sequence.reload_from_snapshot().await.unwrap();
    let read: Vec<_> = ben.storage.request_trace()[before..]
        .iter()
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, ..)
                if path.snapshot_file_id().is_some() =>
            {
                Some(path.clone())
            }
            _ => None,
        })
        .collect();
    assert!(!read.is_empty());
    assert!(read.iter().all(|path| *path == bodies[2]), "{read:?}");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana's reset and Ben's ordinary snapshot cover the same slot, and hers is
/// announced first. Her entry's claim fails until his announcement has passed
/// grace. Her open operation keeps its body, so the entry that lands later
/// names one every device can load. Once an ordinary snapshot covers the entry,
/// passes grace and the floor names it, she deletes the body (§16.6).
#[tokio::test]
async fn a_waiting_reset_keeps_its_body_past_a_newer_announcement_of_equal_coverage() {
    use coven_merge::Audience;
    let (group, ana, ben, covers, ben_operation) = ben_with_an_unannounced_snapshot().await;
    let refuse = |slot: u64| Faults {
        create_failures: [(
            ObjectPath::slot(group.store, slot.try_into().unwrap()),
            (StorageFailure::ProviderUnavailable, 503),
        )]
        .into(),
        ..Faults::none()
    };
    group.storage.set_faults(refuse(covers + 2)).await;
    assert!(ana.operations.reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == coven_database::operation_kind::SEQUENCE)
        .expect("her entry waits")
        .id;
    ben.retention.retry_pending_operation(ben_operation).await.unwrap();
    let body = {
        let session = ben.history.lock().await;
        let announced = &session.history().announcements;
        let counted: Vec<_> = announced
            .iter()
            .map(|(slot, announcement)| {
                (slot.get(), announcement.covers, announcement.files()[0].device)
            })
            .collect();
        assert_eq!(counted, [(covers + 1, covers, ana.device), (covers + 2, covers, ben.device)]);
        let waiting =
            coven_format::test_utils::newest_file(&announced[&coven_merge::slot(covers + 1)]);
        coven_sync_objects::snapshot_object::path(group.store, &waiting).unwrap()
    };

    pass_grace(&group);
    group.storage.set_faults(refuse(covers + 3)).await;
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(sequence_operations(&ana).await, 1);
    assert!(group.storage.status(&body).await.unwrap().is_some(), "her open operation's body");

    group.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert_eq!(sequence_operations(&ana).await, 0);
    let entry = ana.history.lock().await.history().boundaries.last().unwrap().boundary.entry();
    assert_eq!(entry.get(), covers + 3);
    for device in [&ana, &ben] {
        device.retention.pass().await.unwrap();
        assert!(device.database.applied_slot().await.unwrap() >= entry.get());
    }

    // Her file is whole, and takes the place of the reset's.
    group.age_snapshot_files();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group.clock.advance(coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    assert!(group.storage.status(&body).await.unwrap().is_none(), "the floor covers the entry");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// A snapshot larger than the provider's single-request limit goes up in
/// parts, never as one create at its path, and a device reloading from it
/// reads the same rows (§20.6).
#[tokio::test]
async fn a_snapshot_past_the_single_request_limit_goes_up_in_parts() {
    use coven_storage::test_utils::{MemoryRequest, MemoryStorage};
    let mut group = RetentionGroup::new();
    group.storage = MemoryStorage::builder()
        .clock(group.clock.clone())
        .transfer_limits(64 * 1024, 64 * 1024)
        .build()
        .unwrap();
    let (ana, ben) = group.admitted().await;
    ana.database
        .write(move |sql| {
            for i in 0..30u32 {
                let title: String = (0..4096u32)
                    .map(|n| char::from(b'a' + ((n * 7 + i * 13) % 26) as u8))
                    .collect();
                sql.execute("INSERT INTO notes VALUES(?1,?2)", (i.to_string(), title))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    let before = ana.storage.request_trace().len();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let trace = ana.storage.request_trace().split_off(before);
    let body = {
        let session = ana.history.lock().await;
        coven_sync_objects::snapshot_object::path(
            group.store,
            &coven_format::test_utils::newest_file(&session.history().announcements[&announced]),
        )
        .unwrap()
    };
    assert!(group.storage.status(&body).await.unwrap().unwrap().size > 64 * 1024);
    assert!(
        !trace
            .iter()
            .any(|request| matches!(request, MemoryRequest::Create(path) if *path == body)),
        "{trace:?}"
    );
    assert!(trace.contains(&MemoryRequest::Other("begin_upload")), "{trace:?}");
    assert!(trace.contains(&MemoryRequest::Other("finish_upload")), "{trace:?}");
    ben.retention.pass().await.unwrap();
    ben.sequence.reload_from_snapshot().await.unwrap();
    assert_eq!(rows(&ben.database).await, rows(&ana.database).await);
    assert_eq!(rows(&ben.database).await.len(), 30);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// An announcement counts only if its breaking version is one its audience
/// has reached: no higher than the version the audience was raised to by its
/// coverage, zero before any raise, and for a raise's own snapshot no higher
/// than the version it raises to. Otherwise a floor could name a snapshot a
/// device on the old app can't read. A device's own snapshots name the newest
/// breaking migration it ran (§16.3).
#[tokio::test]
async fn an_announcement_counts_only_at_a_breaking_version_its_audience_reached() {
    use coven_format::sequence::Purpose;
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the raise").await;
    ana.retention.pass().await.unwrap();
    let before = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let allowed =
        async |ana: &RetentionDevice, ben: &RetentionDevice, breaking_version, purpose| {
            let history = ana.history.lock().await.history().clone();
            let covers = ana.database.applied_slot().await.unwrap();
            let (announcement, header) = announcement_by(ben, covers, purpose);
            let announcement =
                coven_format::sequence::SnapshotAnnouncement { breaking_version, ..announcement };
            history.announcement_allowed(coven_merge::slot(1_000), &header, &announcement)
        };
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&before].breaking_version, 0);
    assert!(allowed(&ana, &ben, 0, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 2, Purpose::Ordinary).await, "no raise yet");
    assert!(!allowed(&ana, &ben, 2, Purpose::Reset).await, "no raise yet");
    assert!(allowed(&ana, &ben, 2, Purpose::Raise(2)).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Raise(2)).await);

    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    assert!(allowed(&ana, &ben, 2, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Reset).await);
    let after = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&after].breaking_version, 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana makes Garden after her app reached breaking version 2. Her raise
/// covered only the audiences she read then, so nothing raises Garden: it
/// starts at the breaking version her creation entry records, and her Garden
/// snapshot at version 2 counts (§15.5, §16.3).
#[tokio::test]
async fn a_circle_made_after_its_makers_migration_counts_snapshots_at_its_base() {
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Circle(garden)).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&announced].breaking_version, 2);
    assert!(!history.state.schema.contains_key(&coven_merge::Audience::Circle(garden)));
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// A refusal judges the stored snapshot, not one read of it (§19.1). Ben's
/// reload reads Ana's store snapshot with one byte changed on the way, in its
/// signed prefix or in its body: the prefix's kept bytes, or the body's
/// digest, disagree with a second read, so the reload fails as a read with
/// `Corrupted` and records no refusal, and his next reload loads it.
async fn a_byte_changed_on_the_way_is_read_again(prefix: bool) {
    use coven_storage::test_utils::{Faults, Garble};

    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "in the snapshot").await;
    ana.retention.pass().await.unwrap();
    let slot = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.retention.pass().await.unwrap();
    let snapshot = coven_format::test_utils::newest_file(
        &ben.history.lock().await.history().announcements[&slot],
    );
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    // Whatever of the prefix Ben's pass kept goes, so the reload reads it.
    if let Some(kept) =
        coven_sync_base::object_input::ObjectInput::retained(ben.database(), &path).await.unwrap()
    {
        kept.discard().await.unwrap();
    }
    let at = if prefix { 0 } else { size - 1 };
    let garbled = [(path.clone(), Garble { at, reads: 1 })].into();
    group.storage.set_faults(Faults { garbled_reads: garbled, ..Faults::none() }).await;
    let failed = ben.sequence.reload_from_snapshot().await.unwrap_err();
    assert!(
        matches!(&failed, coven_sync_base::SyncError::Storage(error)
                if error.failure() == StorageFailure::Corrupted),
        "{failed:?}"
    );
    let pending = ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(
        pending
            .iter()
            .all(|record| !matches!(record.reason, coven_sync_base::PendingReason::Refused(_))),
        "{pending:?}"
    );
    ben.sequence.reload_from_snapshot().await.unwrap();
    assert_eq!(rows(&ben.database).await.len(), 1);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_byte_changed_on_the_way_is_read_again;
    a_snapshot_prefix_changed_on_the_way_is_read_again_not_refused(true);
    a_snapshot_body_changed_on_the_way_is_read_again_not_refused(false);
}
