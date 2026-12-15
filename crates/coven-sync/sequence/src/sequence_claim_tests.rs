use crate::test_support::sequence::{insert, rows, SequenceDevice, SequenceGroup};
use coven_database::DbError;
use coven_format::admin::StoreChange;
use coven_foundation::clock::Clock;
use coven_storage::{test_utils::Faults, ObjectPath, Storage};
use coven_sync_base::{Refusal, SequenceStatus, SyncError, SyncFailure};

#[tokio::test]
async fn a_lost_create_reply_settles_exact_bytes_without_a_second_slot() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.database(), "a", "one").await;
    ana.storage.set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
    assert!(matches!(ana.sequence.pass().await, Err(SyncError::Storage(_))));
    assert!(ana.database().current_claim().await.unwrap().is_some());
    ana.sequence.pass().await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), 2);
    assert!(ana.database().current_claim().await.unwrap().is_none());
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 3.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    ana.database().close().await.unwrap();
}

/// Queued writes leave the queue only once their claim is settled and the
/// state that consumed them is committed: a claim whose reply is lost leaves
/// them queued, and settling it applies them once (§6.3).
#[tokio::test]
async fn queued_writes_leave_the_queue_only_once_their_claim_settles() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    let ben = group.reader(&ana).await;
    group.create(&ana).await;
    ana.sequence.pass().await.unwrap();
    insert(&ana.database(), "a", "one").await;
    insert(&ana.database(), "b", "two").await;
    let queued = ana.database().test_queued_writes().await.unwrap().len();
    assert!(queued >= 2);
    ana.storage.set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
    assert!(matches!(ana.sequence.pass().await, Err(SyncError::Storage(_))));
    assert_eq!(ana.database().test_queued_writes().await.unwrap().len(), queued);

    ana.sequence.pass().await.unwrap();
    assert!(ana.database().test_queued_writes().await.unwrap().is_empty());
    ben.sequence.pass().await.unwrap();
    let expected = [("a".into(), "one".into()), ("b".into(), "two".into())];
    assert_eq!(rows(&ana.database()).await, expected);
    assert_eq!(rows(&ben.database()).await, expected);
    assert!(ana.database().lost_values().await.unwrap().is_empty());
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn contending_writes_slots_apply_the_winner_and_claim_the_next_slot() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let ben = group.laptop(&ana).await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    let contested = ana.database().applied_slot().await.unwrap() + 1;
    let counter = ana.database().claim_counter().await.unwrap();
    insert(&ana.database(), "ana", "second").await;
    insert(&ben.database(), "ben", "first").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let ben_first = async {
        observed.await.unwrap();
        ben.sequence.pass().await.unwrap();
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ana.sequence.pass(), ben_first);
    result.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), contested + 1);
    assert_eq!(
        ana.database().claim_counter().await.unwrap(),
        counter + 1,
        "contention keeps the claim number"
    );
    assert!(ana.database().current_claim().await.unwrap().is_none());
    ben.sequence.pass().await.unwrap();
    let rows_ben = rows(&ben.database()).await;
    assert_eq!(rows(&ana.database()).await, rows_ben);
    assert_eq!(rows_ben, [("ana".into(), "second".into()), ("ben".into(), "first".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn equal_claim_numbers_from_two_copies_at_one_slot_are_not_contention() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let (ana, copy) = group.copy(ana).await;
    insert(&ana.database(), "a", "original").await;
    insert(&copy.database(), "b", "copy").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let copy_first = async {
        observed.await.unwrap();
        copy.sequence.pass().await.unwrap();
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ana.sequence.pass(), copy_first);
    assert!(matches!(result, Err(SyncError::DeviceIdInUse(_))), "{result:?}");
    assert!(matches!(
        &*ana.sequence.history.state.subscribe().borrow(),
        SequenceStatus::Stopped(SyncFailure::DeviceIdInUse(_))
    ));
    for device in [&ana, &copy] {
        device.database().close().await.unwrap();
    }
}

/// Ana's library holds `notes` notes, and she writes one more while Ben's
/// edit arrives. How many rows applying Ben's slot kept aside or put back.
async fn rows_rebuilt_beside_an_unsent_write(notes: usize) -> usize {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let ben = group.laptop(&ana).await;
    ana.sequence.pass().await.unwrap();
    ana.sequence
        .history
        .database
        .write(move |sql| {
            for note in 0..notes {
                sql.execute("INSERT INTO notes VALUES(?1,'library')", [format!("note {note:03}")])?;
            }
            Ok(())
        })
        .await
        .unwrap();
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    insert(&ana.database(), "unsent", "Ana's").await;
    ben.sequence
        .history
        .database
        .write(|sql| {
            sql.execute("UPDATE notes SET title='edited' WHERE id='note 001'", [])?;
            Ok(())
        })
        .await
        .unwrap();
    ben.sequence.pass().await.unwrap();
    ana.work.take();
    ana.sequence.pass().await.unwrap();
    let rebuilt = ana.work.take().published_rows;
    let titles = rows(&ana.database()).await;
    assert!(titles.contains(&("note 001".into(), "edited".into())));
    assert!(titles.contains(&("unsent".into(), "Ana's".into())));
    assert_eq!(titles.len(), notes + 1);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
    rebuilt
}

/// Applying a slot beside an unsent write keeps aside and puts back only the
/// rows the slot and the write reach, so it costs the same in a library of
/// 200 notes as in one of 2 (§6.2).
#[tokio::test]
async fn a_slot_applied_beside_an_unsent_write_rebuilds_only_the_rows_they_reach() {
    assert_eq!(
        rows_rebuilt_beside_an_unsent_write(200).await,
        rows_rebuilt_beside_an_unsent_write(2).await
    );
}

/// Ana's library holds `notes` notes. She writes one more, and her app writes
/// the next while the pass that sends the first waits on its slot's create,
/// as an import's next write lands during the pass sending the one before.
/// How many rows applying her own slot kept aside or put back.
async fn rows_rebuilt_as_the_next_write_lands(notes: usize) -> usize {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    ana.sequence
        .history
        .database
        .write(move |sql| {
            for note in 0..notes {
                sql.execute("INSERT INTO notes VALUES(?1,'library')", [format!("note {note:04}")])?;
            }
            Ok(())
        })
        .await
        .unwrap();
    ana.sequence.pass().await.unwrap();
    insert(&ana.database(), "sent", "first").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    ana.work.take();
    let next = async {
        observed.await.unwrap();
        insert(&ana.database(), "next", "second").await;
        resume.send(()).unwrap();
    };
    let (sent, ()) = tokio::join!(ana.sequence.pass(), next);
    sent.unwrap();
    let rebuilt = ana.work.take().published_rows;
    let titles = rows(&ana.database()).await;
    assert!(titles.contains(&("sent".into(), "first".into())));
    assert!(titles.contains(&("next".into(), "second".into())));
    assert_eq!(titles.len(), notes + 2);
    ana.database().close().await.unwrap();
    rebuilt
}

/// A device applying its own slot while its next write waits keeps aside
/// only that write's rows, so an import's pass costs the same in a library of
/// 2,000 notes as in one of 2. Keeping every row aside instead made each such
/// slot rebuild the whole store, and the slower pass made the next write land
/// during the next pass too: the import stalled (§6.2).
#[tokio::test]
async fn a_slot_applied_as_the_next_write_lands_rebuilds_only_the_rows_it_reaches() {
    assert_eq!(
        rows_rebuilt_as_the_next_write_lands(2_000).await,
        rows_rebuilt_as_the_next_write_lands(2).await
    );
}

/// An installation of `identity` in `group` whose notes each belong to a
/// folder, removed with it.
async fn folders_device(
    group: &SequenceGroup,
    identity: coven_crypto::MemberIdentity,
) -> SequenceDevice {
    use coven_database::{DatabaseBuilder, Migration, RowIdentity, SyncedTable};
    let (temp, directory) = group.directory();
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![
            SyncedTable::new("folders", RowIdentity::SharedKey),
            SyncedTable::new("notes", RowIdentity::SharedKey),
        ])
        .migrations(vec![Migration::addition(
            1,
            "folders",
            "CREATE TABLE folders(id TEXT NOT NULL PRIMARY KEY);
             CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,
               folder TEXT NOT NULL REFERENCES folders(id) ON DELETE CASCADE)",
        )])
        .open()
        .await
        .unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

async fn write(db: &coven_database::StoreDatabase, statement: &'static str) {
    db.write(move |sql| {
        sql.execute(statement, [])?;
        Ok(())
    })
    .await
    .unwrap();
}

/// What a device's database holds: its notes, and its lost values.
async fn folders_state(db: &coven_database::StoreDatabase) -> (Vec<(String, String)>, String) {
    let notes = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query("SELECT id,title FROM notes ORDER BY id", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?)
        })
        .await
        .unwrap();
    let mut lost: Vec<String> =
        db.lost_values().await.unwrap().iter().map(|lost| format!("{lost:?}")).collect();
    lost.sort();
    (notes, lost.join("\n"))
}

/// Ana deletes the "drafts" folder and hasn't sent it yet when Ben's note
/// in that folder arrives: with her delete over it, his note goes with the
/// folder. Then Ben's edit of the note arrives, her delete still unsent. The
/// removal changed only the note's app row, so the note's records are the
/// slots' when his edit applies, and once her delete goes out both devices
/// hold the same notes and lost values (§6.2).
#[tokio::test]
async fn a_slot_changes_a_row_an_unsent_removal_reached() {
    let group = SequenceGroup::new();
    let identity = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(coven_foundation::id_source::IdSource::new_id(
            group.ids.as_ref(),
        )),
        coven_format::test_utils::keys_from_seed(1),
    );
    let ana = folders_device(&group, identity.clone()).await;
    group.create(&ana).await;
    let ben = folders_device(&group, identity).await;
    ben.land_change(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
        .await
        .unwrap();
    write(&ana.database(), "INSERT INTO folders VALUES('drafts')").await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    write(&ana.database(), "DELETE FROM folders WHERE id='drafts'").await;
    write(&ben.database(), "INSERT INTO notes VALUES('plan','first','drafts')").await;
    ben.sequence.pass().await.unwrap();
    // Ana applies each of Ben's slots while her delete waits: sending it
    // fails.
    let refuse_next_slot = || async {
        let next = ben.database().applied_slot().await.unwrap() + 1;
        let mut faults = coven_storage::test_utils::Faults::none();
        faults.create_failures.insert(
            ObjectPath::slot(group.store, next.try_into().unwrap()),
            (coven_storage::StorageFailure::PermissionDenied, 403),
        );
        ana.storage.set_faults(faults).await;
    };
    refuse_next_slot().await;
    assert!(ana.sequence.pass().await.is_err());
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    write(&ben.database(), "UPDATE notes SET title='second' WHERE id='plan'").await;
    ben.sequence.pass().await.unwrap();
    refuse_next_slot().await;
    assert!(ana.sequence.pass().await.is_err());
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        ben.database().applied_slot().await.unwrap()
    );
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    assert!(folders_state(&ana.database()).await.0.is_empty());
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    ana.sequence.pass().await.unwrap();
    assert_eq!(folders_state(&ana.database()).await, folders_state(&ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A slot the provider refuses to publish for its size, a copy past the
/// profile's single-copy limit, fails the pass naming the limit; the writes
/// stay queued with their bytes and go out once storage takes the slot
/// (§20.6).
#[tokio::test]
async fn a_slot_past_the_providers_copy_limit_waits_naming_copy_too_large() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let refused = ObjectPath::slot(group.store, next.try_into().unwrap());
    ana.storage
        .set_faults(Faults {
            create_failures: [(
                refused.clone(),
                (coven_storage::StorageFailure::CopyTooLarge { size: 9, limit: 5 }, 400),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    insert(ana.database(), "big", "queued note").await;

    let error = ana.sequence.pass().await.unwrap_err();
    assert!(
        matches!(&error, SyncError::Storage(source)
            if source.failure() == (coven_storage::StorageFailure::CopyTooLarge { size: 9, limit: 5 })),
        "{error:?}"
    );
    assert_eq!(ana.database().waiting_snapshot_headers().await.unwrap().len(), 1);
    assert!(ana.storage.status(&refused).await.unwrap().is_none());

    ana.storage.set_faults(Faults::none()).await;
    ana.sequence.pass().await.unwrap();
    assert!(ana.database().waiting_snapshot_headers().await.unwrap().is_empty());
    assert!(ana.storage.status(&refused).await.unwrap().is_some());
    ana.database().close().await.unwrap();
}

/// A writes slot above the provider's single-request limit uploads in parts
/// and becomes visible only when complete: while a later part is held, the
/// slot's path has no object and another device finds no new slot (§6.3).
#[tokio::test]
async fn a_large_writes_slot_is_visible_only_once_complete() {
    let mut group = SequenceGroup::new();
    group.storage = coven_storage::test_utils::MemoryStorage::builder()
        .clock(group.clock.clone())
        .transfer_limits(256, 128)
        .build()
        .unwrap();
    let ana = group.device(1).await;
    let ben = group.reader(&ana).await;
    group.create(&ana).await;
    ben.sequence.pass().await.unwrap();
    let slot = ana.database().applied_slot().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
    let title: &'static str = Box::leak("x".repeat(1000).into_boxed_str());
    insert(ana.database(), "big", title).await;

    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    group.storage.gate_parts(gate.clone()).await;
    let traced = ana.storage.request_trace().len();
    let mut requests = ana.storage.subscribe_requests();
    let sending = tokio::spawn({
        let sequence = ana.sequence.clone();
        async move { sequence.pass().await }
    });
    let part = coven_storage::test_utils::MemoryRequest::Other("upload_part");
    let parts = || ana.storage.request_trace()[traced..].iter().filter(|r| **r == part).count();
    // The first part is stored; the second is held with its bytes taken.
    for held in 1..=2 {
        // Each request is traced before it is counted, so the trace holds
        // every request the count has heard of.
        let arrived = async {
            while parts() < held {
                requests.changed().await.unwrap();
            }
        };
        coven_foundation::clock::within(arrived).await.expect("a part reaches storage");
        assert_eq!(parts(), held, "the slot is sent in parts");
        if held == 1 {
            gate.add_permits(1);
        }
    }
    assert!(group.storage.status(&path).await.unwrap().is_none());
    ben.sequence.pass().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), slot - 1);
    assert!(rows(ben.database()).await.is_empty());

    gate.add_permits(64);
    sending.await.unwrap().unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    ben.sequence.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, [("big".into(), title.into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana's large note goes up in parts. Its claim records the plan of its
/// upload at the slot, and then a provider cooldown, which another request
/// met meanwhile, refuses the first part before anything is sent: the plan
/// stays unmarked. Once the cooldown has passed, the next pass sends the
/// claim from its plan at the slot, which no device owns (§17.9, Appendix
/// E.10).
#[tokio::test]
async fn a_claim_refused_before_its_first_part_goes_on_from_its_plan() {
    use coven_storage::test_utils::MemoryRequest;
    let mut group = SequenceGroup::new();
    group.storage = coven_storage::test_utils::MemoryStorage::builder()
        .clock(group.clock.clone())
        .transfer_limits(256, 128)
        .build()
        .unwrap();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let slot = ana.database().applied_slot().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
    let title: &'static str = Box::leak("x".repeat(1000).into_boxed_str());
    insert(ana.database(), "big", title).await;

    let (started, planning) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group.storage.hold_next_request_of(MemoryRequest::Other("begin_upload"), started, held).await;
    let sending = tokio::spawn({
        let sequence = ana.sequence.clone();
        async move { sequence.pass().await }
    });
    coven_foundation::clock::within(planning).await.expect("the claim plans").unwrap();
    ana.storage
        .set_faults(Faults {
            fail_next: 1,
            failure: coven_storage::StorageFailure::RateLimited,
            retry_after: Some(60),
            ..Faults::none()
        })
        .await;
    ana.storage.status(&path).await.unwrap_err();
    resume.send(()).unwrap();
    let refused = sending.await.unwrap().unwrap_err();
    assert!(
        matches!(&refused, SyncError::Storage(error)
            if error.failure() == coven_storage::StorageFailure::RateLimited),
        "{refused:?}"
    );
    assert!(group.storage.unfinished_uploads().await.is_empty(), "nothing started");

    group.clock.set(group.clock.now() + std::time::Duration::from_secs(60));
    ana.sequence.pass().await.unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert_eq!(ana.database().applied_slot().await.unwrap(), slot);
    assert_eq!(rows(ana.database()).await, [("big".into(), title.into())]);
    ana.database().close().await.unwrap();
}

/// The first device applies slot 1 when it creates the store, so its writes
/// before storage was set up read through it and are checked against slot 1's
/// record of the store's creation; a write reading nothing is refused for
/// every device (§7.1).
#[tokio::test]
async fn the_first_devices_writes_before_storage_read_through_the_creation() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    ana.sequence.decide_creation("sequence tests", "Ana", vec![], &group.ring).await.unwrap();
    insert(ana.database(), "offline", "before storage").await;
    group.create(&ana).await;
    let ben = group.laptop(&ana).await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, [("offline".into(), "before storage".into())]);
    assert_eq!(rows(ana.database()).await, rows(ben.database()).await);

    let history = ana.sequence.history.lock().await.history().clone();
    let first = history.added(ana.sequence.history.device).expect("slot 1 registers the first device");
    assert_eq!(first, 1);
    let (member, _) =
        history.owner(ana.sequence.history.device, first).expect("it writes once it read slot 1");
    assert_eq!(member, ana.identity.member());
    assert!(matches!(history.owner(ana.sequence.history.device, 0), Err(Refusal::NotAuthorized)));
    assert!(matches!(history.owner(ben.sequence.history.device, 0), Err(Refusal::NotAuthorized)));
    // Once the device has been added, reading slot 1 is enough for its own.
    assert!(history
        .owner(ben.sequence.history.device, history.added(ben.sequence.history.device).unwrap())
        .is_ok());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
