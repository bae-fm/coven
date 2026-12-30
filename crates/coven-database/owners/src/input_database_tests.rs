use super::*;
use crate::test_support::TestStore;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_format::{path::ObjectPath, value::Slot};
use coven_foundation::clock::HANG_GUARD;

/// A test's name for an object as a valid path in the test store; a path
/// already is one.
fn named(name: &str) -> String {
    if ObjectPath::parse(name).is_ok() {
        return name.to_owned();
    }
    let id = name.bytes().fold(0u128, |id, byte| id * 257 + u128::from(byte));
    ObjectPath::file(
        crate::test_support::store_id(),
        DeviceId(1),
        ObjectId(uuid::Uuid::from_u128(id)),
    )
    .as_str()
    .to_owned()
}

async fn input(db: &StoreDatabase, path: &str, version: u8, replaceable: bool) -> RetainedInput {
    db.observe_input(named(path), vec![version], vec![version], replaceable).await.unwrap().unwrap()
}

#[tokio::test]
async fn ranges_facts_and_uncertainty_survive_reopen_and_explicit_eviction() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let first = input(&db, "write", 1, false).await;
    first.keep_range(0, vec![1, 2, 3, 4]).await.unwrap();
    let unreadable = FileEvidence::Unproven(BTreeSet::from([
        (
            coven_merge::Audience::Circle(coven_foundation::id_source::CircleId(
                uuid::Uuid::from_u128(4),
            )),
            coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(5)),
        ),
        (
            coven_merge::Audience::Store,
            coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(6)),
        ),
    ]));
    first.keep_files(unreadable.clone()).await.unwrap();
    db.close().await.unwrap();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let first = input(&db, "write", 1, false).await;
    let clipped = first.ranges(1, 3).await.unwrap();
    assert_eq!((clipped[0].offset, clipped[0].bytes.as_slice()), (1, &[2, 3][..]));
    assert_eq!(first.files().await.unwrap(), Some(unreadable.clone()));
    first.release_ranges().await.unwrap();
    assert_eq!(
        db.set_input_budget(3).await.unwrap(),
        InputBudget { maximum: 3, retained: 0, evicted: 4 }
    );
    let first = input(&db, "write", 1, false).await;
    assert!(first.ranges(0, 4).await.unwrap().is_empty());
    assert_eq!(first.files().await.unwrap(), Some(unreadable.clone()));
    first.keep_range(1, vec![2, 3]).await.unwrap();
    assert_eq!(db.input_budget().await.unwrap().retained, 2);
    // Each new verdict replaces the previous one whole: no unopened part or
    // reference of an earlier verdict survives it.
    let files = BTreeSet::from([(DeviceId(5), ObjectId(uuid::Uuid::from_u128(6)))]);
    for evidence in [
        FileEvidence::Complete(files.clone()),
        unreadable.clone(),
        FileEvidence::Complete(BTreeSet::new()),
    ] {
        first.keep_files(evidence.clone()).await.unwrap();
        assert_eq!(first.files().await.unwrap(), Some(evidence));
    }
}

#[tokio::test]
async fn replacement_invalidates_only_its_path_and_immutable_changes_preserve_evidence() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let write = input(&db, "write", 1, false).await;
    write.keep_range(0, vec![1]).await.unwrap();
    assert!(db.observe_input(named("write"), vec![2], vec![2], false).await.unwrap().is_none());
    let peer = input(&db, "peer", 1, true).await;
    peer.keep_range(0, vec![2]).await.unwrap();
    let peer = input(&db, "peer", 2, true).await;
    assert!(peer.ranges(0, 1).await.unwrap().is_empty());
    assert_eq!(write.ranges(0, 1).await.unwrap()[0].bytes, [1]);
    assert_eq!(db.input_budget().await.unwrap().retained, 1);
    assert_eq!(
        db.input_budget().await.unwrap().evicted,
        0,
        "a superseded revision is not eviction work"
    );
}

#[tokio::test]
async fn eviction_keeps_authenticated_file_references() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let input = input(&db, "snapshot", 1, false).await;
    let files = BTreeSet::from([(DeviceId(5), ObjectId(uuid::Uuid::from_u128(6)))]);
    input.keep_files(FileEvidence::Complete(files.clone())).await.unwrap();
    input.keep_range(0, vec![1, 2]).await.unwrap();
    input.release_ranges().await.unwrap();
    db.set_input_budget(0).await.unwrap();
    let input = self::input(&db, "snapshot", 1, false).await;
    assert_eq!(input.files().await.unwrap(), Some(FileEvidence::Complete(files)));
}

#[tokio::test]
async fn unchanged_observations_and_facts_take_no_writer_or_transaction() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let saved = input(&db, "write", 1, false).await;
    saved.keep_range(0, vec![1, 2]).await.unwrap();
    let unread = FileEvidence::Unproven(BTreeSet::from([(
        coven_merge::Audience::Store,
        coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(6)),
    )]));
    saved.keep_files(unread.clone()).await.unwrap();
    let work = crate::test_utils::WorkCounter::new();
    db.test_track_work(work.clone()).await.unwrap();
    for _ in 0..3 {
        let saved = input(&db, "write", 1, false).await;
        assert_eq!(saved.ranges(0, 2).await.unwrap()[0].bytes, [1, 2]);
        saved.keep_files(unread.clone()).await.unwrap();
    }
    assert_eq!(work.take(), crate::test_utils::WorkCounts::default());
}

#[tokio::test]
async fn input_connections_take_covens_checkpoint_sync() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let syncs = |connection: &StoreSql, _: &StoreCall<'_>| -> Result<(bool, bool), DbError> {
        let settings = connection.sqlite_settings()?;
        Ok((settings.fullfsync, settings.checkpoint_fullfsync))
    };
    // Coven's own checkpoint sync on macOS and iOS (§3); SQLite's off elsewhere.
    let expected = (false, cfg!(any(target_os = "macos", target_os = "ios")));
    let read = db.call(move |inner| inner.inputs.read(syncs)).await.unwrap();
    let written = db.call(move |inner| inner.inputs.write(syncs)).await.unwrap();
    assert_eq!((read, written), (expected, expected));
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_failed_range_commit_preserves_prior_ranges_and_budget() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let input = input(&db, "write", 1, false).await;
    input.keep_range(0, vec![1, 2]).await.unwrap();
    db.call(|inner| inner.inputs.write(|db, _| Ok(db.batch("CREATE TRIGGER refuse_input AFTER INSERT ON _coven_input_ranges BEGIN SELECT RAISE(ABORT,'input failed'); END")?))).await.unwrap();
    let before = db.input_budget().await.unwrap();
    assert!(input.keep_range(2, vec![3, 4]).await.is_err());
    assert_eq!(db.input_budget().await.unwrap(), before);
    assert_eq!(input.ranges(0, 4).await.unwrap()[0].bytes, [1, 2]);
    db.call(|inner| inner.inputs.write(|db, _| Ok(db.batch("DROP TRIGGER refuse_input")?)))
        .await
        .unwrap();
    input.keep_range(2, vec![3, 4]).await.unwrap();
    assert_eq!(db.input_budget().await.unwrap().retained, 4);
}

#[tokio::test]
async fn budget_exhaustion_preserves_pending_bytes_and_the_previous_limit() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let retained = input(&db, "waiting-write", 1, false).await;
    retained.keep_range(0, vec![1, 2, 3]).await.unwrap();
    drop(retained);
    db.close().await.unwrap();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let before = db.input_budget().await.unwrap();
    assert!(db.set_input_budget(2).await.is_err());
    assert_eq!(db.input_budget().await.unwrap(), before);
    assert_eq!(
        input(&db, "waiting-write", 1, false).await.ranges(0, 3).await.unwrap()[0].bytes,
        [1, 2, 3]
    );
}

#[tokio::test]
async fn an_active_consumer_protects_previously_released_ranges() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let saved = input(&db, "write", 1, false).await;
    saved.keep_range(0, vec![1]).await.unwrap();
    saved.release_ranges().await.unwrap();
    let reading = input(&db, "write", 1, false).await;
    assert!(matches!(db.set_input_budget(0).await, Err(DbError::InputBudgetExceeded { .. })));
    drop(reading);
    assert_eq!(db.set_input_budget(0).await.unwrap().evicted, 1);
}

#[tokio::test]
async fn range_queries_seek_past_preceding_chunks_and_preserve_gaps() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let input = input(&db, "write", 1, false).await;
    input.write(|db, _,id| {
        for start in (0..100).step_by(2) {
            db.execute("INSERT INTO _coven_input_ranges(object,start,end,bytes) VALUES(?1,?2,?3,X'01')", (id,start,start+1))?;
        }
        let plans = db.query(&format!("EXPLAIN QUERY PLAN {RANGES}"), (id,98,100), |r| r.get::<_,String>(3))?;
        assert!(plans.iter().any(|plan| plan.contains("object=? AND start>? AND start<?")), "{plans:?}");
        Ok(())
    }).await.unwrap();
    let ranges = input.ranges(97, 100).await.unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!((ranges[0].offset, ranges[0].bytes.as_slice()), (98, &[1][..]));
    input.keep_range(97, vec![2]).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_commits_do_not_wait_for_the_application_writer() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let input = input(&db, "write", 1, false).await;
    let (entered, wait_entered) = tokio::sync::oneshot::channel();
    let (release, wait_release) = std::sync::mpsc::channel();
    let writer = db.clone();
    let writing = tokio::spawn(async move {
        writer
            .write(move |_| {
                entered.send(()).unwrap();
                wait_release.recv_timeout(HANG_GUARD).unwrap();
                Ok(())
            })
            .await
    });
    wait_entered.await.unwrap();
    let retained = tokio::time::timeout(HANG_GUARD, input.keep_range(0, vec![1, 2])).await;
    release.send(()).unwrap();
    writing.await.unwrap().unwrap();
    retained.expect("input persistence waited for the application writer").unwrap();
}

#[tokio::test]
async fn eviction_removes_a_completed_inputs_whole_prefix() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let saved = input(&db, "write", 1, false).await;
    saved.keep_range(0, vec![1, 2]).await.unwrap();
    saved.keep_range(2, vec![3, 4]).await.unwrap();
    saved.release_ranges().await.unwrap();
    let budget = db.set_input_budget(3).await.unwrap();
    assert_eq!((budget.retained, budget.evicted), (0, 4));
    assert!(input(&db, "write", 1, false).await.ranges(0, 4).await.unwrap().is_empty());
}

#[tokio::test]
async fn local_cursor_reads_inside_the_writer_and_keeps_its_bytes_until_close() {
    use std::io::{Read, Seek, SeekFrom};
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let saved = input(&db, "slot", 1, false).await;
    saved.keep_range(0, vec![1, 2]).await.unwrap();
    saved.keep_received_range(2, vec![3, 4], true).await.unwrap();
    let mut bytes = saved.local_bytes(4).await.unwrap();
    saved.release_ranges().await.unwrap();
    assert!(matches!(db.set_input_budget(0).await, Err(DbError::InputBudgetExceeded { .. })));
    let mut inside = bytes.clone();
    db.write(move |_| {
        inside.seek(SeekFrom::Start(1)).unwrap();
        let mut received = Vec::new();
        inside.read_to_end(&mut received).unwrap();
        assert_eq!(received, [2, 3, 4]);
        Ok(())
    })
    .await
    .unwrap();
    bytes.seek(SeekFrom::End(-1)).unwrap();
    let mut last = [0];
    bytes.read_exact(&mut last).unwrap();
    assert_eq!(last, [4]);
    db.close().await.unwrap();
    bytes.seek(SeekFrom::Start(0)).unwrap();
    assert!(bytes.read(&mut last).is_err());
}

#[tokio::test]
async fn local_cursor_does_not_fill_a_missing_received_range() {
    use std::io::Read;
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let saved = input(&db, "slot", 1, false).await;
    saved.keep_range(2, vec![3, 4]).await.unwrap();
    let mut bytes = saved.local_bytes(4).await.unwrap();
    assert_eq!(bytes.read(&mut [0; 4]).unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
}

#[tokio::test]
async fn a_floor_past_a_slot_forgets_its_record() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let slot = |number: u64| {
        ObjectPath::slot(
            crate::test_support::store_id(),
            std::num::NonZeroU64::new(number).unwrap(),
        )
        .as_str()
        .to_owned()
    };
    let mut held = None;
    for number in 1..=3u64 {
        let saved = input(&db, &slot(number), 1, false).await;
        saved.keep_range(0, vec![number as u8; 2]).await.unwrap();
        saved.release_ranges().await.unwrap();
        if number == 1 {
            held = Some(input(&db, &slot(1), 1, false).await);
        }
    }
    assert_eq!(db.input_budget().await.unwrap().retained, 6);
    db.forget_slot_inputs_below(Slot::new(3).unwrap()).await.unwrap();
    assert_eq!(db.input_budget().await.unwrap().retained, 4);
    assert!(db.retained_observation(slot(2)).await.unwrap().is_none());
    assert!(db.retained_observation(slot(1)).await.unwrap().is_some());
    assert!(db.retained_observation(slot(3)).await.unwrap().is_some());
    drop(held);
    db.forget_slot_inputs_below(Slot::new(3).unwrap()).await.unwrap();
    assert_eq!(db.input_budget().await.unwrap().retained, 2);
    assert!(db.retained_observation(slot(1)).await.unwrap().is_none());
}

/// An observation whose caller stopped waiting records all the same, so
/// forgetting the slot's records waits for it (§19.1).
#[test]
fn forgetting_slots_waits_for_an_observation_its_caller_dropped() {
    // Two blocking threads: the held observation takes one, so the other runs
    // the calls queued after it one at a time, in order.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()
        .unwrap()
        .block_on(async {
            let store = TestStore::new();
            let db = store.builder(vec![], vec![]).open().await.unwrap();
            let slot = Slot::new(3).unwrap();
            let path = ObjectPath::slot(crate::test_support::store_id(), slot.into());
            let path = path.as_str().to_owned();
            let inputs = db.inner.read().unwrap().as_ref().unwrap().inputs.database.clone();
            // Hold the input database's one reader, which an observation asks
            // first.
            let (entered, wait_entered) = std::sync::mpsc::channel();
            let (release, wait_release) = std::sync::mpsc::channel();
            let held = inputs.clone();
            let holder = std::thread::spawn(move || {
                read_local(&held, |_, _| {
                    entered.send(()).unwrap();
                    wait_release.recv_timeout(HANG_GUARD).unwrap();
                    Ok(())
                })
                .unwrap();
            });
            wait_entered.recv_timeout(HANG_GUARD).unwrap();
            let waiting = inputs.read().unwrap().as_ref().unwrap().observe_next_reader_wait();
            let mut observing = Box::pin(db.observe_input(path.clone(), vec![1], vec![1], false));
            tokio::select! {
                biased;
                _ = &mut observing => panic!("the observation had no reader to ask"),
                () = std::future::ready(()) => {}
            }
            tokio::time::timeout(HANG_GUARD, waiting).await.unwrap().unwrap();
            drop(observing);

            let mut forgetting = Box::pin(db.forget_slot_inputs_from(slot));
            tokio::select! {
                biased;
                _ = &mut forgetting => panic!("forgot before the observation recorded"),
                () = std::future::ready(()) => {}
            }
            // A delete that the first poll queued has run once this has.
            db.call(|_| Ok::<_, DbError>(())).await.unwrap();
            tokio::select! {
                biased;
                _ = &mut forgetting => panic!("forgot before the observation recorded"),
                () = std::future::ready(()) => {}
            }
            release.send(()).unwrap();
            forgetting.await.unwrap();
            holder.join().unwrap();
            assert!(db.retained_observation(path).await.unwrap().is_none());
        });
}
