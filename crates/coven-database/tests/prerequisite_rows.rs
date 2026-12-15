//! The rows a write needs before it commits, found through a store's own write.
use coven_database::test_support::TestStore;
use coven_database_base::CommitScope;
use coven_database_domains::store::prerequisite_rows::*;
use coven_foundation::clock::HANG_GUARD;

/// IO `WaitingEvidence`: a wait observes only the rows it names, never the
/// commits of the attempt it began with; other work's commit to its rows
/// while that attempt ran counts at once (`racing_commit_wakes`), as does one
/// from a task the attempt spawned.
#[tokio::test]
async fn a_wait_observes_its_rows_outside_its_attempt() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let operations = [
        db.start_operation(coven_database_domains::NewOperation {
            kind: "first".into(),
            data: vec![],
            started_by: "test".into(),
            pauses_writes: false,
        })
        .await
        .unwrap(),
        db.start_operation(coven_database_domains::NewOperation {
            kind: "second".into(),
            data: vec![],
            started_by: "test".into(),
            pauses_writes: false,
        })
        .await
        .unwrap(),
    ];
    let observe = |number: usize| {
        let db = db.clone();
        let id = operations[number - 7];
        async move {
            let current = db.operation(id).await.unwrap().unwrap();
            db.advance_operation(coven_database_domains::OperationUpdate {
                id,
                previous: current.last_step,
                last_step: current.last_step + 1,
                data: vec![],
            })
            .await
            .unwrap();
        }
    };
    let seven = [PrerequisiteRows::Operation(operations[0])];
    // The attempt changes its own prerequisite: no evidence.
    let attempt = CommitScope::new();
    let commits = db.attempt_commits(attempt);
    coven_database_base::in_commit_scope(attempt, observe(7)).await;
    let mut wait = db.watch_attempt(commits, &seven);
    assert!(!wait.take_changed().unwrap());
    // Another row: no evidence. Its row, by other work: evidence, and the
    // wake resolves.
    observe(8).await;
    assert!(!wait.take_changed().unwrap());
    let wake = wait.changed();
    observe(7).await;
    tokio::time::timeout(HANG_GUARD, wake).await.unwrap();
    assert!(wait.take_changed().unwrap());
    assert!(!wait.take_changed().unwrap());
    // Other work changes it while an attempt runs, or a task the attempt
    // spawned does: the wait is due at once. Another row changing is none.
    let commits = db.attempt_commits(CommitScope::new());
    observe(7).await;
    assert!(db.watch_attempt(commits, &seven).take_changed().unwrap());
    let attempt = CommitScope::new();
    let commits = db.attempt_commits(attempt);
    coven_database_base::in_commit_scope(attempt, async {
        tokio::spawn(observe(7)).await.unwrap()
    })
    .await;
    assert!(db.watch_attempt(commits, &seven).take_changed().unwrap());
    let commits = db.attempt_commits(CommitScope::new());
    observe(8).await;
    assert!(!db.watch_attempt(commits, &seven).take_changed().unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_slot_wait_counts_each_prefix_advance() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let mut wait =
        db.watch_attempt(db.attempt_commits(CommitScope::new()), &[PrerequisiteRows::Slot]);
    let state = db.store_state().await.unwrap();
    db.admin_fixture(
        coven_format::admin::StoreChange::DeleteCircle {
            circle: coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(1)),
        },
        state,
        None,
    )
    .await
    .unwrap();
    assert!(wait.take_changed().unwrap());
    assert!(!wait.take_changed().unwrap());
    db.close().await.unwrap();
}
