//! An explicit reload selects the newest usable snapshot even when a floor
//! names an older one (§16.2), against the Lean model's `selectReload`.

#![cfg(feature = "test-utils")]
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, StorageFailure};
use coven_sync::test_support::group::{insert, rows, Group};
use serde_json::{json, Value};

async fn newest_with_floor(damaged: bool) -> (Value, Value) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    insert(ana.database(), "newer", "after the floor").await;
    ana.sync.pass().await.unwrap();
    let newest = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    // Read without a whole pass: its retention would write a floor naming the
    // newest snapshot, and this floor must still name the older one.
    ben.read_forward().await;
    let ben_history = ben.history().await;
    let [older] = ben.floor().await.unwrap().header.snapshots[..] else {
        panic!("the floor names one store snapshot");
    };
    assert!(older < newest);
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(&ben_history.announcements[&newest]),
    )
    .unwrap();
    let candidates: Vec<_> = ben_history
        .announcements
        .iter()
        .filter(|(_, a)| a.audience == Audience::Store && ben_history.usable(a))
        .map(|(slot, a)| json!({"slot":slot.get(),"audience":0,"covers":a.covers}))
        .collect();
    // Hold both possible selections so the retained operation exposes which
    // announcement the public reload chose, independently of equal final rows.
    let old_path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(&ana.history().await.announcements[&older]),
    )
    .unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [
                (path.clone(), StorageFailure::PermissionDenied),
                (old_path, StorageFailure::PermissionDenied),
            ]
            .into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    let slot = ben.sync.sequence().retained_reload_selection().await;
    assert_eq!(slot, newest, "an existing floor must not select an older body");
    let actual = json!(slot.get());
    ben.storage.set_faults(Faults::none()).await;
    if damaged {
        group.storage.corrupt_byte(&path, 0).await.unwrap();
        assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
        assert!(ben.database().first_operation("sequence-reload").await.unwrap().is_some());
    } else {
        // A later announcement does not replace a selection already journaled.
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ben.sync.sequence().reload_from_snapshot().await.unwrap();
        assert!(ben.database().first_operation("sequence-reload").await.unwrap().is_none());
    }
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
    (json!({"kind":"selectReload","candidates":candidates}), actual)
}

coven_foundation::test_cases! {
    tokio::test;
    newest_with_floor;
    an_explicit_reload_selects_the_newest_snapshot_even_with_a_floor(false);
    an_explicit_reload_selects_a_damaged_newest_snapshot_even_with_a_floor(true);
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN"]
async fn sequence_reload_selection_matches_lean() {
    let mut cases = Vec::new();
    for damaged in [false, true] {
        let (input, actual) = newest_with_floor(damaged).await;
        cases.push(coven_sync_base::test_support::LeanCase::new(input, actual));
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}
