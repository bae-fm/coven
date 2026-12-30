//! What loading reports while a device restores from a floor: each snapshot,
//! then the slots after them, each value once and in order (§16.2).

#![cfg(feature = "test-utils")]
use coven_database::LoadStep;
use coven_foundation::progress::{Progress, RecordingClock};
use coven_sync::test_support::group::{insert, insert_large_note, pin, rows, Device, Group};
use coven_sync::test_support::sequence::assert_load_order;
use std::sync::Arc;

/// A new installation of Ana's whose clock records every value loading
/// reports into its watch, which a host reading the watch could miss.
async fn recorded_newcomer(group: &Group, ana: &Device) -> (Device, Arc<RecordingClock<LoadStep>>) {
    let clock = Arc::new(RecordingClock::new(group.clock.clone()));
    let laptop = group
        .newcomer_with_clock(ana.identity.clone(), group.storage.for_device(), clock.clone())
        .await;
    clock.watch_progress(laptop.sync.subscribe_progress());
    (laptop, clock)
}

/// What `unlock` reports as it loads: every value, in order, each once.
async fn unlock_reports(
    laptop: &Device,
    clock: &RecordingClock<LoadStep>,
) -> Vec<Progress<LoadStep>> {
    laptop.sync.sequence().unlock().await.unwrap();
    clock.seen()
}

/// Ana restores her laptop from a floor naming the store's snapshot and
/// Gifts'. It streams the store's snapshot, then Gifts', each counted to its
/// object's last byte, installs them, then reads and applies the slots after
/// them, ending with the last one applied.
#[tokio::test]
async fn a_restore_reports_each_snapshot_then_the_slots_after_them() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert_large_note(ana.database(), "large").await;
    let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", gifts, "a scarf").await;
    insert(ana.database(), "a", "covered by the snapshot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Circle(gifts)).await.unwrap();
    for (id, title) in [("b", "after the snapshots"), ("c", "and another")] {
        insert(ana.database(), id, title).await;
        ana.sync.pass().await.unwrap();
    }
    let floor = ana.stored_floor().await;
    assert_eq!(floor.announcements.len(), 2);
    let (laptop, clock) = recorded_newcomer(&group, &ana).await;
    let seen = unlock_reports(&laptop, &clock).await;
    assert_load_order(&seen);
    let finished = |step: LoadStep| {
        seen.iter().any(|progress| progress.step == step && progress.done == progress.total)
    };
    assert!(finished(LoadStep::Streaming(coven_merge::Audience::Store)), "{seen:?}");
    assert!(finished(LoadStep::Streaming(coven_merge::Audience::Circle(gifts))), "{seen:?}");
    assert!(finished(LoadStep::Reading), "{seen:?}");
    let last = seen.last().unwrap();
    assert_eq!(last.step, LoadStep::Applying, "{seen:?}");
    assert_eq!(last.done, last.total);
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
