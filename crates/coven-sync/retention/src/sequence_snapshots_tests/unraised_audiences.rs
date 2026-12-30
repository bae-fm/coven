//! An audience that this device has yet to raise, or that has not reached its
//! newest breaking migration, gets no ordinary snapshot (§16.2).

use super::*;

/// Ana's app updates with a breaking migration whose raise of the store has
/// not landed. An ordinary snapshot she captured now would be written at
/// version 2 while the store's history holds no raise to it, and a device
/// on the old app could not load it. So no ordinary capture is taken while
/// her raise waits: an explicit request is refused, and so is a request
/// journaled before the update that resumes at its capture after it. A
/// reset's snapshot is refused the same way. None announces anything
/// (§16.2, §18.5).
#[tokio::test]
async fn no_ordinary_snapshot_is_captured_while_a_raise_of_its_audience_waits() {
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the update").await;
    ana.retention.pass().await.unwrap();
    let journaled = ana
        .operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: coven_merge::Audience::Store,
                purpose: coven_format::sequence::Purpose::Ordinary,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    // The store's raise, and her private circle's.
    assert_eq!(ana.database.raise_captures().await.unwrap().len(), 2);
    let announced =
        async |ana: &RetentionDevice| ana.history.lock().await.history().announcements.len();
    let before = announced(&ana).await;

    let explicit = ana.operations.snapshot(coven_merge::Audience::Store).await;
    assert!(
        matches!(
            explicit,
            Err(coven_sync_base::SyncError::Rejected(
                coven_sync_base::OperationRejection::NotAllowed
            ))
        ),
        "{explicit:?}"
    );
    let reset = ana.operations.reset(coven_merge::Audience::Store).await;
    assert!(
        matches!(
            reset,
            Err(coven_sync_base::SyncError::Rejected(
                coven_sync_base::OperationRejection::NotAllowed
            ))
        ),
        "{reset:?}"
    );
    ana.retention.pass().await.unwrap();
    assert!(ana.database.operations().await.unwrap().iter().all(|record| record.id != journaled));
    assert_eq!(announced(&ana).await, before);
    assert!(ana.database.store_state().await.unwrap().schema.is_empty());
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// What asks for a snapshot, past the newest one's coverage (§16.2).
#[derive(Clone, Copy)]
enum Due {
    /// Slots that reach the threshold.
    Growth,
    /// A slot older than grace.
    Grace,
}

/// Raise each audience `device`'s migrations captured, the store first, as
/// its passes do where the migrations journal their raises.
async fn raise_captured(device: &RetentionDevice) {
    for capture in device.database.raise_captures().await.unwrap() {
        device.operations.raise_schema(capture.audience, capture.version).await.unwrap();
    }
}

/// Ana's app runs the breaking migration to version 2 and, before her raises
/// go out, the addition to 3, which moves her captures to 3 (§18.5). Ben's app
/// runs the migration to 2, and his raises land: the store has reached Ana's
/// newest breaking version while her own raise of it waits.
async fn ana_waits_to_raise_a_store_ben_raised(
) -> (RetentionGroup, RetentionDevice, RetentionDevice) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let ben = group.reopen(ben).await;
    group.version.store(3, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ben.retention.pass().await.unwrap();
    raise_captured(&ben).await;
    (group, ana, ben)
}

/// Move the clock past grace of every slot written so far.
fn pass_grace(group: &RetentionGroup) {
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
}

/// The version of the capture `device` keeps of the store, if it keeps one.
async fn store_capture(device: &RetentionDevice) -> Option<u32> {
    let captures = device.database.raise_captures().await.unwrap();
    captures
        .into_iter()
        .find(|capture| capture.audience == coven_merge::Audience::Store)
        .map(|capture| capture.version)
}

/// Ana's capture refuses an ordinary snapshot of the store while her raise of
/// it to version 3 waits, though the store has reached version 2, her newest
/// breaking one. So she journals none, whatever follows the coverage of Ben's
/// raise (§16.2, §18.5). Each journaled snapshot takes the next snapshot
/// number before its capture can refuse it.
async fn no_snapshot_is_asked_for_while_the_devices_raise_waits(due: Due) {
    let (group, ana, ben) = ana_waits_to_raise_a_store_ben_raised().await;
    match due {
        // A large note's slot is past the threshold of a snapshot of up to
        // 1.4 MiB.
        Due::Growth => {
            insert_large_note(ben.database(), "after").await;
            ben.operations.pass().await.unwrap();
        }
        Due::Grace => pass_grace(&group),
    }

    let number = ana.database.reserve_snapshot_number().await.unwrap().get();
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ana.database.reserve_snapshot_number().await.unwrap().get(), number + 1);
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.reached(&coven_merge::Audience::Store), 2);
    assert_eq!(store_capture(&ana).await, Some(3));
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    no_snapshot_is_asked_for_while_the_devices_raise_waits;
    growth_asks_for_no_snapshot_while_the_devices_raise_waits(Due::Growth);
    a_slot_past_grace_asks_for_no_snapshot_while_the_devices_raise_waits(Due::Grace);
}

/// How many ordinary snapshots of the store `device` announced.
async fn ordinary_store_snapshots(device: &RetentionDevice) -> usize {
    let session = device.history.lock().await;
    session
        .history()
        .announcements
        .values()
        .filter(|announcement| {
            announcement.snapshot.audience == coven_merge::Audience::Store
                && announcement.snapshot.device == device.device
                && announcement.purpose == coven_format::sequence::Purpose::Ordinary
        })
        .count()
}

/// Once Ana's raise lands, she counts from its snapshot: what followed Ben's
/// raise is covered, and new slots ask for one ordinary snapshot (§16.2).
async fn the_devices_landed_raise_is_counted_from(due: Due) {
    let (group, ana, ben) = ana_waits_to_raise_a_store_ben_raised().await;
    insert_large_note(ben.database(), "before").await;
    ben.operations.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    raise_captured(&ana).await;
    assert_eq!(store_capture(&ana).await, None);
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ordinary_store_snapshots(&ana).await, 0);

    match due {
        // The raise's snapshot, which holds the large note before it, is far
        // below 1.4 MiB, so this note's slot is past its threshold.
        Due::Growth => insert_large_note(&ana.database, "after").await,
        Due::Grace => pass_grace(&group),
    }
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ordinary_store_snapshots(&ana).await, 1);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    the_devices_landed_raise_is_counted_from;
    growth_after_the_devices_raise_asks_for_one_snapshot(Due::Growth);
    a_slot_past_grace_after_the_devices_raise_asks_for_one_snapshot(Due::Grace);
}

/// Ben's app updates with a breaking migration while he reads only the
/// store, so his raise covers the store alone. Ana, still on the old app,
/// then adds him to Garden, which holds a row and nobody has raised. Every
/// device would refuse a Garden snapshot he announced, its breaking version
/// being above Garden's, so he asks for none while its history ages: he
/// snapshots the store and not Garden (§16.2, §16.3).
#[tokio::test]
async fn no_snapshot_is_taken_of_an_audience_not_raised_to_the_devices_migration() {
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    pin(&ana.database, "00000000-0000-4000-8000-000000000001", garden, "plant").await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    // Past grace, so Garden's history asks for coverage while it is unraised.
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    assert!(!state.schema.contains_key(&coven_merge::Audience::Circle(garden)));
    assert!(state.reads_circle(garden, &ben.identity.member()));
    // A circle with no part asks for no snapshot at any version.
    assert!(ben
        .database
        .audience_holds_parts(coven_merge::Audience::Circle(garden))
        .await
        .unwrap());
    let uploaded = |audience: coven_merge::Audience| {
        ben.storage.request_trace().into_iter().any(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Create(path)
            if path.snapshot_id().is_some_and(|snapshot| {
                snapshot.device == ben.device && snapshot.audience == audience
            }))
        })
    };
    assert!(uploaded(coven_merge::Audience::Store), "Ben snapshots the store");
    assert!(!uploaded(coven_merge::Audience::Circle(garden)), "Ben takes no snapshot of Garden");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}
