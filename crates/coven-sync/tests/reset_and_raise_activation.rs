//! Resets and schema raises take effect in slot order and leave the earlier
//! entries in the history, and an activation whose replay a floor removed loads
//! the floor's snapshot (§16.3, §16.5, §19.4).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync::test_support::group::*;

#[tokio::test]
async fn reset_loads_the_announced_body_and_retains_later_eligible_writes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "before reset").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().reset(coven_merge::Audience::Store).await.unwrap();
    insert(&ana.database(), "b", "after reset").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    assert_eq!(rows(&ben.database()).await.len(), 2);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn resetting_a_circle_preserves_other_audiences_without_requiring_their_snapshots() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.database(), "store-row", "kept").await;
    ana.sync.pass().await.unwrap();
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync.operations().reset(coven_merge::Audience::Circle(circle)).await.unwrap();
    assert_eq!(rows(&ana.database()).await, [("store-row".into(), "kept".into())]);
    assert!(ana.database().reloading_audiences().await.unwrap().is_empty());
    ana.database().close().await.unwrap();
}

/// Ana writes a row after her reset snapshot is captured and before her
/// reset entry applies. She has not read the reset, so every device, hers
/// included, ignores that row in the store with no lost value (§19.4).
#[tokio::test]
async fn the_resetting_devices_own_writes_after_its_capture_are_ignored() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "in the snapshot").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let late = async {
        observed.await.unwrap();
        insert(&ana.database(), "late", "after the capture").await;
        resume.send(()).unwrap();
    };
    let (reset, ()) = tokio::join!(ana.sync.operations().reset(Audience::Store), late);
    reset.unwrap();
    for _ in 0..2 {
        ana.sync.pass().await.unwrap();
        ben.sync.pass().await.unwrap();
    }
    for device in [&ana, &ben] {
        assert_eq!(rows(&device.database()).await, [("a".into(), "in the snapshot".into())]);
        assert!(device.database().lost_values().await.unwrap().is_empty());
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A reset, a schema raise and a second reset of the store take effect in
/// slot order, and the history keeps all three entries (§19.4).
#[tokio::test]
async fn later_resets_and_raises_apply_in_slot_order_and_keep_the_earlier_entry() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().reset(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    for _ in 0..2 {
        ana.sync.pass().await.unwrap();
    }
    insert(&ana.database(), "b", "second").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().reset(Audience::Store).await.unwrap();
    for _ in 0..2 {
        ben.sync.pass().await.unwrap();
        ana.sync.pass().await.unwrap();
    }
    for device in [&ana, &ben] {
        let history = device.history().await;
        // The circle Ben's admission made is raised too, which is no part of
        // the store's order.
        let store: Vec<_> = history
            .boundaries
            .iter()
            .filter(|coverage| coverage.boundary.snapshot().audience == Audience::Store)
            .collect();
        let kinds: Vec<_> = store
            .iter()
            .map(|coverage| matches!(coverage.boundary, coven_database::Boundary::Reset { .. }))
            .collect();
        assert_eq!(kinds, [true, false, true], "reset, raise, reset in slot order");
        let entries: Vec<_> = store.iter().map(|coverage| coverage.boundary.entry()).collect();
        assert!(entries.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            rows(&device.database()).await,
            [("a".into(), "first".into()), ("b".into(), "second".into())]
        );
    }
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana and Ben reset the store at once. Ana's reset entry lands first; Ben's
/// operation applies it and takes a new snapshot covering it before claiming
/// a later reset, so both devices end with both rows (§19.4).
#[tokio::test]
async fn of_two_resets_the_first_claim_applies_and_the_other_recaptures() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "ana's").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    insert(&ben.database(), "b", "ben's").await;
    let hold = || async {
        let (started, observed) = tokio::sync::oneshot::channel();
        let (resume, held) = tokio::sync::oneshot::channel();
        group
            .storage
            .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
            .await;
        (observed, resume)
    };
    let (upload, upload_resume) = hold().await;
    let resetting = ben.sync.operations().reset(Audience::Store);
    let racing = async {
        upload.await.unwrap();
        let (announce, announce_resume) = hold().await;
        upload_resume.send(()).unwrap();
        announce.await.unwrap();
        let (activate, activate_resume) = hold().await;
        announce_resume.send(()).unwrap();
        activate.await.unwrap();
        ana.sync.operations().reset(Audience::Store).await.unwrap();
        activate_resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(resetting, racing);
    result.unwrap();
    for _ in 0..2 {
        ana.sync.pass().await.unwrap();
        ben.sync.pass().await.unwrap();
    }
    let history = ben.history().await;
    let resets: Vec<_> = history
        .boundaries
        .iter()
        .filter_map(|coverage| match &coverage.boundary {
            coven_database::Boundary::Reset { snapshot, .. } => Some(snapshot.device),
            coven_database::Boundary::SchemaChange(_) => None,
        })
        .collect();
    assert_eq!(resets, [ana.device_id(), ben.device_id()], "Ana's reset applies first");
    drop(history);
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    // Ben's write never read Ana's reset, so every device ignores it.
    assert_eq!(rows(&ana.database()).await, [("a".into(), "ana's".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana prepares a raise or reset of the store covering `c`; Ben then creates
/// his circle and announces its snapshot, and Ana's activation lands at `r`.
/// Ana's ordinary store snapshot covers `r`, and retention writes a floor
/// whose first kept slot follows Ben's circle snapshot, deleting `c + 1`. Ben,
/// applied through `r - 1`, would need those slots to apply the activation
/// from its body, so he loads the store from the floor's snapshot (§16.5).
async fn activation_whose_suffix_is_below_the_floor(raise: bool) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "before the preparation").await;
    ana.sync.pass().await.unwrap();
    let (ana, ben) = if raise {
        group.version.store(2, std::sync::atomic::Ordering::SeqCst);
        let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
        for device in [&ana, &ben, &ana] {
            device.sync.pass().await.unwrap();
        }
        (ana, ben)
    } else {
        (ana, ben)
    };
    let prepared = ana.database().applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    let result = if raise {
        ana.sync.operations().raise_schema(Audience::Store, 2).await
    } else {
        ana.sync.operations().reset(Audience::Store).await
    };
    assert!(result.is_err(), "{result:?}");
    group.storage.set_faults(Faults::none()).await;
    if !raise {
        // Writes after the reset's coverage, which the reset discards.
        insert(&ben.database(), "b", "after the preparation").await;
        ben.sync.pass().await.unwrap();
    }
    let circle = ben.sync.invites().create_circle("Ben's".into()).await.unwrap();
    ben.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    let before = ben.database().applied_slot().await.unwrap();
    let operation = ana.database().operations().await.unwrap()[0].id;
    ana.retry_pending_operation(operation).await.unwrap();
    let activated = ana.database().applied_slot().await.unwrap();
    assert_eq!(activated, before + 1);
    if raise {
        ben.sync.pass().await.unwrap();
        raise_admitted_circle(&ben, 2).await;
        ana.sync.pass().await.unwrap();
        // Ana raises her private circle too, and the floor names its snapshot.
        let private = Audience::Circle(private_circle(&ana).await);
        ana.sync.operations().raise_schema(private.clone(), 2).await.unwrap();
        ana.sync.operations().snapshot(private).await.unwrap();
    }
    let activated = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    assert_eq!(floor.header.first.get(), before);
    assert!(floor.header.first.get() > prepared + 1);
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, (prepared + 1).try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    ben.sync.pass().await.unwrap();
    assert!(ben.database().applied_slot().await.unwrap() >= activated);
    ana.sync.pass().await.unwrap();
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        ben.database().applied_slot().await.unwrap()
    );
    assert_eq!(rows(&ana.database()).await, [("a".into(), "before the preparation".into())]);
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn a_raise_whose_replay_is_below_the_floor_loads_the_floor_snapshot() {
    activation_whose_suffix_is_below_the_floor(true).await;
}

#[tokio::test]
async fn a_reset_whose_suffix_is_below_the_floor_reads_no_deleted_slot() {
    activation_whose_suffix_is_below_the_floor(false).await;
}

/// Ana's reset preparation is announced, then undone before activating (her
/// admin role goes, so the reset is refused and her journal deletes the
/// body). Ben applies the announcement without reading its body, changes no
/// rows, schema version or reset, and neither his explicit reload nor the
/// floor ever uses it (§16.3).
#[tokio::test]
async fn an_abandoned_preparation_stays_history_and_supplies_no_snapshot() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "kept").await;
    ana.sync.pass().await.unwrap();
    let ordinary = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let prepared = ana.database().applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.sync.operations().reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let body = ana
        .storage
        .request_trace()
        .into_iter()
        .rev()
        .find_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_id().is_some() =>
            {
                Some(path)
            }
            _ => None,
        })
        .expect("the preparation's body was uploaded");
    ben.sync.pass().await.unwrap();
    let rows_before = rows(ben.database()).await;
    let state_before = ben.database().store_state().await.unwrap();
    let preparation = {
        let history = ben.history().await;
        let (slot, announcement) = history.announcements.last_key_value().unwrap();
        assert!(*slot > ordinary);
        assert_eq!(announcement.purpose, coven_format::sequence::Purpose::Reset);
        *slot
    };
    // Ana loses her admin role, so her reset can't finish and is undone.
    ben.sync
        .operations()
        .administer(StoreChange::ChangeRole {
            member: ana.identity.member(),
            role: coven_format::admin::MemberRole::Member,
        })
        .await
        .unwrap();
    let operation = ana.database().operations().await.unwrap()[0].id;
    ana.sync.pass().await.unwrap();
    ana.retry_pending_operation(operation).await.unwrap();
    assert!(ana.database().operations().await.unwrap().is_empty());
    assert!(group.storage.status(&body).await.unwrap().is_none(), "the journal deleted the body");

    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, rows_before);
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema, state_before.schema);
    assert_eq!(state.resets, state_before.resets);
    {
        let history = ben.history().await;
        let announcement = &history.announcements[&preparation];
        assert!(!history.usable(announcement), "an abandoned preparation is not usable");
    }
    let before = ben.storage.request_trace().len();
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ben.sync.pass().await.unwrap();
    let floor = ben.stored_floor().await;
    assert!(!floor.header.snapshots.contains(&preparation), "{:?}", floor.header.snapshots);
    {
        let history = ben.history().await;
        for slot in &floor.header.snapshots {
            let named = &history.announcements[slot];
            assert_eq!(named.purpose, coven_format::sequence::Purpose::Ordinary);
        }
    }
    let reads_body = ben.storage.request_trace().into_iter().any(|request| {
        matches!(request, coven_storage::test_utils::MemoryRequest::Read(path, _) if path == body)
    });
    assert!(!reads_body, "no device reads an abandoned preparation's body");
    assert!(ben.storage.request_trace().len() > before);
    assert_eq!(rows(ben.database()).await, rows_before);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
