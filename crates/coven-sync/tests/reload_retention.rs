//! Retention that deletes a retained reload's selection ends the reload with
//! that error, and the next call selects afresh (§16.5).

#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, Storage, StorageFailure};
use coven_sync::test_support::group::{insert, is_live_body, rows, Group};
use coven_sync::SyncError;

// §16.5: retention can remove the selected snapshot or its required suffix.
// The retained reload then ends with that error, and the next call selects
// afresh.
coven_foundation::test_cases! {
    tokio::test;
    retained_reload;
    a_retained_reload_ends_when_retention_deletes_its_selection(false, false);
    a_retained_reload_ends_when_retention_deletes_its_older_circle_snapshot(true, false);
    a_retained_reload_ends_when_retention_deletes_a_departed_circles_snapshot(true, true);
}

async fn retained_reload(older_circle_coverage: bool, departure: bool) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    if departure {
        let keeper = ana.invites().create_circle("Private".into()).await.unwrap();
        ana.sync.operations().snapshot(Audience::Circle(keeper)).await.unwrap();
    }
    let circle = if older_circle_coverage {
        let circle = ana.invites().create_circle("Ana's".into()).await.unwrap();
        if departure {
            ana.sync
                .operations()
                .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
                .await
                .unwrap();
        }
        let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
        Some((circle, snapshot))
    } else {
        None
    };
    insert(ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    let first = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let old_target = ben.database().applied_slot().await.unwrap();
    let selected = if departure { circle.unwrap().1 } else { first };
    let old = ben.history().await.announcements[&selected].clone();
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(&old),
    )
    .unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(path.clone(), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    assert!(ben.database().operations().await.unwrap().iter().any(|r| r.kind == "sequence-reload"));
    ben.storage.set_faults(Faults::none()).await;
    insert(ana.database(), "b", "covered by the newer floor").await;
    ana.sync.pass().await.unwrap();
    // The next files are whole, and take the place of the selected one.
    group.age_snapshot_files();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let departed_at = if departure {
        ana.sync.operations().snapshot(Audience::Circle(circle.unwrap().0)).await.unwrap();
        ana.sync
            .keys()
            .remove_circle_member(circle.unwrap().0, ben.identity.member())
            .await
            .unwrap();
        Some(ana.database().applied_slot().await.unwrap())
    } else {
        None
    };
    insert(ana.database(), "suffix", "after the replacement snapshot").await;
    // Retention would take a new snapshot of each audience at this age.
    ana.sync.operations().pass().await.unwrap();
    group.clock.advance(coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.storage.status(&path).await.unwrap().is_none());
    let floor = ana.stored_floor().await;
    assert_eq!(floor.header.first.get() > old.covers + 1, !older_circle_coverage);
    let ben = group.reopen(ben).await;
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(&result, Err(SyncError::Storage(error))
        if error.failure() == StorageFailure::NotFound),
        "{result:?}"
    );
    // A floor past the selection's coverage names the deleted slots before
    // any body is read.
    assert_eq!(
        format!("{result:?}").contains(&format!(
            "slots {} to {} this reload needs were deleted",
            old.covers + 1,
            floor.header.first.get() - 1
        )),
        !older_circle_coverage,
        "{result:?}"
    );
    assert!(ben.database().operations().await.unwrap().iter().all(is_live_body));
    assert_eq!(ben.database().applied_slot().await.unwrap(), old_target);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert!(ben.database().applied_slot().await.unwrap() >= floor.header.first.get() - 1);
    if let Some(departed_at) = departed_at {
        // §16.5: the chosen followed set and installed prefix agree.
        assert!(ben.database().applied_slot().await.unwrap() >= departed_at);
        assert!(!ben
            .database()
            .store_state()
            .await
            .unwrap()
            .reads_circle(circle.unwrap().0, &ben.identity.member(),));
    }
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    assert!(ben.database().operations().await.unwrap().iter().all(is_live_body));
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}
