//! A reload refuses writes only to its own audience, a retained reload holds
//! back publishing until it ends, and a departed reader skips what it can no
//! longer read until it rejoins (§2.1, §11, §15.6, §15.7, §16.5).

#![cfg(feature = "test-utils")]
use coven_database::DbError;
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, StorageFailure};
use coven_sync::test_support::group::{during_load, insert, pin, pins, rows, Group};
use coven_sync::SyncError;

/// A reload refuses writes only to its own audience: while a circle loads,
/// the store's rows stay writable (§2.1, §16.5).
#[tokio::test]
async fn a_reloading_circle_leaves_the_store_audience_writable() {
    let group = Group::new();
    let ana = group.circle_device(1).await;
    let ben = group.circle_device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Shared keys".into()).await.unwrap();
    pin(ana.database(), "7", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    ben.read_forward().await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    let snapshot = ana.history().await.announcements[&snapshot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        let circle_write = ben
            .database()
            .write(move |sql| {
                sql.execute("INSERT INTO pins VALUES('8',?1,'fresh')", [circle.to_string()])?;
                Ok(())
            })
            .await;
        assert!(
            matches!(circle_write, Err(DbError::AudienceReloading(Audience::Circle(c))) if c == circle),
            "{circle_write:?}"
        );
        insert(ben.database(), "during", "store write").await;
    })
    .await;
    assert!(rows(ben.database()).await.contains(&("during".into(), "store write".into())));
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// While Ben loads Gifts, which Ana just added him to, his writes to the
/// store go through; only his writes to Gifts wait for the load (§15.7).
#[tokio::test]
async fn other_audiences_take_writes_while_a_newly_readable_circle_loads() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    ben.read_forward().await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    let snapshot = ana.history().await.announcements[&snapshot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        insert(ben.database(), "during", "store write").await;
        let gifts = ben
            .database()
            .write(move |sql| {
                sql.execute(
                    "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000002',?1,'fresh')",
                    [circle.to_string()],
                )?;
                Ok(())
            })
            .await;
        assert!(
            matches!(gifts, Err(DbError::AudienceReloading(Audience::Circle(c))) if c == circle),
            "{gifts:?}"
        );
    })
    .await;
    assert_eq!(rows(ben.database()).await, [("during".into(), "store write".into())]);
    assert_eq!(pins(ben.database()).await.len(), 1);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Publishing waits for a retained reload (§11): while Ben's reload that
/// failed on a refused read waits for its retry, his snapshot is refused with
/// the reload's id, and once the reload ends it goes through.
#[tokio::test]
async fn publishing_waits_for_a_retained_reload() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let announcement = ben.history().await.announcements[&slot].clone();
    let path =
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(path, StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    let reload = ben
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-reload")
        .expect("the failed reload is retained")
        .id;
    let refused = ben.sync.operations().snapshot(Audience::Store).await;
    assert!(matches!(&refused, Err(SyncError::ReloadPending(id)) if *id == reload), "{refused:?}");
    ben.storage.set_faults(Faults::none()).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    ben.sync.operations().snapshot(Audience::Store).await.unwrap();
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// §15.6: applied membership controls reading even when a retained key opens
/// a retry authored before departure; rejoining reloads the skipped history.
#[tokio::test]
async fn a_departed_reader_consumes_old_key_parts_unopened_until_rejoining() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let cy = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &cy).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: cy.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    cy.sync.pass().await.unwrap();
    assert_eq!(ben.ring().circle_key_ids(circle).count(), 1);
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", circle, "before departure").await;
    insert(ana.database(), "store", "readable").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let leave = async {
        observed.await.unwrap();
        cy.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
        resume.send(()).unwrap();
    };
    let (sent, ()) = tokio::join!(ana.sync.pass(), leave);
    sent.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, [("store".into(), "readable".into())]);
    assert!(
        pins(ben.database()).await.is_empty(),
        "retaining a key does not retain reading permission"
    );
    assert!(ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(pins(ben.database()).await.len(), 1);
    for device in [&ana, &ben, &cy] {
        device.database().close().await.unwrap();
    }
}
