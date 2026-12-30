//! The app reloads a device from snapshots while audiences are below the version
//! of the device's newest breaking migration (§19.2).
use super::*;
use coven_storage::{test_utils::Faults, StorageFailure};
use coven_sync_base::SyncError;

fn nothing_to_load(result: Result<(), SyncError>) {
    assert!(
        matches!(&result, Err(SyncError::Storage(error))
            if error.failure() == StorageFailure::NotFound),
        "{result:?}"
    );
}

/// Whether `device` still has a reload to finish.
async fn reloading(device: &Device) -> bool {
    let kind = coven_database::operation_kind::SEQUENCE_RELOAD;
    device.database().first_operation(kind).await.unwrap().is_some()
}

/// Ana's old app announced a snapshot of the store, and Ben's app migrates. The
/// app's reload finds nothing to load, and Ben's device keeps its migrated rows
/// and raises the store.
#[tokio::test]
async fn a_reload_after_a_migration_keeps_the_migrated_rows() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let ben = update_app(&group, ben, new).await;
    nothing_to_load(ben.sync.sequence().reload_from_snapshot().await);
    each_shows(&[&ben], RULES, &["FIRST"], 0).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 0).await;
    close([ana, ben]).await;
}

/// As above, while Ben's store waits for its rebuild: it still waits after the
/// reload, and the rebuild runs.
#[tokio::test]
async fn a_reload_while_the_store_waits_leaves_the_wait() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    nothing_to_load(ben.sync.sequence().reload_from_snapshot().await);
    assert!(waits(&ben, &Audience::Store).await);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 1).await;
    close([ana, ben]).await;
}

/// The store has been raised and Garden hasn't. The app's reload loads the
/// store's snapshot, and Ben's device keeps Garden's migrated rows.
#[tokio::test]
async fn a_reload_loads_a_raised_store_beside_a_circle_that_isnt() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    let garden = garden_with(&ana, &ben, "pins").await;
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    let ben = update_app(&group, ben, new).await;
    raise_store(&ben, 3).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    each_shows(&[&ben], RULES, &["FIRST"], 0).await;
    each_shows(&[&ben], "SELECT title FROM pins", &["FIRST"], 0).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], "SELECT title FROM pins", &["FIRST"], 0).await;
    close([ana, ben]).await;
}

/// Ben's app asks for a reload that can't read its snapshot, and then migrates.
/// The reload ends, and Ben's device goes on to raise the store.
#[tokio::test]
async fn a_reload_from_before_the_migration_ends() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let id = coven_format::test_utils::newest_file(&ben.history().await.announcements[&slot]);
    let path = coven_sync_objects::snapshot_object::path(group.store, &id).unwrap();
    let read_failures = [(path, StorageFailure::PermissionDenied)].into();
    ben.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap_err();
    assert!(reloading(&ben).await);
    let ben = update_app(&group, ben, new).await;
    nothing_to_load(ben.sync.sequence().reload_from_snapshot().await);
    assert!(!reloading(&ben).await);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 0).await;
    close([ana, ben]).await;
}
