//! A closed store's sync status (E1, E5): read under the writer lock, it is
//! the state opening shows before sync starts, with the last synced time and
//! the unsent work, and an open handle refuses it.

use crate::tests::{stage, Device, Network};
use crate::*;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::StoreDirAccess;

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("photos", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
        SyncedTable::new("notes", RowIdentity::SharedKey),
    ]
}

const SCHEMA: &str = "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);";

/// Ana's Household store on Dropbox, open on her laptop and synced.
async fn household() -> Network {
    Network::with_schema(
        CloudProvider::Dropbox,
        tables(),
        vec![Migration::addition(1, "household", SCHEMA)],
    )
    .await
}

/// Close device 0's handle, change what `while_closed` changes, read the
/// closed store's status, then reopen it without starting sync: the closed
/// read and what that opening shows.
async fn closed_then_reopened(
    network: &mut Network,
    while_closed: impl FnOnce(&Device),
) -> (ClosedSyncStatus, SyncStatus) {
    let device = &network.devices[0];
    device.handle.close().await.unwrap();
    while_closed(device);
    let closed = device.app.closed_sync_status(&device.app.store_dir(&device.store)).await.unwrap();
    let reopened = network.reopen(device).open(device.store, |_| ()).await.unwrap();
    let opened = reopened.sync_status().await.unwrap();
    network.devices[0].handle = reopened;
    (closed, opened)
}

/// Ana's laptop synced the Household store and she closed it. Her store
/// list reads it closed: synced, at the time the open handle last showed,
/// with nothing unsent, as the store shows the moment it opens again.
#[tokio::test]
async fn a_synced_store_reads_closed_as_it_opens() {
    let mut network = household().await;
    let before = network.devices[0].handle.sync_status().await.unwrap();
    assert_eq!(before.state, SyncState::Synced);
    assert!(before.last_synced.is_some(), "setup and its passes synced");
    let (closed, opened) = closed_then_reopened(&mut network, |_| ()).await;
    assert_eq!(closed.sync, before);
    assert_eq!(closed.sync, opened);
    assert!(closed.unsent.is_empty(), "{:?}", closed.unsent);
    network.close().await;
}

/// Ana stops sync, writes a note and closes the store before it goes
/// out. Closed, the note waits with sync not running, never synced, as it
/// does once the store opens again. She takes a photo and closes the
/// store again: closed, it reads the unsent work the open handle counted,
/// and still waits.
#[tokio::test]
async fn a_closed_store_reads_its_unsent_work() {
    let mut network = household().await;
    let ana = &network.devices[0];
    let waiting = SyncStatus {
        state: SyncState::WaitingToSync(SyncWait::NotSyncing),
        last_synced: ana.handle.sync_status().await.unwrap().last_synced,
    };
    ana.stop_sync().await;
    ana.handle
        .write(|sql| {
            sql.execute("INSERT INTO notes(id,title) VALUES('milk','Buy milk')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let (closed, opened) = closed_then_reopened(&mut network, |_| ()).await;
    assert_eq!(closed.unsent.files, 0, "{:?}", closed.unsent);
    assert_eq!(closed.sync, waiting);
    assert_eq!(opened, waiting);
    let ana = &network.devices[0];
    stage(ana, "photos", "beach", vec![7; 4096]).await;
    let unsent = ana.handle.unsent_work().await.unwrap();
    assert_eq!(unsent.files, 1, "{unsent:?}");
    assert!(unsent.writes >= 1, "{unsent:?}");
    let (closed, opened) = closed_then_reopened(&mut network, |_| ()).await;
    assert_eq!(closed.unsent, unsent);
    assert_eq!(closed.sync, waiting);
    assert_eq!(closed.sync, opened);
    network.close().await;
}

/// Ana's Dropbox sign-in leaves her laptop's keychain while the Household
/// store is closed. Read closed, it is signed out with no cause, as it is
/// the moment it opens again, and keeps its last synced time.
#[tokio::test]
async fn a_closed_store_without_credentials_reads_signed_out() {
    let mut network = household().await;
    let synced = network.devices[0].handle.sync_status().await.unwrap().last_synced;
    let (closed, opened) = closed_then_reopened(&mut network, |device| {
        device.app.lose_storage_credentials(device.store).unwrap();
    })
    .await;
    assert_eq!(
        closed.sync,
        SyncStatus {
            state: SyncState::SignedOut { provider: CloudProvider::Dropbox, cause: None },
            last_synced: synced,
        }
    );
    assert_eq!(closed.sync, opened);
    network.close().await;
}

/// Ana's laptop is restored from a backup, which keeps no device-only
/// keychain entries. Its copy of the Household store doesn't open, so
/// its closed read fails as opening does, with `DeviceKeyMissing`; the
/// laptop it was copied from still reads it, never synced (§19.3).
#[tokio::test]
async fn a_copy_without_its_device_entry_is_refused() {
    let app_dir = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(app_dir.path().into());
    let store =
        app.create_closed_store("Household", std::sync::Arc::new(UuidIds)).await.unwrap().id();
    let read = app.closed_sync_status(&app.store_dir(&store)).await.unwrap();
    assert_eq!(read.sync, SyncStatus { state: SyncState::NotSynced, last_synced: None });
    let restored = Coven::in_memory(app_dir.path().into());
    let refused = restored.closed_sync_status(&restored.store_dir(&store)).await;
    assert!(
        matches!(refused, Err(CovenError::DeviceKeyMissing { store: missing }) if missing == store),
        "{refused:?}"
    );
    let opened = super::builder(&restored).open(store, |_| ()).await;
    assert!(
        matches!(opened, Err(CovenError::DeviceKeyMissing { store: missing }) if missing == store),
        "{opened:?}"
    );
}

/// While a handle holds the Household store open, its writer lock shows a
/// sync the closed read can't see, so the read is refused and the app asks
/// that handle instead.
#[tokio::test]
async fn an_open_store_refuses_the_closed_read() {
    let network = household().await;
    let ana = &network.devices[0];
    let refused = ana.app.closed_sync_status(&ana.app.store_dir(&ana.store)).await;
    assert!(
        matches!(refused, Err(CovenError::Lock(StoreLockError::AlreadyOpen(store))) if store == ana.store),
        "{refused:?}"
    );
    network.close().await;
}

/// Ana's store list reads the closed Household store as she opens it. The
/// read holds the writer lock, registered as closing, so her open waits
/// for it at that lock rather than failing, and opens once the read ends
/// (E1).
#[tokio::test]
async fn an_open_waits_for_a_closed_read() {
    let app_dir = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(app_dir.path().into());
    let directory = crate::tests::closed_store(&app).await;
    let store = directory.id();
    let writer =
        coven_foundation::files::writer_lock(directory.database_path().parent().unwrap(), store);
    // Its first poll registers the read's lock, before any await; the
    // read then goes no further until it is polled again.
    let store_dir = app.store_dir(&store);
    let mut read = std::pin::pin!(app.closed_sync_status(&store_dir));
    tokio::select! {
        biased;
        answer = &mut read => panic!("the read answered at its first poll: {answer:?}"),
        () = std::future::ready(()) => {}
    }
    let waits = coven_foundation::files::when_reached(&writer);
    let mut open = std::pin::pin!(super::builder(&app).open(store, |_| ()));
    tokio::select! {
        opened = &mut open => panic!("the open didn't wait for the read: {opened:?}"),
        reached = tokio::time::timeout(HANG_GUARD, waits) => {
            reached.expect("the open waits at the writer lock").unwrap()
        }
    }
    let read = tokio::time::timeout(HANG_GUARD, read).await.unwrap().unwrap();
    assert_eq!(read.sync, SyncStatus { state: SyncState::NotSynced, last_synced: None });
    let handle = tokio::time::timeout(HANG_GUARD, open).await.unwrap().unwrap();
    handle.close().await.unwrap();
}
