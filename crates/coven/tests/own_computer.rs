//! A store that one computer keeps (§20.2): its setup, opens, reconnect,
//! reset, restore in place and deletion, with its storage in a folder of the
//! store's own directory.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_base::{SetupHook, SetupStop};
use coven_builder::test_support::*;
use coven_crypto::custody::CustodyChoice;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::files::{KeptStorage, KeptStorageHook, KeptStorageStep, Publication};
use coven_storage::{StorageCheckError, StorageFailure};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

#[path = "support/photo_rows.rs"]
mod photo_rows;
use photo_rows::{photo, stored};

#[path = "support/kept_computer.rs"]
mod kept_computer;
use kept_computer::Computer;

#[path = "support/photo_storage.rs"]
mod photo_storage;
use photo_storage::{builder, read_from_storage};

impl Computer {
    /// The store's storage folder.
    fn storage(&self) -> PathBuf {
        KeptStorage::reading(&self.directory).path().to_owned()
    }

    /// The bytes of each file in the storage folder, by its path there.
    fn stored(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let storage = self.storage();
        coven::files_under(&storage)
            .into_iter()
            .map(|path| {
                let bytes = std::fs::read(&path).unwrap();
                (path.strip_prefix(&storage).unwrap().to_owned(), bytes)
            })
            .collect()
    }

    /// Check that each object of `before` is in the folder as it was. The
    /// floor is replaced in place, so it can have moved on.
    fn assert_still_stored(&self, before: &BTreeMap<PathBuf, Vec<u8>>) {
        let now = self.stored();
        for (path, bytes) in before {
            let kept = now.get(path).unwrap_or_else(|| panic!("{path:?} is gone"));
            if !path.ends_with("floor") {
                assert!(kept == bytes, "{path:?} changed");
            }
        }
    }
}

/// Why a setup failed, when its storage refused it.
fn refusal(setup: Result<StorageSetup, StorageSetupError>) -> StorageFailure {
    match setup {
        Err(StorageSetupError::Storage(error)) => error.failure(),
        Err(StorageSetupError::Check(StorageCheckError::ProviderCheck { source, .. })) => {
            source.failure()
        }
        other => panic!("storage refuses the setup: {other:?}"),
    }
}

/// Ana sets Household up to be kept by her computer, adds a photo, and closes
/// and opens the store: sync goes on in the same folder, and the photo reads
/// back from it, also through a handle that only reads.
#[tokio::test]
async fn a_store_kept_here_syncs_and_reopens() {
    let computer = Computer::new().await;
    let handle = computer.open().await;
    assert_eq!(keeping_device(&handle).await, None);
    handle.setup_own_computer_storage(|_| {}).await.unwrap();
    assert_eq!(keeping_device(&handle).await, Some(handle.device_id()));
    let added = photo(&handle, "beach", vec![7; 3000]).await;
    stored(&handle, &added).await;
    wait_for_sent(&handle).await;
    assert_eq!(read_from_storage(&handle, "beach").await, vec![7; 3000]);
    let location = handle.storage_config().await.unwrap().unwrap();
    assert_eq!(location.provider(), CloudProvider::OwnComputer);
    handle.close().await.unwrap();

    let before = computer.stored();
    let handle = computer.open().await;
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    computer.assert_still_stored(&before);
    assert_eq!(handle.storage_config().await.unwrap(), Some(location));
    handle.evict_file(added.id()).await.unwrap();
    let reader = builder(&computer.app).open_read_only(computer.directory.id()).await.unwrap();
    let file = handle.file_ref(added.id()).await.unwrap();
    let lease = FileLease::for_test().await;
    assert_eq!(reader.read_file(&file, &lease).await.unwrap(), vec![7; 3000]);
    reader.close().await.unwrap();
    handle.close().await.unwrap();
}

/// Setting the store up again on the computer that keeps it connects to the
/// folder that is there, with the pair in custody. A folder that is gone is
/// refused as `ContainerNotFound`, and no call makes an empty one in its
/// place, where slots could be claimed again.
#[tokio::test]
async fn a_reconnect_uses_the_folder_that_is_there() {
    let (computer, handle) = Computer::keeping().await;
    let location = handle.storage_config().await.unwrap();
    let before = computer.stored();
    handle.setup_own_computer_storage(|_| {}).await.unwrap();
    assert_eq!(handle.storage_config().await.unwrap(), location);
    computer.assert_still_stored(&before);
    handle.close().await.unwrap();

    std::fs::rename(computer.storage(), computer._root.path().join("moved")).unwrap();
    let handle = computer.open().await;
    let setup = handle.setup_own_computer_storage(|_| {}).await;
    assert_eq!(refusal(setup), StorageFailure::ContainerNotFound);
    assert!(!computer.storage().exists());
    handle.close().await.unwrap();
}

/// Ana's computer lost the pair that says it keeps Household: the setup
/// refuses, since without it no device can show that it is the keeping
/// computer.
#[tokio::test]
async fn a_computer_without_the_pair_is_not_the_keeping_one() {
    let (computer, handle) = Computer::keeping().await;
    handle.close().await.unwrap();
    computer.app.lose_storage_credentials(computer.directory.id()).unwrap();
    let before = computer.stored();
    let handle = computer.open().await;
    let setup = handle.setup_own_computer_storage(|_| {}).await;
    assert!(matches!(setup, Err(StorageSetupError::LocationChangeUnsupported)), "{setup:?}");
    assert_eq!(computer.stored(), before);
    handle.close().await.unwrap();
}

/// Ana's app is killed during the setup, before or after its point of no
/// return. Opening undoes or finishes it, and the store then syncs in the
/// folder.
async fn a_setup_cut_partway_leaves_a_store_that_sets_up(at: SetupStop, finishes: bool) {
    let computer = Computer::new().await;
    let handle = computer.open().await;
    handle.test_setup_hook(SetupHook::Crash(at));
    handle.setup_own_computer_storage(|_| {}).await.unwrap_err();
    handle.close().await.unwrap();

    let handle = computer.open().await;
    if finishes {
        handle.start_sync().await.unwrap();
        synced(&handle).await;
    } else {
        assert_eq!(handle.storage_config().await.unwrap(), None);
        assert!(!computer.storage().exists());
        handle.setup_own_computer_storage(|_| {}).await.unwrap();
    }
    let added = photo(&handle, "beach", vec![7; 3000]).await;
    stored(&handle, &added).await;
    handle.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_cut_partway_leaves_a_store_that_sets_up;
    a_setup_cut_after_the_provider_check_is_undone(SetupStop::Checked, false);
    a_setup_cut_after_slot_one_landed_finishes(SetupStop::Created, true);
}

/// The disk is full while setup checks the folder. A first setup is undone
/// and deletes the folder that it made, and a later one makes another. An
/// undone reconnect leaves the folder and the pair.
#[tokio::test]
async fn an_undone_setup_deletes_the_folder_that_it_made() {
    let computer = Computer::new().await;
    let handle = computer.open().await;
    let full = |full: bool| {
        let hook: KeptStorageHook = Arc::new(|step| match step {
            KeptStorageStep::Write => Err(io::ErrorKind::StorageFull.into()),
            _ => Ok(()),
        });
        handle.test_kept_storage().test_hook(full.then_some(hook));
    };
    full(true);
    let setup = handle.setup_own_computer_storage(|_| {}).await;
    assert_eq!(refusal(setup), StorageFailure::QuotaExceeded);
    assert!(!computer.storage().exists());
    full(false);
    handle.setup_own_computer_storage(|_| {}).await.unwrap();
    let before = computer.stored();
    full(true);
    let setup = handle.setup_own_computer_storage(|_| {}).await;
    assert_eq!(refusal(setup), StorageFailure::QuotaExceeded);
    full(false);
    computer.assert_still_stored(&before);
    handle.setup_own_computer_storage(|_| {}).await.unwrap();
    handle.close().await.unwrap();
}

/// Ana asks for a reset while the store is open. The reset is refused, and
/// what the open store is writing into the folder stays.
#[tokio::test]
async fn a_reset_beside_an_open_store_changes_nothing() {
    let (computer, handle) = Computer::keeping().await;
    let storage = handle.test_kept_storage();
    let writing = storage.with_files(|files| files.stage("writing")).unwrap();
    let reset = builder(&computer.app).reset_device(computer.directory.id(), "Again", |_| ()).await;
    let refused = reset.err().map(|error| format!("{error:?}")).unwrap_or_default();
    assert!(refused.contains("AlreadyOpen"), "{refused}");
    let named = storage.with_files(|files| files.publish_new(writing, "written")).unwrap();
    assert_eq!(named, Publication::Published);
    handle.close().await.unwrap();
}

/// Ana resets her device, then resets it again. The folder stays where it is
/// with each object in it: neither reset archives it, and deleting the
/// archives leaves it. The new device reads the photo from it.
#[tokio::test]
async fn a_reset_leaves_the_storage_in_place() {
    let (computer, handle) = Computer::keeping().await;
    let added = photo(&handle, "beach", vec![7; 3000]).await;
    stored(&handle, &added).await;
    wait_for_sent(&handle).await;
    let device = handle.device_id();
    handle.close().await.unwrap();
    let before = computer.stored();

    let store = computer.directory.id();
    let handle = builder(&computer.app).reset_device(store, "Again", |_| ()).await.unwrap();
    assert_ne!(handle.device_id(), device);
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    assert_eq!(keeping_device(&handle).await, Some(handle.device_id()));
    computer.assert_still_stored(&before);
    assert_eq!(read_from_storage(&handle, "beach").await, vec![7; 3000]);
    handle.close().await.unwrap();
    let handle = builder(&computer.app).reset_device(store, "Once more", |_| ()).await.unwrap();
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    handle.delete_discarded_devices(|_| ()).await.unwrap();
    computer.assert_still_stored(&before);
    assert_eq!(read_from_storage(&handle, "beach").await, vec![7; 3000]);
    let next = photo(&handle, "forest", vec![8; 3000]).await;
    stored(&handle, &next).await;
    handle.close().await.unwrap();
}

/// Ana's computer lost her member keys, and she restores Household in place
/// from her code. The folder stays with each object in it, and the restored
/// device reads the photo from it.
#[tokio::test]
async fn a_restore_in_place_leaves_the_storage_in_place() {
    let (computer, handle) = Computer::keeping().await;
    let added = photo(&handle, "beach", vec![7; 3000]).await;
    stored(&handle, &added).await;
    wait_for_sent(&handle).await;
    let code = handle.restore_code().await.unwrap();
    let device = handle.device_id();
    handle.close().await.unwrap();
    let before = computer.stored();

    let handle = builder(&computer.app)
        .identity_custody(CustodyChoice::InMemory)
        .restore_device(
            computer.directory.id(),
            &code,
            None,
            "Again",
            |_| Ok(()),
            |_| {},
            &uncancelled(),
        )
        .await
        .unwrap();
    assert_ne!(handle.device_id(), device);
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    assert_eq!(keeping_device(&handle).await, Some(handle.device_id()));
    computer.assert_still_stored(&before);
    assert_eq!(read_from_storage(&handle, "beach").await, vec![7; 3000]);
    handle.close().await.unwrap();
}

/// The disk fills. A photo that Ana adds is refused, and a change of hers
/// waits to go into the folder. Once there is room again and the wait ends,
/// the change is sent with no call from the app, and the photo can be added.
#[tokio::test]
async fn sync_goes_on_once_the_disk_has_room() {
    let computer = Computer::kept().await;
    let clock = Arc::new(FixedClock::new(SystemTime::now()));
    let handle = builder(&computer.app)
        .clock(clock.clone())
        .open(computer.directory.id(), |_| ())
        .await
        .unwrap();
    let full = Arc::new(AtomicBool::new(true));
    let disk = full.clone();
    handle.test_kept_storage().test_hook(Some(Arc::new(move |step| match step {
        KeptStorageStep::Write if disk.load(Ordering::SeqCst) => {
            Err(io::ErrorKind::StorageFull.into())
        }
        _ => Ok(()),
    })));
    handle.start_sync().await.unwrap();
    let refused = handle
        .stage_files(|batch| {
            Ok::<_, CovenError>(batch.put_file("photos", vec![7; 3000], Place::Cloud))
        })
        .await
        .map(drop);
    assert!(
        matches!(refused, Err(CovenError::Database(ref error)) if error.is_disk()),
        "{refused:?}"
    );
    handle
        .write(|sql| {
            sql.execute("INSERT INTO photos(id) VALUES('forest')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    within(
        handle
            .test_sync_status()
            .wait_for(|status| matches!(status.state, SyncState::StorageFull { .. })),
    )
    .await;
    let wait = connection_wait(&handle, |_| true).await;
    full.store(false, Ordering::SeqCst);
    clock.set(wait.not_before);
    within(wait_for_sent(&handle)).await.unwrap();
    photo(&handle, "beach", vec![7; 3000]).await;
    handle.close().await.unwrap();
}

/// Deleting the store from the computer that keeps it deletes the folder
/// with it.
#[tokio::test]
async fn deleting_the_store_deletes_its_storage() {
    let (computer, handle) = Computer::keeping().await;
    assert!(computer.storage().exists());
    handle.delete_store(IfUnsent::Refuse, |_| ()).await.unwrap();
    assert!(!computer.storage().exists());
    assert!(computer.app.stores().await.unwrap().is_empty());
}
