//! A snapshot that several devices wrote, each one a file of the rows that
//! changed: devices load it, add to it, and refuse a damaged file of it
//! (§16.2, §19.1).
#![cfg(feature = "test-utils")]
use coven_format::sequence::SnapshotFile;
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync_base::{Refusal, SyncError};

/// The files of the newest usable store snapshot that `device` applied.
async fn files(device: &Device) -> Vec<SnapshotFile> {
    let history = device.history().await;
    history.newest_usable(&Audience::Store).unwrap().1.files().to_vec()
}

/// `device` changes the notes and takes a snapshot of the store.
async fn change_and_snapshot(device: &Device, change: &'static str) {
    device
        .database()
        .write(move |sql| {
            sql.execute_batch(change)?;
            Ok(())
        })
        .await
        .unwrap();
    device.sync.pass().await.unwrap();
    device.sync.operations().snapshot(Audience::Store).await.unwrap();
}

/// Ana, Ben and Ana's new laptop write a file each. The laptop loaded the first
/// two from the floor. A phone that loads the three has the notes that Ana's
/// device has from the slots.
#[tokio::test]
async fn devices_add_files_in_turn() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    change_and_snapshot(&ana, "INSERT INTO notes VALUES('a','one'),('b','two'),('c','three')")
        .await;
    ben.sync.pass().await.unwrap();
    change_and_snapshot(&ben, "UPDATE notes SET title='edited' WHERE id='a'").await;
    ana.sync.pass().await.unwrap();
    ana.retain_sequence().await.unwrap();

    let laptop = group.laptop(&ana).await;
    change_and_snapshot(&laptop, "DELETE FROM notes WHERE id='b'").await;
    let named = files(&laptop).await;
    let writers: Vec<_> = named.iter().map(|file| file.device).collect();
    assert_eq!(writers, [ana.device_id(), ben.device_id(), laptop.device_id()]);
    assert!(named.windows(2).all(|files| files[0].through == files[1].after), "{named:?}");
    assert_eq!(named.iter().map(|file| file.rows).collect::<Vec<_>>(), [3, 1, 1]);

    ana.sync.pass().await.unwrap();
    ana.retain_sequence().await.unwrap();
    let phone = group.laptop(&ana).await;
    ana.sync.pass().await.unwrap();
    assert_eq!(rows(phone.database()).await, rows(ana.database()).await);
    assert_eq!(rows(ana.database()).await.len(), 2);
    for device in [&ana, &ben, &laptop, &phone] {
        device.database().close().await.unwrap();
    }
}

/// Storage damaged the second of a snapshot's three files. The reload names
/// that file, keeps nothing that it staged, and leaves the notes as they were.
#[tokio::test]
async fn a_damaged_file_of_a_snapshot_is_the_one_refused() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    change_and_snapshot(&ana, "INSERT INTO notes VALUES('a','one'),('b','two')").await;
    change_and_snapshot(&ana, "UPDATE notes SET title='edited' WHERE id='a'").await;
    change_and_snapshot(&ana, "DELETE FROM notes WHERE id='b'").await;
    ben.sync.pass().await.unwrap();
    let history = ben.history().await;
    let (_, announcement) = history.newest_usable(&Audience::Store).unwrap();
    let [_, second, _] = announcement.files() else { panic!("three files") };
    let damaged =
        coven_sync_objects::snapshot_object::path(group.store, &announcement.id(second)).unwrap();
    group.storage.corrupt_byte(&damaged, second.size as usize / 2).await.unwrap();

    let before = rows(ben.database()).await;
    let refused = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(&refused, Err(SyncError::Damaged(object))
            if object.path == damaged.as_str()
                && matches!(object.failure, Refusal::WrongIdentity { .. })),
        "{refused:?}"
    );
    assert_eq!(ben.database().staged_snapshot_records().await.unwrap(), 0);
    assert_eq!(rows(ben.database()).await, before);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana replaces the store's key. Her next store snapshot is one whole file with
/// the new key, since a new device finds that key alone in the floor. The floor
/// then names it, and her new laptop loads it.
#[tokio::test]
async fn a_replaced_store_key_makes_the_next_store_file_whole() {
    let group = Group::new();
    let ana = group.created().await;
    change_and_snapshot(&ana, "INSERT INTO notes VALUES('a','one'),('b','two')").await;
    change_and_snapshot(&ana, "UPDATE notes SET title='edited' WHERE id='a'").await;
    let [_, last] = &files(&ana).await[..] else { panic!("two files") };
    let old = last.key;
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    change_and_snapshot(&ana, "INSERT INTO notes VALUES('c','three')").await;
    let named = files(&ana).await;
    let [whole] = &named[..] else { panic!("one file: {named:?}") };
    assert_eq!((whole.after, whole.rows), (0, 3));
    assert_ne!(whole.key, old);

    ana.retain_sequence().await.unwrap();
    let floor = ana.stored_floor().await;
    let history = ana.history().await;
    let (slot, _) = history.newest_usable(&Audience::Store).unwrap();
    assert!(floor.header.snapshots.contains(&slot), "{:?}", floor.header);
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
