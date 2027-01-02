//! How much a service stores for a library, and how much it gives (§20.11): a
//! library that is full or closed goes on syncing, and one over its downloads
//! goes on with its small writes.

use super::*;
use coven_database::Namespace;
use coven_sync::PendingRecord;

/// What opens a store of albums, whose covers' writes wait for the covers
/// (§17.4).
fn albums(app: &Coven) -> CovenBuilder {
    app.builder()
        .synced_tables(vec![
            SyncedTable::new("covers", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file").bound()),
            SyncedTable::new("tracks", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
            SyncedTable::new("notes", RowIdentity::SharedKey),
        ])
        .namespaces(vec![Namespace::new("files", Provenance::AppProvided, 1 << 30)])
        .migrations(vec![Migration::addition(
            1,
            "albums",
            "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY, file TEXT);
             CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, file TEXT);
             CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY);",
        )])
}

/// Ana's Mac with `amount` bytes of storage at the service, and her phone.
async fn two_devices(amount: u64) -> (Home, Elsewhere) {
    let home = unkept(albums).await;
    home.set_up(amount).await.unwrap();
    let phone = Elsewhere::restored_with(&home.mac, albums).await;
    (home, phone)
}

/// Add a row of `table` with a file of `bytes`.
async fn adds(handle: &CovenHandle, table: &'static str, bytes: Vec<u8>) -> FileId {
    handle
        .test_staged_write(
            move |batch| Ok::<_, CovenError>(batch.put_file("files", bytes, Place::Cloud)),
            move |sql, file| {
                sql.execute(&format!("INSERT INTO {table}(id,file) VALUES('one',?1)"), [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap()
}

/// Add the note `id`.
async fn notes(handle: &CovenHandle, id: &'static str) {
    handle
        .write(move |sql| {
            sql.execute("INSERT INTO notes(id) VALUES(?1)", [id])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
}

/// How many rows `table` has on the device.
async fn rows(handle: &CovenHandle, table: &'static str) -> i64 {
    handle
        .read(move |sql| {
            let count = format!("SELECT count(*) FROM {table}");
            Ok::<_, CovenError>(sql.query_row(&count, [], |row| row.get(0))?)
        })
        .await
        .unwrap()
}

/// Wait until an upload of the device is refused for want of room, and return
/// what the app reads of it.
async fn refused(handle: &CovenHandle) -> StorageFull {
    let mut pending: LiveQuery<_, CovenError> =
        handle.subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT record FROM coven_pending ORDER BY position",
            |row| row.get::<_, PendingRecord>(0),
        ));
    within(async {
        loop {
            let records = pending.next_inline().await.expect("the query answers").unwrap();
            let full = records.into_iter().find_map(|record| match record.reason {
                PendingReason::Storage { failure: StorageFailure::StorageFull(full), .. } => {
                    Some(full)
                }
                _ => None,
            });
            if let Some(full) = full {
                return full;
            }
        }
    })
    .await
    .unwrap()
}

/// The file is in storage, as the phone reads it.
async fn arrives(phone: &CovenHandle, file: FileId, bytes: &[u8]) {
    passed(phone).await;
    let file = phone.file_ref(file).await.unwrap();
    assert!(phone.read_file(&file, &FileLease::for_test().await).await.unwrap() == bytes);
}

/// The library takes no new file: it is full, or its amount has ended. Ana
/// imports an album with a cover, and writes a note. The track waits, and the
/// app reads how much storage there is and what is used. The cover, both rows
/// and the note reach her phone. The track goes once a later permit makes room.
async fn a_library_that_takes_no_file_goes_on_syncing(closed: bool) {
    let (amount, limit) =
        if closed { (GB, StorageLimit::Ended) } else { (100_000, StorageLimit::Amount) };
    let (home, phone) = two_devices(amount).await;
    let store = home.mac.store_id();
    if closed {
        home.mac.present_storage_permit(&home.service.permit(store, 2, amount, 1)).await.unwrap();
    }
    let (cover, track) = (vec![5; 90_000], vec![6; 200_000]);
    let cover_id = adds(&home.mac, "covers", cover.clone()).await;
    let track_id = adds(&home.mac, "tracks", track.clone()).await;
    notes(&home.mac, "rating").await;
    wait_for_sent(&home.mac).await;
    let full = refused(&home.mac).await;
    assert_eq!((full.limit, full.amount), (limit, amount));
    assert!(full.used < full.amount + 200_000, "{full:?}");
    arrives(&phone.handle, cover_id, &cover).await;
    assert_eq!(rows(&phone.handle, "tracks").await, 1);
    assert_eq!(rows(&phone.handle, "notes").await, 1);
    let told = home.mac.storage_amount().await.unwrap();
    assert_eq!(told.amount, amount);
    assert!(told.used > 90_000, "{told:?}");

    home.mac.present_storage_permit(&home.service.permit(store, 3, GB, FAR)).await.unwrap();
    let file = home.mac.file_ref(track_id).await.unwrap();
    photo_rows::stored(&home.mac, &file).await;
    wait_for_sent(&home.mac).await;
    arrives(&phone.handle, track_id, &track).await;
    let older = home.mac.present_storage_permit(&home.service.permit(store, 2, amount, 1)).await;
    let Err(SyncError::Storage(older)) = older else { panic!("an old permit: {older:?}") };
    assert_eq!(older.failure(), StorageFailure::PermitRefused(PermitRefusal::Replaced));
    phone.close().await;
    home.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_library_that_takes_no_file_goes_on_syncing;
    a_full_library_goes_on_syncing(false);
    a_closed_library_goes_on_syncing(true);
}

/// A full library has used up what it may store of covers too. Ana's cover
/// can't upload, and its write and the note after it wait. Her app says what is
/// full. She gives the cover up, and the note reaches her phone.
#[tokio::test]
async fn giving_up_a_cover_with_no_room_lets_later_writes_go() {
    let (home, phone) = two_devices(1000).await;
    home.service.use_up_bound_files(home.mac.store_id());
    adds(&home.mac, "covers", vec![5; 90_000]).await;
    notes(&home.mac, "rating").await;
    let full = refused(&home.mac).await;
    assert_eq!(full.limit, StorageLimit::BoundFiles);
    passed(&home.mac).await;
    assert_eq!(home.mac.test_queued_writes().await.unwrap().len(), 2);
    passed(&phone.handle).await;
    assert_eq!(rows(&phone.handle, "notes").await, 0);

    home.mac
        .write(|sql| {
            sql.execute("DELETE FROM covers", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    wait_for_sent(&home.mac).await;
    passed(&phone.handle).await;
    assert_eq!(rows(&phone.handle, "notes").await, 1);
    assert_eq!(rows(&phone.handle, "covers").await, 0);
    phone.close().await;
    home.close().await;
}

/// The library has used up its downloads. The phone can't fetch the track, and
/// hears how long it waits. Ana's small writes still go through on both devices.
#[tokio::test]
async fn small_writes_go_through_over_the_download_limit() {
    let (home, phone) = two_devices(GB).await;
    let track = adds(&home.mac, "tracks", vec![6; 200_000]).await;
    let file = home.mac.file_ref(track).await.unwrap();
    photo_rows::stored(&home.mac, &file).await;
    wait_for_sent(&home.mac).await;
    passed(&phone.handle).await;
    home.service.use_up_downloads(home.mac.store_id());
    let file = phone.handle.file_ref(track).await.unwrap();
    let limited = phone.handle.read_file(&file, &FileLease::for_test().await).await;
    let Err(FileReadError::Storage(limited)) = limited else {
        panic!("the service gives no more downloads: {:?}", limited.map(drop));
    };
    assert_eq!(limited.failure(), StorageFailure::RateLimited);
    notes(&phone.handle, "from the phone").await;
    wait_for_sent(&phone.handle).await;
    passed(&home.mac).await;
    notes(&home.mac, "from the Mac").await;
    wait_for_sent(&home.mac).await;
    passed(&phone.handle).await;
    for device in [&home.mac, &phone.handle] {
        assert_eq!(rows(device, "notes").await, 2);
    }
    phone.close().await;
    home.close().await;
}
