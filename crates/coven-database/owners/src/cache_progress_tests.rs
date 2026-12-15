use super::*;
use crate::test_support::TestStore;
use crate::write::tests::file_write::{complete_uploads, open, stage};
use coven_database_base::Provenance;

/// A file still queued here is whole on this device: pin progress counts
/// it complete, before and after reopening (§17.8).
#[tokio::test]
async fn queued_file_counts_whole_across_reopening() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, b"bytes".to_vec(), true).await.unwrap();
    let file = db.file_ref(file).await.unwrap();
    let whole = PinProgress { files_completed: 1, files_total: 1, bytes_cached: 5, bytes_total: 5 };
    assert_eq!(db.pin_progress(vec![file.clone()]).await.unwrap(), whole);
    db.close().await.unwrap();
    let db = open(&store, Provenance::AppProvided).await;
    assert_eq!(db.pin_progress(vec![file]).await.unwrap(), whole);
    db.close().await.unwrap();
}

/// Pin answers follow the requested files' order; a file this device has no
/// record of is `None`, and a file still queued here reads as not pinned.
#[tokio::test]
async fn files_pinned_answers_in_request_order() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, b"bytes".to_vec(), true).await.unwrap();
    let absent = coven_foundation::id_source::FileId(uuid::Uuid::from_u128(1));
    let mut live = db.subscribe_files_pinned::<DbError>(vec![absent, file]);
    assert_eq!(
        live.next_inline().await.expect("the live query answers").unwrap(),
        vec![None, Some(false)]
    );
    assert_eq!(db.files_pinned(vec![file, absent]).await.unwrap(), vec![Some(false), None]);
    db.close().await.unwrap();
}

/// The live answer follows the file's pin, as `coven_pins` lists it, and
/// matches the one-shot call; it reads no merge state, which a write
/// records for no live query (§4).
#[tokio::test]
async fn a_live_pin_answer_follows_coven_pins() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, b"bytes".to_vec(), true).await.unwrap();
    complete_uploads(&db).await;
    let absent = coven_foundation::id_source::FileId(uuid::Uuid::from_u128(1));
    let mut live = db.subscribe_files_pinned::<DbError>(vec![file, absent]);
    assert_eq!(live.next_inline().await.unwrap().unwrap(), [Some(false), None]);
    let stored = db.file_ref(file).await.unwrap();
    crate::database::file_database::tests::pin_whole(&db, &stored, "whole").await.unwrap();
    assert_eq!(live.next_inline().await.unwrap().unwrap(), [Some(true), None]);
    assert_eq!(db.files_pinned(vec![file, absent]).await.unwrap(), [Some(true), None]);
    db.close().await.unwrap();
}

/// A pin answer for some files runs again for a change to those files' pins,
/// not for another file's, and repeats a file's answer as often as it is
/// requested.
#[tokio::test]
async fn a_live_pin_answer_ignores_the_pins_of_other_files() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let watched = stage(&db, b"bytes".to_vec(), true).await.unwrap();
    let other = db
        .staged_write::<_, _, _, _, coven_database_base::DbError>(
            |batch| {
                Ok(batch.put_file("files", b"others".to_vec(), coven_database_base::Place::Cloud))
            },
            |sql, file| {
                sql.execute("INSERT INTO files(id,file) VALUES('8',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    complete_uploads(&db).await;
    let mut live = db.subscribe_files_pinned::<DbError>(vec![watched, watched]);
    assert_eq!(live.next_inline().await.unwrap().unwrap(), [Some(false), Some(false)]);
    let other = db.file_ref(other).await.unwrap();
    crate::database::file_database::tests::pin_whole(&db, &other, "whole").await.unwrap();
    assert!(!live.is_marked_for_rerun());
    let watched = db.file_ref(watched).await.unwrap();
    crate::database::file_database::tests::pin_whole(&db, &watched, "watched").await.unwrap();
    assert_eq!(live.next_inline().await.unwrap().unwrap(), [Some(true), Some(true)]);
    db.close().await.unwrap();
}

/// A pin progress follow reads the cache's coverage of the requested files,
/// as the one-shot call does, and runs again for a change to the cache's
/// entries of those files, not another file's.
#[tokio::test]
async fn a_live_pin_progress_ignores_the_cache_entries_of_other_files() {
    use crate::database::file_database::cache::tests::stored_second;
    use crate::database::file_database::{tests::stored, FileDatabase};
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let size = 2 * 64 * 1024;
    let watched = stored(&db, vec![5; size]).await;
    let other = stored_second(&db, vec![6; size]).await;
    let mut live = db.subscribe_pin_progress::<DbError>(vec![watched.clone()]);
    let empty = PinProgress {
        files_completed: 0,
        files_total: 1,
        bytes_cached: 0,
        bytes_total: size as u64,
    };
    assert_eq!(live.next_inline().await.unwrap().unwrap(), empty);
    let owner = FileDatabase::new(db.clone());
    let name = |name: &str| coven_foundation::files::FileName::new(name).unwrap();
    owner.cache_range(&other, 0, 1, name("other"), vec![2; 100]).await.unwrap();
    assert!(!live.is_marked_for_rerun());
    owner.cache_range(&watched, 0, 1, name("watched"), vec![2; 100]).await.unwrap();
    let progress = live.next_inline().await.unwrap().unwrap();
    assert!(progress.bytes_cached > 0);
    assert_eq!(progress, db.pin_progress(vec![watched.clone()]).await.unwrap());
    db.close().await.unwrap();
}

/// Requested files whose sizes add past `u64::MAX` are refused naming the
/// running total and the size that did not fit, not a stand-in maximum.
#[tokio::test]
async fn pin_progress_sum_past_u64_names_the_real_numbers() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, b"bytes".to_vec(), true).await.unwrap();
    let file = db.file_ref(file).await.unwrap();
    let half = u64::MAX / 2 + 1;
    let files = vec![file.clone().planted_size(half), file.planted_size(half)];
    let error = db.pin_progress(files).await.unwrap_err();
    assert!(
        matches!(
            error,
            DbError::TotalTooLarge { field: "requested file bytes cached", total, addend }
                if total == half && addend == half
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "requested file bytes cached total 9223372036854775808 plus 9223372036854775808 exceeds 18446744073709551615"
    );
    db.close().await.unwrap();
}
