//! What a value costs in a snapshot (D7).
//!
//! The `a_snapshot_stays_flat_after_*` tests each bound a snapshot's size by
//! the row's current value and a fixed overhead, with no term per edit or per
//! snapshot announced, for a lone device and for one whose second device
//! writes past each edit. The `snapshot-growth` measurement (scripts/perf.sh)
//! shows how the bytes grow with a cell's history.
#![cfg(feature = "test-utils")]

use coven::{Coven, CovenHandle, MemoryStorage};
use coven_builder::test_support::passed;
use coven_format::snapshot::section;
use grace_clock::GraceClock;
use std::sync::Arc;

#[path = "support/grace_clock.rs"]
mod grace_clock;
#[path = "support/notes.rs"]
mod notes;
use notes::{notes_builder, notes_store_builder, owner_key, write, Case};

/// What a snapshot of the notes store holds besides its rows' current
/// values: the rows' identities and generations, the synced column, each
/// row's creation, the records and entries of the writes still current and
/// of each device's last write, the original admin and key-copy slots, the
/// announcements its writer still keeps, and the last claims. Nothing in it
/// grows with the number of edits or of snapshots announced.
const OVERHEAD: u64 = 4096;

/// The notes store restored on a second device of the same member, syncing.
async fn second_device(
    storage: &Arc<MemoryStorage>,
    clock: &Arc<GraceClock>,
    handle: &CovenHandle,
    root: &std::path::Path,
) -> CovenHandle {
    let code = handle.restore_code().await.unwrap();
    let (_cancelling, cancel) = tokio::sync::watch::channel(false);
    let restored = coven::restore_from_code(
        notes_builder(Coven::in_memory(root.into()).builder().clock(clock.clone()))
            .storage_connector(Arc::new(storage.for_device())),
        &code,
        Some(owner_key()),
        "Ana's phone",
        |_| {},
        &cancel,
    )
    .await
    .unwrap();
    restored.start_sync().await.unwrap();
    restored
}

/// The phone reads what the laptop landed, then lands a write past it: its
/// own row's first value, or a new one after `written` of the laptop's
/// edits.
async fn write_past(phone: &CovenHandle, written: usize) {
    passed(phone).await;
    let value = written.to_string();
    phone
        .write(move |sql| {
            sql.execute(
                "INSERT INTO notes VALUES('phone', ?1) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
                [value],
            )?;
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    passed(phone).await;
}

/// A snapshot holds a row's current value once, and nothing of the edits
/// that replaced it once every device that can still write has written past
/// them (coven.md §16.7): no value a write replaced, no entry of a past change, and
/// no applied write's entry. A lone device writes past its own edits; with a
/// second device, that device lands a write after each batch of edits. A
/// snapshot that kept a fixed record per edit would grow by about 200 bytes
/// an edit, which `OVERHEAD` leaves no room for at twenty edits.
///
/// The passes announce snapshots as they go, and a week of grace passes
/// after each batch, so the floor's `first` moves on: a snapshot holds the
/// announcements no rule reads only until its writer forgets them (§16.8).
/// One that kept every announcement would grow by about 265 bytes a
/// snapshot, past `OVERHEAD` by twenty edits.
async fn check_a_snapshot_holds_a_rows_current_value_and_no_edit_every_device_wrote_past(
    case: Case,
    second: bool,
) {
    let clock = GraceClock::new();
    let storage = Arc::new(MemoryStorage::builder().clock(clock.clone()).build().unwrap());
    let root = tempfile::tempdir().unwrap();
    let phone_root = tempfile::tempdir().unwrap();
    let handle = notes_store_builder(
        Coven::in_memory(root.path().into()).builder().clock(clock.clone()),
        &storage,
    )
    .await;
    write(&handle, "INSERT INTO notes VALUES('note', ?1)", case.size, b'a').await;
    passed(&handle).await;
    let phone = match second {
        true => Some(second_device(&storage, &clock, &handle, phone_root.path()).await),
        false => None,
    };
    // Each edit is a batch of its own: its pass announces a snapshot, and
    // the phone writes past it.
    for edit in 0..case.edits {
        let fill = b'b' + (edit % 24) as u8;
        write(&handle, "UPDATE notes SET body = ?1 WHERE id = 'note'", case.size, fill).await;
        passed(&handle).await;
        if let Some(phone) = &phone {
            write_past(phone, edit + 1).await;
        }
        clock.pass_grace();
    }
    let written = case.edits;
    if case.delete {
        handle
            .write(|sql| {
                sql.execute("DELETE FROM notes WHERE id = 'note'", [])?;
                Ok::<_, coven::CovenError>(())
            })
            .await
            .unwrap();
        passed(&handle).await;
        if let Some(phone) = &phone {
            write_past(phone, written + 1).await;
        }
    }
    passed(&handle).await;
    passed(&handle).await;
    let sections = handle.test_snapshot_section_bytes().await.unwrap();
    let total: u64 = sections.iter().sum();
    handle.close().await.unwrap();
    if let Some(phone) = phone {
        phone.close().await.unwrap();
    }
    let current = if case.delete { 0 } else { case.size as u64 };
    eprintln!(
        "{:>7} {:>4} {:>5} {second:>5}: {:>7} beyond the value, {:>6} of announcements",
        case.size,
        case.edits,
        case.delete,
        total.saturating_sub(current),
        sections[section::ANNOUNCEMENT]
    );
    let bound = current + OVERHEAD;
    assert!(
        total <= bound,
        "a value of {} bytes, {} edits, deleted {}, a second device {second}: {total} snapshot bytes, bound {bound}",
        case.size,
        case.edits,
        case.delete
    );
}

// One test for each of the value sizes, edit counts and device counts the
// snapshot's size is bounded for, so they run in parallel and names
// the one that fails. A large value shows that no replaced value stays after
// a few edits; a small one shows that no record, and no announcement, stays
// for each of twenty edits: at 200 bytes an edit and 265 bytes a snapshot,
// twenty of them pass `OVERHEAD`, and the size is as flat at a thousand.
coven_foundation::test_cases! {
    tokio::test(flavor = "multi_thread");
    check_a_snapshot_holds_a_rows_current_value_and_no_edit_every_device_wrote_past;
    a_snapshot_stays_flat_after_20_edits_of_1_kib_alone(Case { size: 1024, edits: 20, delete: false }, false);
    a_snapshot_stays_flat_after_20_edits_of_1_kib_with_a_second_device(Case { size: 1024, edits: 20, delete: false }, true);
    a_snapshot_stays_flat_after_10_edits_of_256_kib_alone(Case { size: 262144, edits: 10, delete: false }, false);
    a_snapshot_stays_flat_after_10_edits_of_256_kib_with_a_second_device(Case { size: 262144, edits: 10, delete: false }, true);
    a_snapshot_stays_flat_after_2_edits_of_16_kib_then_deleted_alone(Case { size: 16384, edits: 2, delete: true }, false);
    a_snapshot_stays_flat_after_2_edits_of_16_kib_then_deleted_with_a_second_device(Case { size: 16384, edits: 2, delete: true }, true);
}
