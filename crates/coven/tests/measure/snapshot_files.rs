//! What keeping a store's snapshots current uploads: the snapshot bytes for
//! each changed row and for each byte of its slots, as rows of a filled store
//! are edited, inserted, or both (coven.md §16.2), and how long a new device
//! then takes to restore the store.
//!
//! A row's share of a snapshot is what the store's whole snapshot takes, divided
//! by its rows, so a snapshot's bytes give a number of rows, whatever the
//! snapshot has besides them.

use crate::grace_clock::GraceClock;
use crate::notes::{notes_builder, notes_store_builder, owner_key};
use crate::snapshot_growth::stored;
use coven::{Coven, CovenHandle, MemoryStorage};
use coven_builder::test_support::passed;
use coven_database::test_utils::{report_cost, report_time};
use std::{sync::Arc, time::Instant};

/// The store's rows before its changes.
const ROWS: usize = 20_000;
/// The changes: three for each row of the filled store.
const CHANGES: usize = 3 * ROWS;
const ROWS_PER_WRITE: usize = 100;

/// What each change does.
#[derive(Clone, Copy)]
enum Changes {
    /// Edits a row, a pseudorandom one.
    Edits,
    Inserts,
    /// Edits and inserts by turns.
    Both,
}

/// The row that change `at` edits: `at`'s place in a full-period generator's
/// order (a multiplier of 1 mod 4 and an odd addend, modulo a power of 2).
fn edited(at: usize) -> usize {
    const PERIOD: usize = 1 << 20;
    let mut x = at % PERIOD;
    for _ in 0..3 {
        x = (x * 663_885 + 1_013_904_223) % PERIOD;
        x ^= x >> 10;
    }
    x % ROWS
}

fn id(row: usize) -> String {
    format!("{row:016}")
}

fn body(row: usize, at: usize) -> String {
    format!(
        "Note {row}, as of change {at}: some eighty characters that a person might write in it."
    )
}

/// Commit the changes `at..at + ROWS_PER_WRITE` in one write, and sync it.
async fn change(handle: &CovenHandle, changes: Changes, at: usize) {
    handle
        .write(move |sql| {
            for at in at..at + ROWS_PER_WRITE {
                let inserts = match changes {
                    Changes::Edits => false,
                    Changes::Inserts => true,
                    Changes::Both => at % 2 == 1,
                };
                if inserts {
                    let row = ROWS + at;
                    sql.execute("INSERT INTO notes VALUES(?1,?2)", (id(row), body(row, at)))?;
                } else {
                    let row = edited(at);
                    sql.execute("UPDATE notes SET body=?1 WHERE id=?2", (body(row, at), id(row)))?;
                }
            }
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    passed(handle).await;
}

async fn measure(name: &str, changes: Changes) {
    // The device and the storage read one clock, and it doesn't jump. So no
    // slot or snapshot passes grace: the slots' bytes alone ask for a snapshot,
    // and storage keeps each one for the count.
    let clock = GraceClock::new();
    let storage = Arc::new(MemoryStorage::builder().clock(clock.clone()).build().unwrap());
    let root = tempfile::tempdir().unwrap();
    let mac = notes_store_builder(
        Coven::in_memory(root.path().into()).builder().clock(clock.clone()),
        &storage,
    )
    .await;
    for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
        mac.write(move |sql| {
            for row in first..first + ROWS_PER_WRITE {
                sql.execute("INSERT INTO notes VALUES(?1,?2)", (id(row), body(row, 0)))?;
            }
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    }
    passed(&mac).await;
    let filled = stored(&storage, mac.store_id()).await;

    for at in (0..CHANGES).step_by(ROWS_PER_WRITE) {
        change(&mac, changes, at).await;
    }
    let end = stored(&storage, mac.store_id()).await;
    let count = end.snapshots - filled.snapshots;
    let snapshots = end.snapshot_bytes - filled.snapshot_bytes;
    let slots = end.slot_bytes - filled.slot_bytes;
    assert!(count > 0 && slots > 0, "{count} snapshots and {slots} bytes of slots");
    let rows = match changes {
        Changes::Edits => ROWS,
        Changes::Inserts => ROWS + CHANGES,
        Changes::Both => ROWS + CHANGES / 2,
    };
    let whole: u64 = mac.test_snapshot_section_bytes().await.unwrap().iter().sum();
    let row = whole as f64 / rows as f64;
    let rows_uploaded = snapshots as f64 / row / CHANGES as f64;
    let bytes_uploaded = snapshots as f64 / slots as f64;

    let code = mac.restore_code().await.unwrap();
    let phone_root = tempfile::tempdir().unwrap();
    let (_cancelling, cancel) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let phone = coven::restore_from_code(
        notes_builder(Coven::in_memory(phone_root.path().into()).builder().clock(clock))
            .storage_connector(Arc::new(storage.for_device())),
        &code,
        Some(owner_key()),
        "Ana's phone",
        |_| {},
        &cancel,
    )
    .await
    .unwrap();
    let restored = started.elapsed();

    report_cost(&format!("snapshot_files/{name}/rows_per_changed_row"), rows_uploaded, "count");
    report_cost(&format!("snapshot_files/{name}/bytes_per_slot_byte"), bytes_uploaded, "count");
    report_cost(&format!("snapshot_files/{name}/uploads"), count as f64, "count");
    report_time(&format!("snapshot_files/{name}/restore"), restored);
    println!(
        "{name}: {count} snapshots of {snapshots} bytes for {CHANGES} changed rows and {slots} \
         bytes of slots: {rows_uploaded:.2} rows for each changed row, {bytes_uploaded:.2} bytes \
         for each byte of slots; {row:.0} bytes a row; restored in {restored:?}"
    );
    mac.close().await.unwrap();
    phone.close().await.unwrap();
}

pub(crate) async fn snapshot_files() {
    for (name, changes) in
        [("edits", Changes::Edits), ("inserts", Changes::Inserts), ("both", Changes::Both)]
    {
        measure(name, changes).await;
    }
}
