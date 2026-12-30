//! What a store's edits cost on its devices: the bytes the database takes for
//! a row as its columns are edited, and the time a device takes to commit an
//! edit and to read another device's.
//!
//! A store has two devices of one member. Ana's Mac writes the rows and edits
//! them in the edited cases; her phone reads each slot. In the cases where the
//! phone writes, it lands an edit of the first note after each turn of edits,
//! so no device can still name what an earlier edit replaced. In the
//! `_idle_device` cases it lands nothing after the rows, so both devices keep
//! what a late write of the phone could name (coven.md §16.7).

use crate::{notes::owner_key, snapshot_growth::store_pages};
use coven::{
    Coven, CovenBuilder, CovenHandle, MemoryStorage, Migration, RowIdentity, SecretText, Storage,
    SyncedTable,
};
use coven_builder::test_support::passed;
use coven_database::test_utils::{report_cost, report_time};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const ROWS: usize = 5_000;
const EDITS: usize = 10;
/// The edited rows of one write.
const ROWS_PER_WRITE: usize = 500;
/// The writes that edit one row each, a different row for each write. Some of
/// them wait milliseconds for background work. Among a few hundred writes, which
/// run in about 100 ms, the share that waits varies, and the middle time varies
/// with it. Among this many it stays steady.
const SINGLE_EDITS: usize = 4_000;

/// The columns that an edit sets.
#[derive(Clone, Copy)]
enum Columns {
    Title,
    /// Each column but the key.
    Each,
}

/// One store: what its rows go through, and what the other device does.
#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    /// What each of the `EDITS` turns sets, or none when no turn edits the rows.
    edited: Option<Columns>,
    /// Whether the other device lands an edit after each turn, and one at the
    /// end.
    phone_writes: bool,
}

fn configured(builder: CovenBuilder) -> CovenBuilder {
    builder.synced_tables(vec![SyncedTable::new("notes", RowIdentity::IndependentUuid)]).migrations(
        vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL,
               body TEXT NOT NULL, kind TEXT, place INTEGER, seen INTEGER);",
        )],
    )
}

fn id(row: usize) -> String {
    format!("00000000-0000-4000-8000-{row:012x}")
}

/// Commit one write that edits `rows`, and say how long its commit took.
async fn edit(
    handle: &CovenHandle,
    rows: std::ops::Range<usize>,
    turn: usize,
    columns: Columns,
) -> Duration {
    let started = Instant::now();
    handle
        .write(move |sql| {
            for row in rows {
                match columns {
                    Columns::Each => sql.execute(
                        "UPDATE notes SET title=?1, body=?2, kind=?3, place=?4, seen=?5 WHERE id=?6",
                        (
                            format!("Note {row} at {turn}"),
                            format!("Body {row} at {turn}, forty characters long."),
                            format!("kind {turn}"),
                            turn as i64,
                            turn as i64 + 1,
                            id(row),
                        ),
                    )?,
                    Columns::Title => sql.execute(
                        "UPDATE notes SET title=?1 WHERE id=?2",
                        (format!("Note {row} at {turn}"), id(row)),
                    )?,
                };
            }
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    started.elapsed()
}

/// The phone lands an edit that read each slot so far, and the Mac reads it.
async fn phone_edit(mac: &CovenHandle, phone: &CovenHandle, turn: usize) {
    edit(phone, 0..1, 1_000 + turn, Columns::Title).await;
    passed(phone).await;
    passed(mac).await;
}

/// How long the edits of `EDITS` turns take.
struct Times {
    /// To commit one row of a write of `ROWS_PER_WRITE`.
    commit: Duration,
    /// For the other device's pass that reads the edits, for each row.
    read: Duration,
}

/// The Mac edits each row in `EDITS` turns.
async fn edit_rows(
    mac: &CovenHandle,
    phone: &CovenHandle,
    columns: Columns,
    phone_writes: bool,
) -> Times {
    let (mut committing, mut reading) = (Duration::ZERO, Duration::ZERO);
    for turn in 0..EDITS {
        for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
            committing += edit(mac, first..first + ROWS_PER_WRITE, turn, columns).await;
        }
        passed(mac).await;
        let started = Instant::now();
        passed(phone).await;
        reading += started.elapsed();
        if phone_writes {
            phone_edit(mac, phone, turn).await;
        }
    }
    let edits = (ROWS * EDITS) as u32;
    Times { commit: committing / edits, read: reading / edits }
}

/// How long the Mac takes to commit a write that edits one row, as a person
/// makes it: the median.
async fn one_edit(mac: &CovenHandle, columns: Columns) -> Duration {
    let mut times = Vec::new();
    for turn in 0..SINGLE_EDITS {
        times.push(edit(mac, turn..turn + 1, 100 + turn, columns).await);
    }
    times.sort();
    times[SINGLE_EDITS / 2]
}

async fn measure(case: Case) {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let root = tempfile::tempdir().unwrap();
    let mac = configured(Coven::in_memory(root.path().into()).builder())
        .storage_connector(storage.clone())
        .create_store("Notes", "Ana's Mac", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    mac.setup_s3_storage(storage.config(), "key".into(), SecretText::new("secret".into()), |_| {})
        .await
        .unwrap();
    mac.start_sync().await.unwrap();
    let code = mac.restore_code().await.unwrap();
    let phone_root = tempfile::tempdir().unwrap();
    let (_cancelling, cancel) = tokio::sync::watch::channel(false);
    let phone = coven::restore_from_code(
        configured(Coven::in_memory(phone_root.path().into()).builder())
            .storage_connector(Arc::new(storage.for_device())),
        &code,
        Some(owner_key()),
        "Ana's phone",
        |_| {},
        &cancel,
    )
    .await
    .unwrap();
    phone.start_sync().await.unwrap();

    for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
        mac.write(move |sql| {
            for row in first..first + ROWS_PER_WRITE {
                sql.execute(
                    "INSERT INTO notes VALUES(?1,?2,?3,'kind',0,1)",
                    (
                        id(row),
                        format!("Note {row}"),
                        format!("Body {row}, some forty characters long."),
                    ),
                )?;
            }
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    }
    passed(&mac).await;
    passed(&phone).await;

    let times = match case.edited {
        Some(columns) => Some((columns, edit_rows(&mac, &phone, columns, case.phone_writes).await)),
        None => None,
    };
    if case.phone_writes {
        phone_edit(&mac, &phone, EDITS).await;
        passed(&phone).await;
    }

    println!("{}:", case.name);
    for (device, handle) in [("mac", &mac), ("phone", &phone)] {
        let pages = store_pages(handle).await;
        let total: i64 = pages.iter().map(|(_, bytes)| bytes).sum();
        let app: i64 =
            pages.iter().filter(|(name, _)| name.contains("notes")).map(|(_, bytes)| bytes).sum();
        let own = (total - app) as f64 / ROWS as f64;
        report_cost(
            &format!("edited_store/{}/{device}/coven_bytes_per_row", case.name),
            own,
            "count",
        );
        println!(
            "  {device}: {own:.0} bytes a row beside the app's {:.0}",
            app as f64 / ROWS as f64
        );
        for (name, bytes) in pages.iter().filter(|(_, bytes)| *bytes > ROWS as i64 * 8) {
            println!("    {:>7.1} {name}", *bytes as f64 / ROWS as f64);
        }
    }
    // After the sizes: a row edited alone leaves cells that name a write of their
    // own, whose row in `_coven_writes` stays.
    if let Some((columns, Times { commit, read })) = times {
        let one_edit = one_edit(&mac, columns).await;
        report_time(&format!("edited_store/{}/commit_per_row", case.name), commit);
        report_time(&format!("edited_store/{}/read_per_row", case.name), read);
        report_time(&format!("edited_store/{}/one_edit", case.name), one_edit);
        println!("  an edited row: {commit:?} to commit, {read:?} for a pass that reads it");
        println!("  one edit alone: {one_edit:?}");
    }
    mac.close().await.unwrap();
    phone.close().await.unwrap();
}

/// The bytes and times of each case.
pub(crate) async fn edited_store() {
    for (name, edited, phone_writes) in [
        ("unedited", None, true),
        ("one_column", Some(Columns::Title), true),
        ("each_column", Some(Columns::Each), true),
        ("one_column_idle_device", Some(Columns::Title), false),
        ("each_column_idle_device", Some(Columns::Each), false),
    ] {
        measure(Case { name, edited, phone_writes }).await;
    }
}
