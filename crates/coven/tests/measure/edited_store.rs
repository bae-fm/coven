//! What a store's edits cost on its devices: the bytes the database takes for
//! a row as its columns are edited, and the time a device takes to commit an
//! edit and to read another device's.
//!
//! A store has two devices of one member. Ana's Mac writes the rows and edits
//! them; her phone reads each slot. In one case the phone lands a note after
//! each turn of edits, so no device can still name what an edit replaced. In
//! the other it lands nothing after the rows, so the Mac keeps what a late
//! write of the phone could name. The phone itself forgets as usual, since the
//! Mac's landed writes have read past the replaced changes and the phone's
//! queue is empty (coven.md §16.7).

use crate::notes::owner_key;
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

/// How a store's rows are edited.
#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    edits: usize,
    /// Whether an edit sets each column but the key, or `title` alone.
    every_column: bool,
    /// Whether the other device lands a write after each turn of edits.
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
    every_column: bool,
) -> Duration {
    let started = Instant::now();
    handle
        .write(move |sql| {
            for row in rows {
                if every_column {
                    sql.execute(
                        "UPDATE notes SET title=?1, body=?2, kind=?3, place=?4, seen=?5 WHERE id=?6",
                        (
                            format!("Note {row} at {turn}"),
                            format!("Body {row} at {turn}, forty characters long."),
                            format!("kind {turn}"),
                            turn as i64,
                            turn as i64 + 1,
                            id(row),
                        ),
                    )?;
                } else {
                    sql.execute(
                        "UPDATE notes SET title=?1 WHERE id=?2",
                        (format!("Note {row} at {turn}"), id(row)),
                    )?;
                }
            }
            Ok::<_, coven::CovenError>(())
        })
        .await
        .unwrap();
    started.elapsed()
}

/// The phone lands an edit that read each slot so far, and the Mac reads it.
async fn phone_edit(mac: &CovenHandle, phone: &CovenHandle, turn: usize) {
    edit(phone, 0..1, 1_000 + turn, false).await;
    passed(phone).await;
    passed(mac).await;
}

/// The bytes of the store database's pages, by table or index, largest first.
async fn pages(handle: &CovenHandle) -> Vec<(String, i64)> {
    handle
        .read(|sql| {
            Ok::<_, coven::CovenError>(sql.query(
                "SELECT name, SUM(pgsize) AS bytes FROM dbstat GROUP BY name ORDER BY bytes DESC",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .await
        .unwrap()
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

    let (mut committing, mut reading) = (Duration::ZERO, Duration::ZERO);
    for turn in 0..case.edits {
        for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
            committing += edit(&mac, first..first + ROWS_PER_WRITE, turn, case.every_column).await;
        }
        passed(&mac).await;
        let started = Instant::now();
        passed(&phone).await;
        reading += started.elapsed();
        if case.phone_writes {
            phone_edit(&mac, &phone, turn).await;
        }
    }
    // One edit in a write of its own, as a person makes it.
    let mut single = Vec::new();
    for turn in 0..if case.edits == 0 { 0 } else { 200 } {
        single.push(edit(&mac, turn..turn + 1, 100 + turn, case.every_column).await);
    }
    single.sort();
    passed(&mac).await;
    passed(&phone).await;
    if case.phone_writes {
        phone_edit(&mac, &phone, EDITS).await;
        passed(&phone).await;
    }

    println!("{}:", case.name);
    for (device, handle) in [("mac", &mac), ("phone", &phone)] {
        let pages = pages(handle).await;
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
    if case.edits > 0 {
        let edits = (ROWS * case.edits) as u32;
        report_time(&format!("edited_store/{}/commit_per_row", case.name), committing / edits);
        report_time(&format!("edited_store/{}/read_per_row", case.name), reading / edits);
        report_time(&format!("edited_store/{}/one_edit", case.name), single[single.len() / 2]);
        println!(
            "  an edited row: {:?} to commit, {:?} for a pass that reads it; one edit alone {:?}",
            committing / edits,
            reading / edits,
            single[single.len() / 2]
        );
    }
    mac.close().await.unwrap();
    phone.close().await.unwrap();
}

/// The bytes and times of each case.
pub(crate) async fn edited_store() {
    let case =
        |name, edits, every_column, phone_writes| Case { name, edits, every_column, phone_writes };
    for case in [
        case("unedited", 0, false, true),
        case("one_column", EDITS, false, true),
        case("each_column", EDITS, true, true),
        case("one_column_idle_device", EDITS, false, false),
        case("each_column_idle_device", EDITS, true, false),
    ] {
        measure(case).await;
    }
}
