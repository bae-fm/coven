//! What a note's history costs: in its store's snapshot, in storage and in
//! the files of the devices.

use crate::notes::{notes_builder, notes_store_builder, owner_key, write, Case};
use coven::{Coven, CovenHandle, MemoryStorage, ObjectPrefix, Storage};
use coven_builder::test_support::passed;
use coven_database::test_utils::report_cost;
use coven_format::snapshot::section;
use std::sync::Arc;

/// The case whose store pages are listed by table, and which a second
/// device restores.
const LISTED: usize = 5;

/// A new store of one synced table, `notes(id, body)`, set up on `storage`
/// and syncing.
async fn notes_store(storage: &Arc<MemoryStorage>, root: &std::path::Path) -> CovenHandle {
    notes_store_builder(Coven::in_memory(root.into()).builder(), storage).await
}

/// Every file under `root` and its size, largest first.
fn files(root: &std::path::Path) -> Vec<(u64, std::path::PathBuf)> {
    let mut found = Vec::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                folders.push(entry.path());
            } else {
                found.push((entry.metadata().unwrap().len(), entry.path()));
            }
        }
    }
    found.sort();
    found.reverse();
    found
}

/// The bytes of every file under `root` whose name is `name`.
fn file_bytes(root: &std::path::Path, name: &str) -> u64 {
    files(root)
        .into_iter()
        .filter(|(_, path)| path.file_name().is_some_and(|file| file == name))
        .map(|(size, _)| size)
        .sum()
}

/// The store database's pages by table or index, largest first, as SQLite's
/// `dbstat` counts them: the bytes each one's pages take in the store file.
pub(crate) async fn store_pages(handle: &CovenHandle) -> Vec<(String, i64)> {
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

/// What is stored under the store's prefix.
#[derive(Default)]
pub(crate) struct Stored {
    /// How many snapshot bodies there are, and their bytes.
    pub(crate) snapshots: usize,
    pub(crate) snapshot_bytes: u64,
    pub(crate) slot_bytes: u64,
    /// The floor's bytes, and those of each other object.
    other_bytes: u64,
}

pub(crate) async fn stored(storage: &MemoryStorage, store: coven::StoreId) -> Stored {
    let mut stored = Stored::default();
    for object in storage.list(&ObjectPrefix::all(store)).await.unwrap() {
        if object.path.as_str().contains("/snapshots/") {
            stored.snapshots += 1;
            stored.snapshot_bytes += object.size;
        } else if object.path.slot_number().is_some() {
            stored.slot_bytes += object.size;
        } else {
            stored.other_bytes += object.size;
        }
    }
    stored
}

/// Print every table or index of `pages` holding more than one page.
fn print_pages(pages: &[(String, i64)]) {
    for (name, bytes) in pages.iter().filter(|(_, bytes)| *bytes > 4096) {
        eprintln!("  {bytes:>11} {name}");
    }
}

/// How the bytes grow with a cell's history: one note's body written once
/// and then edited n times, at a few sizes, and a note deleted after its
/// edits. The app's tables end the same size in every case, one row or none,
/// so whatever grows with n is history.
pub(crate) async fn snapshot_growth() {
    let mut cases = Vec::new();
    for size in [1 << 10, 16 << 10, 256 << 10] {
        for edits in [1, 10, 100] {
            cases.push(Case { size, edits, delete: false });
        }
    }
    cases.push(Case { size: 16 << 10, edits: 10, delete: true });
    cases.push(Case { size: 16 << 10, edits: 100, delete: true });

    println!("Snapshot sections, plaintext bytes; storage objects; this device's files.");
    println!("store.db is its file's size, and in brackets the pages its tables use.");
    println!(
        "{:>7} {:>5} {:>6} | {:>10} {:>10} {:>10} {:>10} | {:>10} {:>10} {:>7} | {:>23} {:>10}",
        "value",
        "edits",
        "delete",
        "merge rows",
        "lost",
        "authored",
        "total",
        "snapshots",
        "slots",
        "floor",
        "store.db [used]",
        "inputs.db",
    );
    for (at, case) in cases.iter().enumerate() {
        let storage = Arc::new(MemoryStorage::builder().build().unwrap());
        let root = tempfile::tempdir().unwrap();
        let handle = notes_store(&storage, root.path()).await;
        write(&handle, "INSERT INTO notes VALUES('note', ?1)", case.size, b'a').await;
        for edit in 0..case.edits {
            let fill = b'b' + (edit % 24) as u8;
            write(&handle, "UPDATE notes SET body = ?1 WHERE id = 'note'", case.size, fill).await;
        }
        if case.delete {
            handle
                .write(|sql| {
                    sql.execute("DELETE FROM notes WHERE id = 'note'", [])?;
                    Ok::<_, coven::CovenError>(())
                })
                .await
                .unwrap();
        }
        passed(&handle).await;
        passed(&handle).await;

        let sections = handle.test_snapshot_section_bytes().await.unwrap();
        let stored = stored(&storage, handle.store_id()).await;
        let (snapshots, slots, floor) =
            (stored.snapshot_bytes, stored.slot_bytes, stored.other_bytes);
        let pages = store_pages(&handle).await;
        let used: i64 = pages.iter().map(|(_, bytes)| bytes).sum();
        let code = (at == LISTED).then(|| handle.restore_code());
        let code = match code {
            Some(code) => Some(code.await.unwrap()),
            None => None,
        };
        handle.close().await.unwrap();
        let store_bytes = file_bytes(root.path(), "store.db");
        let deleted = if case.delete { "_deleted" } else { "" };
        for (name, bytes) in [
            ("snapshot_bytes", sections.iter().sum::<u64>()),
            ("store_bytes", store_bytes),
            ("store_bytes_in_tables", used as u64),
        ] {
            report_cost(
                &format!("snapshot_growth/{}x{}{deleted}/{name}", case.size, case.edits),
                bytes as f64,
                "count",
            );
        }
        println!(
            "{:>7} {:>5} {:>6} | {:>10} {:>10} {:>10} {:>10} | {:>10} {:>10} {:>7} | {:>11} [{:>9}] {:>10}",
            case.size,
            case.edits,
            case.delete,
            sections[section::MERGE],
            sections[section::LOSS],
            sections[section::PAST_CHANGE],
            sections.iter().sum::<u64>(),
            snapshots,
            slots,
            floor,
            store_bytes,
            used,
            file_bytes(root.path(), "inputs.db"),
        );
        let Some(code) = code else {
            continue;
        };
        println!("  store.db pages by table, value of {} bytes, {} edits:", case.size, case.edits);
        print_pages(&pages);

        // A second device of the same member restores the store from its
        // snapshot: what a device that only loaded the history keeps.
        let device_root = tempfile::tempdir().unwrap();
        let (_cancelling, cancel) = tokio::sync::watch::channel(false);
        let restored = coven::restore_from_code(
            notes_builder(Coven::in_memory(device_root.path().into()).builder())
                .storage_connector(Arc::new(storage.for_device())),
            &code,
            Some(owner_key()),
            "Ana's phone",
            |_| {},
            &cancel,
        )
        .await
        .unwrap();
        let pages = store_pages(&restored).await;
        let used: i64 = pages.iter().map(|(_, bytes)| bytes).sum();
        restored.close().await.unwrap();
        println!(
            "  a restored device: store.db {} [{used} used], inputs.db {}; its pages by table:",
            file_bytes(device_root.path(), "store.db"),
            file_bytes(device_root.path(), "inputs.db"),
        );
        print_pages(&pages);
    }
}
