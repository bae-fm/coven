//! A second device whose app is newer than the store's version restores it,
//! whatever that app's breaking migrations renamed or dropped (§13.1, §18.3,
//! §18.6).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_database::Replacement;
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use std::sync::Arc;
use std::time::Duration;

#[path = "support/discs.rs"]
mod discs;

/// The note with its album and its draft, once version 2 has renamed the
/// albums' table.
const IN_DISCS: &str =
    "SELECT n.id||' '||d.id||' '||n.draft FROM notes n JOIN discs d ON d.id=n.album";

/// What `query` reads on the device of `handle`.
async fn shown(handle: &CovenHandle, query: &'static str) -> Vec<String> {
    handle
        .read(move |sql| Ok::<_, CovenError>(sql.query(query, [], |r| r.get::<_, String>(0))?))
        .await
        .unwrap()
}

/// Each device shows `row` with `query` and has no lost value.
async fn each_shows(network: &Network, query: &'static str, row: &str) {
    for device in &network.devices {
        assert_eq!(shown(&device.handle, query).await, [row]);
        let lost = device.handle.lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
    }
}

/// The version of the store that device `index` has reached.
async fn raised_to(network: &Network, index: usize) -> Option<u32> {
    let state = network.devices[index].handle.store_state().await;
    state.schema.get(&Audience::Store).map(|version| version.number)
}

/// Restore Ana's second device with the app as it is now, and sync it alone
/// until it has rebuilt and raised the store to `version`: her first device,
/// on an older app, stops at the raise.
async fn restore_and_raise(network: &mut Network, version: u32) {
    network.restore_from(1, 0).await;
    for _ in 0..3 {
        network.sync(1).await;
    }
    assert_eq!(raised_to(network, 1).await, Some(version));
}

/// Ana's device, the only one, has synced an album and its note. Version 2 is
/// `migration`, with `tables`: her device updates, raises and syncs, and her
/// second device restores with version 2.
async fn a_restore_after_a_raise(
    migration: Migration,
    tables: Vec<SyncedTable>,
    query: &'static str,
) {
    let mut network = discs::network().await;
    discs::write_album_and_note(&network.devices[0].handle).await;
    network.sync(0).await;
    network.update_app(vec![discs::initial(), migration]);
    network.update_tables(tables);
    network.update(0).await;
    network.quiet().await;
    assert_eq!(raised_to(&network, 0).await, Some(2));
    network.restore_from(1, 0).await;
    network.quiet().await;
    each_shows(&network, query, "n a draft").await;
    network.close().await;
}

#[tokio::test]
async fn a_restore_after_a_raise_shows_the_rows_of_a_renamed_table() {
    a_restore_after_a_raise(
        discs::renamed_to_discs(OldWrites::Drop),
        vec![discs::albums("discs"), discs::notes()],
        IN_DISCS,
    )
    .await;
}

#[tokio::test]
async fn a_restore_after_a_raise_shows_the_rows_of_a_renamed_column() {
    let tables = vec![discs::albums("albums"), discs::notes()];
    a_restore_after_a_raise(
        Migration::breaking(
            2,
            "disc",
            "ALTER TABLE notes RENAME COLUMN album TO disc",
            OldWrites::Drop,
            tables.clone(),
        ),
        tables,
        "SELECT n.id||' '||a.id||' '||n.draft FROM notes n JOIN albums a ON a.id=n.disc",
    )
    .await;
}

/// Version 2 renames the albums' table and version 3 drops the notes' drafts.
/// Ana's second device restores with version 3, two versions ahead of the
/// writes, and then her first device updates to it. `raised` says whether her
/// first device raised the store to version 2 before.
async fn a_restore_past_a_rename_and_a_dropped_column(raised: bool) {
    let mut network = discs::network().await;
    discs::write_album_and_note(&network.devices[0].handle).await;
    network.sync(0).await;
    let mut migrations = vec![discs::initial(), discs::renamed_to_discs(OldWrites::Drop)];
    let tables = vec![discs::albums("discs"), discs::notes()];
    network.update_tables(tables.clone());
    if raised {
        network.update_app(migrations.clone());
        network.update(0).await;
        network.quiet().await;
        assert_eq!(raised_to(&network, 0).await, Some(2));
    }
    migrations.push(Migration::breaking(
        3,
        "no drafts",
        "ALTER TABLE notes DROP COLUMN draft",
        OldWrites::Drop,
        tables,
    ));
    network.update_app(migrations);
    restore_and_raise(&mut network, 3).await;
    network.update(0).await;
    network.quiet().await;
    each_shows(&network, "SELECT n.id||' '||d.id FROM notes n JOIN discs d ON d.id=n.album", "n a")
        .await;
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_restore_past_a_rename_and_a_dropped_column;
    a_restore_two_versions_ahead_of_a_raised_store_shows_its_rows(true);
    a_restore_two_versions_ahead_of_a_store_nobody_raised_shows_its_rows(false);
}

/// The floor's store snapshot is from before Ana's device raised the store:
/// her second device's restore starts from it.
#[tokio::test]
async fn a_restore_from_a_floor_before_the_raise_shows_the_rows_of_a_renamed_table() {
    let mut network = discs::network().await;
    discs::write_album_and_note(&network.devices[0].handle).await;
    // A draft this large makes the next sync write a snapshot (§16.2), and
    // keeps the slots of the raise far below what asks for another, which the
    // floor would name instead. Once the snapshot is past grace, the floor
    // passes slot 1, which retention deletes (§16.6).
    network.devices[0]
        .handle
        .write(|sql| {
            sql.execute("UPDATE notes SET draft=?1", ["x".repeat(1024 * 1024 + 1)])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.move_clock(Duration::from_secs(31 * 24 * 3600));
    network.sync(0).await;
    let store = network.devices[0].store;
    let storage = network.devices[0].storage.clone();
    let first_slot = ObjectPath::slot(store, 1.try_into().unwrap());
    assert!(storage.status(&first_slot).await.unwrap().is_none());
    let floor = storage.read(&ObjectPath::floor(store)).await.unwrap();
    network.update_app(vec![discs::initial(), discs::renamed_to_discs(OldWrites::Drop)]);
    network.update_tables(vec![discs::albums("discs"), discs::notes()]);
    network.update(0).await;
    network.quiet().await;
    assert_eq!(raised_to(&network, 0).await, Some(2));
    assert_eq!(storage.read(&ObjectPath::floor(store)).await.unwrap(), floor);
    network.restore_from(1, 0).await;
    network.quiet().await;
    each_shows(
        &network,
        "SELECT n.id||' '||d.id||' '||length(n.draft) FROM notes n JOIN discs d ON d.id=n.album",
        "n a 1048577",
    )
    .await;
    network.close().await;
}

/// Ana's device, on version 1, writes an album and its note and doesn't send
/// them. Her second device restores with version 2, whose late old writes
/// `old_writes` handles, and raises the store. Then her first device updates
/// and sends the two writes, which keep version 1 (§18.5): each device judges
/// them as late (§18.6).
async fn late_writes_of_a_renamed_table(old_writes: OldWrites) -> Network {
    let mut network = discs::network().await;
    network.devices[0].stop_sync().await;
    discs::write_album_and_note(&network.devices[0].handle).await;
    network.update_app(vec![discs::initial(), discs::renamed_to_discs(old_writes)]);
    network.update_tables(vec![discs::albums("discs"), discs::notes()]);
    restore_and_raise(&mut network, 2).await;
    let queued = network.devices[0].handle.test_queued_writes().await.unwrap();
    let versions: Vec<u32> = queued.iter().map(|write| write.header.schema_version).collect();
    assert_eq!(versions, [1, 1]);
    network.update(0).await;
    network.quiet().await;
    assert!(network.devices[0].handle.test_queued_writes().await.unwrap().is_empty());
    network
}

#[tokio::test]
async fn late_writes_of_a_renamed_table_convert_on_each_device() {
    let to_discs = OldWrites::Convert(Arc::new(|row| {
        if row.table == "albums" {
            row.table = "discs".into();
        }
        Ok(())
    }));
    let network = late_writes_of_a_renamed_table(to_discs).await;
    each_shows(&network, IN_DISCS, "n a draft").await;
    network.close().await;
}

#[tokio::test]
async fn late_writes_of_a_renamed_table_are_kept_as_lost_values_under_drop() {
    let network = late_writes_of_a_renamed_table(OldWrites::Drop).await;
    for device in &network.devices {
        let rows = "SELECT id FROM discs UNION ALL SELECT id FROM notes";
        assert!(shown(&device.handle, rows).await.is_empty());
        let lost = device.handle.lost_values().await.unwrap();
        let mut kept: Vec<&str> = lost.iter().map(|value| value.table.as_str()).collect();
        kept.sort_unstable();
        assert_eq!(kept, ["albums", "notes"], "{lost:?}");
        for value in &lost {
            assert!(value.frozen, "{value:?}");
            assert_eq!(value.replaced_by, Replacement::SchemaChange { version: 2 });
        }
    }
    network.close().await;
}
