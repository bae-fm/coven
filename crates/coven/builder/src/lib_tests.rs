use crate::*;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::id_source::SequentialIds;
use coven_storage::ObjectPath;
use coven_storage::Storage;
use coven_sync::PendingRecord;
use std::{
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

pub(crate) use crate::test_support::*;

#[path = "authentication_tests.rs"]
pub(crate) mod authentication;
#[path = "coven_write_tests.rs"]
mod coven_write;
#[path = "file_tests.rs"]
mod file;
#[path = "handle_tests.rs"]
mod handle;
#[path = "handle_delete_tests.rs"]
mod handle_delete;
#[path = "handle_device_only_tests.rs"]
mod handle_device_only;
#[path = "handle_discarded_devices_tests.rs"]
mod handle_discarded_devices;
#[path = "handle_file_cleanup_tests.rs"]
mod handle_file_cleanup;
#[path = "handle_local_bytes_tests.rs"]
mod handle_local_bytes;
#[path = "handle_sync_tests.rs"]
mod handle_sync;
#[path = "handle_sync_status_tests.rs"]
mod handle_sync_status;
#[path = "handle_transfers_tests.rs"]
mod handle_transfers;
#[path = "handle_uploads_tests.rs"]
mod handle_uploads;
#[path = "handle_writes_tests.rs"]
mod handle_writes;
#[path = "storage_tests.rs"]
mod storage;
#[path = "storage_admin_tests.rs"]
mod storage_admin;
#[path = "storage_folders_tests.rs"]
pub(crate) mod storage_folders;
#[path = "storage_operations_tests.rs"]
mod storage_operations;
#[path = "storage_setup_tests.rs"]
mod storage_setup;

struct Generator(u64);
impl Generator {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e3779b97f4a7c15)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

async fn random_write(handle: &CovenHandle, random: &mut Generator, audience: String) {
    let action = random.next() % 8;
    let circle_row =
        uuid::Uuid::from_u128(0x00000000000070008000000000000000 | (random.next() % 16) as u128)
            .to_string();
    let parent = format!("p{}", random.next() % 16);
    let child = format!("c{}", random.next() % 24);
    let label = format!("label{}", random.next() % 10);
    let value = (random.next() % 1000) as i64;
    handle.write(move |sql| {
        match action {
            0 => { sql.execute("INSERT OR IGNORE INTO parents(id,label,value) VALUES(?1,?2,?3)", (&parent,&label,value))?; }
            1 => { sql.execute("UPDATE parents SET value=?1 WHERE id=?2", (value,&parent))?; }
            2 => { sql.execute("UPDATE OR IGNORE parents SET label=?1 WHERE id=?2", (&label,&parent))?; }
            3 => { sql.execute("DELETE FROM parents WHERE id=?1", [&parent])?; }
            4 => { sql.execute("INSERT OR IGNORE INTO children SELECT ?1,id,?2 FROM parents WHERE id=?3", (&child,value,&parent))?; }
            5 => { sql.execute("UPDATE children SET value=?1 WHERE id=?2", (value,&child))?; }
            6 => { sql.execute("DELETE FROM children WHERE id=?1", [&child])?; }
            7 => { sql.execute("INSERT INTO circle_notes(id,value,audience) VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE SET value=excluded.value", (&circle_row,value,&audience))?; }
            _ => unreachable!(),
        }
        Ok::<_, CovenError>(())
    }).await.unwrap();
}

/// A network's devices' clock moves only by the passes the test asks for, a
/// second each: one as device 0 sets up, one as it reads the join's request,
/// one as device 1 first syncs, and six as both settle. No wait of device
/// 0's invite, which looks for the request between those passes, passes on
/// its own.
#[tokio::test]
async fn a_join_moves_the_clock_only_by_its_passes() {
    let network = Network::new(2).await;
    assert_eq!(network.clock.now(), UNIX_EPOCH + Duration::from_secs(1009));
    network.close().await;
}

/// A network of two to four devices, by the seed, takes 80 random writes,
/// syncs, outages and key changes, then converges.
async fn a_network_converges_from_seed(seed: u64) {
    let task = tokio::spawn(async move {
        let mut random = Generator::new(seed);
        let mut network = Network::new(2 + (seed % 3) as usize).await;
        let circle = crate::tests::circle(&network.devices[0].handle, "Friends").await;
        for device in &network.devices[1..] {
            let member =
                device.handle.members().await.unwrap().into_iter().find(|m| m.is_self).unwrap().id;
            network.devices[0].handle.circles().add_member(circle, &member).await.unwrap();
        }
        network.quiet().await;
        let mut online = vec![true; network.devices.len()];
        for step in 0..80 {
            let index = (random.next() as usize) % network.devices.len();
            if random.next().is_multiple_of(4) {
                online[index] = random.next().is_multiple_of(2);
                network.devices[index].storage.set_online(online[index]);
            }
            let audience =
                if random.next().is_multiple_of(3) { circle.to_string() } else { "store".into() };
            random_write(&network.devices[index].handle, &mut random, audience).await;
            let syncing = (random.next() as usize) % network.devices.len();
            if online[syncing] {
                network.sync(syncing).await;
            }
            if [19, 39, 59].contains(&step) {
                for (i, device) in network.devices.iter().enumerate() {
                    device.storage.set_online(true);
                    online[i] = true;
                }
                network.quiet().await;
                match step {
                    19 => {
                        let member = network.devices[1]
                            .handle
                            .members()
                            .await
                            .unwrap()
                            .into_iter()
                            .find(|m| m.is_self)
                            .unwrap()
                            .id;
                        network.devices[0]
                            .handle
                            .circles()
                            .remove_member(circle, &member)
                            .await
                            .unwrap();
                        network.quiet().await;
                        let audience = circle.to_string();
                        network.devices[0].handle.write(move |sql| { sql.execute("INSERT INTO circle_notes(id,value,audience) VALUES('00000000-0000-7000-8000-000000000100',19,?1)", [audience])?; Ok::<_, CovenError>(()) }).await.unwrap();
                        network.quiet().await;
                        network.devices[0]
                            .handle
                            .circles()
                            .add_member(circle, &member)
                            .await
                            .unwrap();
                        network.quiet().await;
                        network.assert_converged().await;
                    }
                    39 => {
                        network.devices[0].handle.reset_store().await.unwrap();
                        network.quiet().await;
                    }
                    59 => network.raise_schema().await,
                    _ => unreachable!(),
                }
            }
        }
        for device in &network.devices {
            device.storage.set_online(true);
        }
        network.quiet().await;
        if network.devices.len() > 2 {
            let retired = network.devices.pop().unwrap();
            let member =
                retired.handle.members().await.unwrap().into_iter().find(|m| m.is_self).unwrap().id;
            network.devices[0].handle.remove_member(&member).await.unwrap();
            retired.handle.close().await.unwrap();
            network.quiet().await;
        }
        network.assert_converged().await;
        // An offline device's failed passes back off: those waits are
        // held, so only the test's passes moved the clock.
        network.assert_moved_only_by_the_test();
        network.close().await;
    });
    match tokio::time::timeout(HANG_GUARD, task).await {
        Ok(Ok(())) => {}
        result => panic!("convergence seed {seed}: {result:?}"),
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_network_converges_from_seed;
    seeded_whole_system_convergence_from_seed_0(0);
    seeded_whole_system_convergence_from_seed_1(1);
    seeded_whole_system_convergence_from_seed_2(2);
    seeded_whole_system_convergence_from_seed_7(7);
    seeded_whole_system_convergence_from_seed_42(42);
    seeded_whole_system_convergence_from_seed_31337(31337);
}

#[tokio::test]
async fn removing_a_member_after_a_replacement_key_leaves_no_key_work() {
    let network = Network::new(2).await;
    let member = network.devices[1]
        .handle
        .members()
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.is_self)
        .unwrap()
        .id;
    network.devices[1]
        .handle
        .setup_s3_storage(
            network.devices[1].storage.config(),
            "replacement-key".into(),
            SecretText::new("replacement-secret".into()),
            |_| {},
        )
        .await
        .unwrap();
    network.quiet().await;
    network.devices[0].handle.remove_member(&member).await.unwrap();
    network.devices[0].stop_sync().await;
    let owner = &network.devices[0].handle;
    // The person deletes both keys in the console; coven records nothing (§14.3).
    assert!(owner.pending().await.unwrap().is_empty());
    network.close().await;
}

#[tokio::test]
async fn a_returning_device_loads_snapshots_covering_deleted_writes_and_keeps_its_queue() {
    let network = Network::new(2).await;
    network.devices[1].stop_sync().await;
    network.devices[1]
        .handle
        .write(|sql| {
            sql.execute("INSERT INTO parents VALUES('waiting','local',7)", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let label = "x".repeat(1024 * 1024 + 1);
    network.devices[0]
        .handle
        .write(move |sql| {
            sql.execute("INSERT INTO parents VALUES('remote',?1,9)", [label])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.clock.set(network.clock.now() + Duration::from_secs(31 * 24 * 3600));
    network.sync(0).await;
    network.sync(0).await;
    // Retention moved the floor past slot 1 without waiting for device 1.
    let first = ObjectPath::slot(network.devices[0].store, 1.try_into().unwrap());
    assert!(network.devices[0].storage.status(&first).await.unwrap().is_none());
    network.devices[1].handle.start_sync().await.unwrap();
    network.quiet().await;
    assert_eq!(network.rows(1).await.0.len(), 2);
    network.assert_converged().await;
    network.close().await;
}

/// §6.2 and E5: a complete reset slot waits for its required reload body.
#[tokio::test]
async fn a_missing_reset_body_blocks_its_slot_and_applies_once_it_arrives() {
    let network = Network::new(2).await;
    let reader = &network.devices[1].handle;
    network.devices[1].stop_sync().await;
    let before = reader.applied_slot().await;
    network.devices[0].handle.reset_store().await.unwrap();
    network.sync(0).await;
    let storage = &network.devices[0].storage;
    let snapshots = snapshots(storage, network.devices[0].store).await;
    assert_eq!(snapshots.len(), 1);
    let path = &snapshots[0].path;
    let bytes = storage.read(path).await.unwrap();
    storage.delete(path).await.unwrap();
    reader.start_sync().await.unwrap();
    let mut last = reader.test_last_pass();
    let blocked = last.wait_for(|last| matches!(last, Some(LastPass::Blocked { .. }))).await;
    let Some(LastPass::Blocked { slot, reason, .. }) = blocked else { unreachable!() };
    assert!(matches!(
        reason,
        PendingReason::Storage { failure: coven_storage::StorageFailure::NotFound, .. }
    ));
    assert!(reader
        .pending()
        .await
        .unwrap()
        .iter()
        .any(|record| record.subject == PendingSubject::Slot(slot)));
    // Nothing after the blocked slot applies.
    assert!(reader.applied_slot().await < slot.get());
    assert!(reader.applied_slot().await >= before);
    storage.create(path, &bytes).await.unwrap();
    network.sync(1).await;
    assert_eq!(reader.applied_slot().await, network.devices[0].handle.applied_slot().await);
    network.assert_converged().await;
    network.close().await;
}

mod pending_records {
    use super::*;

    #[tokio::test]
    async fn a_damaged_slot_blocks_the_reader_once_without_reading_it_again() {
        let network = Network::new(2).await;
        let reader = &network.devices[1].handle;
        network.devices[1].stop_sync().await;
        let mut received: crate::LiveQuery<_, crate::CovenError> =
            reader.subscribe(coven_database::test_utils::LiveSql::of(
                "SELECT record FROM coven_pending ORDER BY position",
                |r| r.get::<_, PendingRecord>(0),
            ));
        assert!(received.next_inline().await.expect("the live query answers").unwrap().is_empty());
        let owner = &network.devices[0].handle;
        owner
            .write(|sql| {
                sql.execute("INSERT INTO parents VALUES('one','label',1)", [])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
        network.sync(0).await;
        let storage = &network.devices[0].storage;
        let slot = owner.applied_slot().await;
        let path = ObjectPath::slot(network.devices[0].store, slot.try_into().unwrap());
        let size = storage.status(&path).await.unwrap().unwrap().size;
        storage.corrupt_byte(&path, size as usize - 1).await.unwrap();
        reader.start_sync().await.unwrap();
        reader.sync_now();
        let mut last = reader.test_last_pass();
        last.wait_for(|last| matches!(last, Some(LastPass::Blocked { .. }))).await;
        let record = PendingRecord::new(
            PendingSubject::Slot(coven_merge::slot(slot)),
            PendingReason::Refused(Refusal::Signature { cause: None }),
        );
        assert_eq!(
            received.next_inline().await.expect("the live query answers").unwrap(),
            vec![record.clone()]
        );
        let reads = || async {
            network.devices[1]
                .storage
                .reads()
                .await
                .into_iter()
                .filter(|(read, _, _)| read == &path)
                .count()
        };
        let before = reads().await;
        reader.sync_now();
        reader.test_parked().await;
        assert_eq!(reads().await, before);
        assert!(network.rows(1).await.0.is_empty());
        // The owner's own pass is unaffected.
        network.sync(0).await;
        assert!(owner.pending().await.unwrap().is_empty());
        network.close().await;
    }
}

/// A panic listing the stores is the listing's bug, not a disk failure.
#[test]
fn a_bug_listing_the_stores_is_the_listings_bug() {
    use coven_foundation::task::{Bug, CarriesBug, Shutdown, ShutdownOutcome};

    let bug = Bug::new("list stores", "the listing panicked");
    let listing = StoreListError::from(FileError::Bug(bug.clone()));
    assert!(matches!(&listing, StoreListError::Bug(found) if *found == bug));
    assert_eq!(listing.bug(), Some(&bug));
    let shutdown = Shutdown { operation: "list stores", outcome: ShutdownOutcome::NotRun };
    assert!(matches!(
        StoreListError::from(FileError::Shutdown(shutdown)),
        StoreListError::Shutdown(found) if found == shutdown
    ));
}

/// A store whose settings file is truncated stays in the list, unreadable
/// with why, beside the others; the app can discard it.
#[tokio::test]
async fn a_store_whose_settings_are_damaged_is_listed_as_unreadable_beside_the_others() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().to_owned());
    let ids: IdSourceRef = Arc::new(SequentialIds::new());
    let good = app.create_closed_store("Household", ids.clone()).await.unwrap();
    let damaged = app.create_closed_store("Work", ids).await.unwrap();
    let settings = damaged.database_path().parent().unwrap().join("settings.json");
    std::fs::write(&settings, b"{").unwrap();
    let listed = app.stores().await.unwrap();
    assert!(matches!(
        listed.as_slice(),
        [
            ListedStore::Readable(StoreInfo { id: first, .. }),
            ListedStore::Unreadable { id: second, reason: CovenError::Settings(_) },
        ] if *first == good.id() && *second == damaged.id()
    ));
    app.discard_store(&damaged).await.unwrap();
    assert_eq!(
        app.stores().await.unwrap().iter().map(ListedStore::id).collect::<Vec<_>>(),
        [good.id()]
    );
}
