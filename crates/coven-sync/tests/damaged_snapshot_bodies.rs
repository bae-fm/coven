//! A snapshot body that the storage damaged, or a read of one that stops short
//! or goes on, fails the load: nothing of it stays staged, and the store has
//! the rows it had (§16.2, §19.1).
#![cfg(feature = "test-utils")]
use coven_format::{chunks::CHUNK_SIZE, sequence::SnapshotAnnouncement};
use coven_merge::{Audience, Slot};
use coven_storage::{
    test_utils::{BodyFailure, Faults},
    ObjectPath, Storage, StorageFailure,
};
use coven_sync::test_support::group::*;
use coven_sync_base::{DamagedObject, Refusal, SyncError};
use coven_sync_sequence::test_support::MadeStores;

struct Snapshotted {
    group: Group,
    ana: Device,
    ben: Device,
    announcement: SnapshotAnnouncement,
    path: ObjectPath,
    size: u64,
}

/// Ana's snapshot of the store, of several chunks, whose rows Ben has from
/// her writes and whose object he has not read, and a write of his own that
/// waits: a copy of the store this test process made.
async fn snapshotted() -> Snapshotted {
    static SNAPSHOTTED: MadeStores<Slot> = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], slot) = SNAPSHOTTED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = group.admitted().await;
            ana.database()
                .write(|sql| {
                    for row in 0..8 {
                        let title = format!("{row:04}").repeat(8 * 1024);
                        sql.execute("INSERT INTO notes VALUES(?1,?2)", (row.to_string(), title))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            ana.sync.pass().await.unwrap();
            ben.sync.pass().await.unwrap();
            let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            group.made([&ana, &ben], slot).await
        })
        .await;
    let (ana, ben) = (group.open_copy(ana).await, group.open_copy(ben).await);
    insert(ben.database(), "w", "waiting on Ben").await;
    let announcement = ana.history().await.announcements[&slot].clone();
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &coven_format::test_utils::newest_file(&announcement),
    )
    .unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    assert!(size > 3 * CHUNK_SIZE as u64, "{size}");
    Snapshotted { group, ana, ben, announcement, path, size }
}

/// How storage changes the stored snapshot.
#[derive(Clone, Copy, Debug)]
enum Damage {
    FirstChunk,
    MiddleChunk,
    LastChunk,
    BytesMissingAtTheEnd,
    BytesAddedAtTheEnd,
}

impl Snapshotted {
    async fn damage(&self, damage: Damage) {
        let storage = &self.group.storage;
        let at = match damage {
            // Past the prefix and its signature.
            Damage::FirstChunk => 200,
            Damage::MiddleChunk => self.size / 2,
            // Ahead of the signature.
            Damage::LastChunk => self.size - 100,
            Damage::BytesMissingAtTheEnd | Damage::BytesAddedAtTheEnd => {
                let mut bytes = storage.read_object(&self.path, None).await.unwrap().bytes;
                match damage {
                    Damage::BytesMissingAtTheEnd => bytes.truncate(bytes.len() - 100),
                    _ => bytes.extend([0; 100]),
                }
                return storage.plant(&self.path, &bytes).await.unwrap();
            }
        };
        storage.corrupt_byte(&self.path, at as usize).await.unwrap();
    }

    /// `result` failed `refused`'s way, nothing stays staged, and Ben has
    /// the rows `before` it.
    async fn refused(
        self,
        result: Result<(), SyncError>,
        before: Vec<(String, String)>,
        refused: fn(&Refusal) -> bool,
    ) {
        assert!(
            matches!(&result, Err(SyncError::Damaged(DamagedObject { failure, .. })) if refused(failure)),
            "{result:?}"
        );
        self.unchanged(before).await;
        self.close().await;
    }

    async fn unchanged(&self, before: Vec<(String, String)>) {
        assert_eq!(self.ben.database().staged_snapshot_records().await.unwrap(), 0);
        assert!(rows(self.ben.database()).await == before, "Ben's rows changed");
    }

    async fn close(self) {
        self.ana.database().close().await.unwrap();
        self.ben.database().close().await.unwrap();
    }
}

/// The bytes are not the announced ones, and a second read agrees on that, which
/// refuses them: a body of another length for its size, once its prefix is read,
/// and a changed byte for its digest (§19.1).
async fn bytes_that_are_not_the_announced_ones_are_refused(damage: Damage) {
    let snapshotted = snapshotted().await;
    snapshotted.damage(damage).await;
    let before = rows(snapshotted.ben.database()).await;
    let result = snapshotted.ben.sync.sequence().reload_from_snapshot().await;
    snapshotted
        .refused(result, before, |refusal| matches!(refusal, Refusal::WrongIdentity { .. }))
        .await;
}

coven_foundation::test_cases! {
    tokio::test;
    bytes_that_are_not_the_announced_ones_are_refused;
    a_changed_byte_in_the_first_chunk_is_refused_for_its_digest(Damage::FirstChunk);
    a_changed_byte_in_a_middle_chunk_is_refused_for_its_digest(Damage::MiddleChunk);
    a_changed_byte_in_the_last_chunk_is_refused_for_its_digest(Damage::LastChunk);
    a_body_missing_its_end_is_refused_for_its_size(Damage::BytesMissingAtTheEnd);
    a_body_with_bytes_added_is_refused_for_its_size(Damage::BytesAddedAtTheEnd);
}

/// The announcement names the size and the digest of the damaged bytes, so they
/// are the announced ones: the chunk that changed fails to open, and bytes that no
/// longer make whole chunks don't parse (§19.1).
async fn damaged_bytes_as_announced_are_refused(damage: Damage) {
    let snapshotted = snapshotted().await;
    snapshotted.damage(damage).await;
    let stored =
        snapshotted.group.storage.read_object(&snapshotted.path, None).await.unwrap().bytes;
    let mut hash = coven_crypto::ObjectHasher::new();
    hash.update(&stored);
    let digest = *hash.finish().as_bytes();
    let announcement =
        coven_format::test_utils::with_newest_file(snapshotted.announcement.clone(), |file| {
            (file.size, file.digest) = (stored.len() as u64, digest)
        });
    let before = rows(snapshotted.ben.database()).await;
    let result = snapshotted.ben.select_snapshot(announcement).await;
    let refused: fn(&Refusal) -> bool = match damage {
        Damage::FirstChunk | Damage::MiddleChunk | Damage::LastChunk => {
            |refusal| matches!(refusal, Refusal::Decryption { .. })
        }
        Damage::BytesMissingAtTheEnd | Damage::BytesAddedAtTheEnd => {
            |refusal| matches!(refusal, Refusal::Parse { .. })
        }
    };
    snapshotted.refused(result, before, refused).await;
}

coven_foundation::test_cases! {
    tokio::test;
    damaged_bytes_as_announced_are_refused;
    a_changed_announced_byte_in_the_first_chunk_fails_to_decrypt(Damage::FirstChunk);
    a_changed_announced_byte_in_a_middle_chunk_fails_to_decrypt(Damage::MiddleChunk);
    a_changed_announced_byte_in_the_last_chunk_fails_to_decrypt(Damage::LastChunk);
    an_announced_body_missing_its_end_does_not_parse(Damage::BytesMissingAtTheEnd);
    an_announced_body_with_bytes_added_does_not_parse(Damage::BytesAddedAtTheEnd);
}

/// A read of the body that doesn't give the size the storage listed is a
/// failed read, which refuses nothing: the next reload loads the snapshot
/// (§16.2).
async fn a_read_of_another_size_fails_and_the_next_one_loads(extra: bool) {
    let snapshotted = snapshotted().await;
    let Snapshotted { group, ana, ben, path, size, .. } = &snapshotted;
    let fault = match extra {
        true => BodyFailure::ExtraByte,
        false => BodyFailure::Truncated(size / 2),
    };
    let mut faults = Faults::none();
    faults.body_failures.insert(path.clone(), fault);
    let before = rows(ben.database()).await;
    // The fault is set once the prefix's read has its response, so it meets
    // the read of the body.
    let (observed, held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    group.storage.hold_next_read(path.clone(), observed, resume).await;
    let mut reloading = Box::pin(ben.sync.sequence().reload_from_snapshot());
    tokio::select! {
        result = &mut reloading => panic!("the reload ended with its read held: {result:?}"),
        held = held => held.unwrap(),
    }
    group.storage.set_faults(faults).await;
    release.send(()).unwrap();
    let result = reloading.await;
    assert!(
        matches!(&result, Err(SyncError::Storage(error)) if error.failure() == StorageFailure::Protocol),
        "{result:?}"
    );
    snapshotted.unchanged(before).await;

    group.storage.set_faults(Faults::none()).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(rows(ben.database()).await.len(), rows(ana.database()).await.len() + 1);
    assert_eq!(ben.database().staged_snapshot_records().await.unwrap(), 0);
    snapshotted.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_read_of_another_size_fails_and_the_next_one_loads;
    a_body_that_stops_short_of_its_size_fails_the_read(false);
    a_body_that_goes_on_past_its_size_fails_the_read(true);
}
