//! A floor binds its snapshots, its signer and its copies only once they are
//! verified against the history through its `at` (§16.2, format.md D7 to D9),
//! and a floor past history a rebuild reads is reported (§16.6).
#![cfg(feature = "test-utils")]
use coven_crypto::MemberIdentity;
use coven_format::sequence::SlotFrame;
use coven_merge::slot;
use coven_merge::Audience;
use coven_merge::Slot;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::*;
use coven_sync::*;
use coven_sync_objects::{floor_object::FloorObject, slot_object};
use std::time::UNIX_EPOCH;

/// A floor names the store's newest snapshot first and then each circle's in
/// audience order, and every snapshot it names covers at least the slot before
/// its first kept one (format.md D8).
#[tokio::test]
async fn a_floor_naming_snapshots_out_of_order_or_below_its_first_kept_slot_is_damaged() {
    let group = Group::new();
    let ana = group.created().await;
    let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
    insert(ana.database(), "a", "in the store").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    assert_eq!(floor.announcements.len(), 2, "the store's snapshot and Gifts'");

    let history = ana.history().await;
    let authenticate = |floor: FloorObject| {
        let (ana, history) = (&ana, &history);
        async move { ana.authenticate_floor(&floor, history).await }
    };
    authenticate(floor.clone()).await.unwrap();

    let mut reordered = floor.clone();
    reordered.announcements.reverse();
    let mut below = floor;
    below.header.first = slot(below.header.at + 2);
    for damaged in [reordered, below] {
        let result = authenticate(damaged).await;
        assert!(
            matches!(
                &result,
                Err(SyncError::Damaged(damaged))
                    if matches!(damaged.failure, Refusal::WrongIdentity { .. })
            ),
            "{result:?}"
        );
    }
    ana.database().close().await.unwrap();
}

/// The plaintext of the stream object `bytes` at `path`, whose chunks start
/// at `start` and are sealed under `prefix`.
fn opened_stream(
    bytes: &[u8],
    start: usize,
    path: &ObjectPath,
    prefix: &[u8],
    key: &coven_crypto::DerivedKeys,
) -> Vec<u8> {
    let mut layout = coven_format::sealed_stream::StreamObjectLayout::new();
    let mut plain = Vec::new();
    let (mut at, end) = (start, bytes.len() - coven_crypto::SIGNATURE_LEN);
    while at < end {
        let length = layout.chunk_length(&bytes[at..at + 4]).unwrap();
        let index = layout.index();
        let chunk = layout.decode_chunk(&bytes[at..at + length]).unwrap();
        plain.extend(key.open_object_chunk(path.as_str(), prefix, 0, index, chunk).unwrap());
        at += length;
    }
    plain
}

/// `plain` sealed as a stream object at `path` and signed by `signer`, as
/// a snapshot's or the floor's writer seals it, with its complete digest.
fn sealed_stream(
    path: &ObjectPath,
    prefix: &[u8],
    prefix_signature: Option<coven_crypto::Signature>,
    key: coven_crypto::DerivedKeys,
    plain: &[u8],
    signer: &MemberIdentity,
) -> (Vec<u8>, [u8; 32]) {
    let (mut sealer, mut bytes) = coven_sync_base::sealed_stream::StreamSealer::start(
        path.clone(),
        prefix.to_vec(),
        prefix_signature,
        key,
    );
    for chunk in plain.chunks(coven_format::chunks::CHUNK_SIZE) {
        bytes.extend(sealer.chunk(chunk).unwrap());
    }
    let (signature, digest, size) = sealer.finish(signer);
    bytes.extend_from_slice(signature.as_bytes());
    assert_eq!(size, bytes.len() as u64);
    (bytes, *digest.as_bytes())
}

/// A floor with `header`, `copies` and `announcements`, planted in storage:
/// the body sealed with the store key `device` holds and signed by `signer`
/// at a body number `device` never used, and the pointer naming it, signed by
/// the same `signer` as `header.author` at `header.at`.
async fn plant_floor(
    group: &Group,
    device: &Device,
    header: coven_format::floor::FloorHeader,
    copies: &[coven_format::floor::OriginalSlot],
    announcements: &[coven_format::floor::OriginalSlot],
    signer: &MemberIdentity,
) {
    use coven_format::floor_pointer::{FloorPointerHeader, FloorPointerPrefix};
    let ring = device.ring();
    let key = ring.store_key_ids().next().unwrap();
    let (mut routing, mut prefix) = coven_format::sealed_floor::FloorPrefixEncoder::start(
        key,
        header.first,
        copies.len().try_into().unwrap(),
    )
    .unwrap();
    for copy in copies {
        prefix.extend(routing.copy(copy).unwrap());
    }
    routing.finish().unwrap();
    let pointer_header = FloorPointerHeader { author: header.author, at: header.at };
    let first = header.first;
    let (mut frames, mut plain) = coven_format::floor::FloorFrames::start(header).unwrap();
    for announcement in announcements {
        plain.extend(frames.announcement(announcement).unwrap());
    }
    plain.extend(frames.end().unwrap());
    let number = coven_merge::slot(9999);
    let body_path = ObjectPath::floor_body(device.store(), device.device_id(), number.into());
    let derived = || coven_sync_base::write_seal::derive(&ring, &Audience::Store, key).unwrap();
    let (body, digest) = sealed_stream(&body_path, &prefix, None, derived(), &plain, signer);
    let pointer_prefix =
        FloorPointerPrefix { key, first, device: device.device_id(), number, body: digest }
            .encode()
            .unwrap();
    let (pointer, _) = sealed_stream(
        &ObjectPath::floor(device.store()),
        &pointer_prefix,
        None,
        derived(),
        &pointer_header.encode().unwrap(),
        signer,
    );
    group.storage.plant(&body_path, &body).await.unwrap();
    group.storage.plant(&ObjectPath::floor(device.store()), &pointer).await.unwrap();
}

/// Ana's created store with a note of 64 KiB, her laptop and `earlier`, compacted:
/// past the grace period her pass announces a store snapshot and retention
/// writes a floor naming it, deleting the oldest slots. `later` is then
/// admitted, in slots too young and too small to ask for a newer snapshot
/// (§16.2), so the floor still names that one. Its announcement slot and
/// coverage.
async fn compacted(
    group: &Group,
    ana: &Device,
    earlier: Option<&Device>,
    later: Option<&Device>,
) -> (Slot, u64) {
    ana.database()
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('a',?1)", ["a".repeat(64 * 1024)])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    let laptop = group.laptop(ana).await;
    ana.sync.pass().await.unwrap();
    laptop.database().close().await.unwrap();
    if let Some(earlier) = earlier {
        group.admit(ana, earlier).await;
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    let [slot] = floor.header.snapshots[..] else { panic!("one store snapshot") };
    let covers = ana.history().await.announcements[&slot].covers;
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    if let Some(later) = later {
        group.admit(ana, later).await;
        let now = ana.stored_floor().await;
        assert_eq!(now.header, floor.header);
    }
    (slot, covers)
}

/// A newcomer of Ana's member restores nothing from storage that `refused`
/// accepts: its pass fails, and it applied, staged and kept nothing.
async fn restore_refused(
    group: &Group,
    ana: &Device,
    refused: impl Fn(&coven_sync_base::DamagedObject) -> bool,
) {
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    let result = laptop.sync.pass().await;
    assert!(matches!(&result, Err(SyncError::Damaged(damaged)) if refused(damaged)), "{result:?}");
    assert_eq!(laptop.database().staged_snapshot_records().await.unwrap(), 0);
    assert_eq!(laptop.database().applied_slot().await.unwrap(), 0);
    assert!(laptop.database().kept_slots().await.unwrap().is_empty());
    assert!(rows(laptop.database()).await.is_empty());
    laptop.database().close().await.unwrap();
}

/// A store snapshot's original slots give a restored device the admin state
/// in order, and the kept slots after its coverage give newer bindings: Ben,
/// admitted after the snapshot, is in the restored laptop's state as in
/// Ana's. Each original is opened at its own slot's path: the same snapshot
/// with an admin original moved to another slot number, sealed, signed and
/// announced again so that only the path can tell, is refused at that path
/// and commits nothing (format.md D7.6).
#[tokio::test]
async fn a_store_snapshots_original_slots_are_checked_at_their_paths_and_give_the_admin_state() {
    let group = Group::new();
    let ana = group.created().await;
    let ben = group.device(2).await;
    let (slot, covers) = compacted(&group, &ana, None, Some(&ben)).await;
    let history = ana.history().await;
    assert!(history.added(ben.device_id()).unwrap() > covers);

    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    let restored = laptop.history().await;
    assert_eq!(restored.state, history.state);
    assert!(restored.belonged(&Audience::Store, &ben.identity.member(), u64::MAX));
    laptop.database().close().await.unwrap();

    // An admin original after the first whose slot follows a writes slot,
    // moved back to that writes slot's number: the originals keep their order.
    let originals: Vec<_> = ana
        .database()
        .kept_slots()
        .await
        .unwrap()
        .into_iter()
        .map(|kept| kept.into_original())
        .filter(|original| original.slot.get() <= covers)
        .collect();
    let moved = originals
        .iter()
        .skip(1)
        .find(|original| {
            let object = coven_format::sealed_slot::BoundedSlot::decode(&original.object).unwrap();
            matches!(object.prefix.kind, coven_format::sealed_slot::SlotKind::Admin)
                && originals.iter().all(|other| other.slot.get() != original.slot.get() - 1)
        })
        .expect("the laptop's registration follows the note's writes slot");
    let to = moved.slot.get() - 1;

    let ring = ana.ring();
    let announced = history.announcements[&slot].clone();
    // The file of the snapshot that has the moved slot.
    let has_moved = |file: &coven_format::sequence::SnapshotFile| {
        file.after < moved.slot.get() && moved.slot.get() <= file.through
    };
    let file = announced.files().iter().find(|file| has_moved(file)).unwrap();
    let path = coven_sync_objects::snapshot_object::path(group.store, &announced.id(file)).unwrap();
    let bytes = group.storage.read_object(&path, None).await.unwrap().bytes.to_vec();
    let signed =
        coven_format::sealed_snapshot::SnapshotObjectPrefix::signed_length(&bytes).unwrap();
    let prefix = &bytes[..signed - coven_crypto::SIGNATURE_LEN];
    let decoded = coven_format::sealed_snapshot::SnapshotObjectPrefix::decode(prefix).unwrap();
    let prefix_signature = coven_crypto::Signature::from_bytes(
        bytes[signed - coven_crypto::SIGNATURE_LEN..signed].try_into().unwrap(),
    );
    let key =
        || coven_sync_base::write_seal::derive(&ring, &decoded.audience, decoded.key).unwrap();
    let mut plain = opened_stream(&bytes, signed, &path, prefix, &key());
    // The record's wire form: its slot, then its object's length and bytes.
    let found = [
        &moved.slot.get().to_be_bytes()[..],
        &(moved.object.len() as u32).to_be_bytes(),
        &moved.object,
    ]
    .concat();
    let places: Vec<_> = plain
        .windows(found.len())
        .enumerate()
        .filter_map(|(at, window)| (window == found).then_some(at))
        .collect();
    let [at] = places[..] else { panic!("the record occurs once: {places:?}") };
    plain[at..at + 8].copy_from_slice(&to.to_be_bytes());
    let (snapshot, digest) =
        sealed_stream(&path, prefix, Some(prefix_signature), key(), &plain, &ana.identity);

    let slot_path = ObjectPath::slot(group.store, slot.get().try_into().unwrap());
    let original = group.storage.read_object(&slot_path, None).await.unwrap().bytes.to_vec();
    let (header, SlotFrame::Announcement(mut announcement)) =
        slot_object::bounded_plaintext(&original, &slot_path, &ring).unwrap()
    else {
        panic!("an announcement slot");
    };
    let coven_format::sequence::SnapshotContent::Ordinary(files) = &mut announcement.content else {
        panic!("an ordinary announcement");
    };
    files.iter_mut().find(|file| has_moved(file)).unwrap().digest = digest;
    let announcement = slot_object::seal_bounded(
        &slot_path,
        &header,
        &SlotFrame::Announcement(announcement),
        coven_format::sealed_slot::BoundedSlot::decode(&original).unwrap().prefix,
        &ring,
        &ana.identity,
    )
    .unwrap();
    let floor = ana.stored_floor().await;
    let named = [coven_format::floor::OriginalSlot { slot, object: announcement.clone() }];
    group.storage.plant(&path, &snapshot).await.unwrap();
    group.storage.plant(&slot_path, &announcement).await.unwrap();
    plant_floor(&group, &ana, floor.header, &floor.copies, &named, &ana.identity).await;

    let moved_path = ObjectPath::slot(group.store, to.try_into().unwrap());
    restore_refused(&group, &ana, |damaged| damaged.path == moved_path.as_str()).await;
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A floor binds its signer and the copies it carries only once verified
/// against the history through its `at`: its encrypted `author` names the
/// device whose key must have signed it, that device must belong at `at`,
/// and each copy opens only at its original slot's path. A restore refuses
/// a floor signed by Ben, admitted after `at`, as its author or as Ana; one
/// whose copy for the restoring member is moved to another slot number,
/// when it routes the copy; and one whose copy for Carol is moved, when it
/// checks the floor against history. Each such floor is sealed and signed
/// like the honest one, which a restore loads (format.md D8, D9).
#[tokio::test]
async fn a_floor_whose_signer_or_copies_fail_verification_commits_no_reload() {
    let group = Group::new();
    let ana = group.created().await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    compacted(&group, &ana, Some(&carol), Some(&ben)).await;
    let floor = ana.stored_floor().await;
    let history = ana.history().await;
    assert!(history.added(ben.device_id()).unwrap() > floor.header.at);
    let path = ObjectPath::floor(group.store);
    let plant = |header: coven_format::floor::FloorHeader,
                 copies: Vec<coven_format::floor::OriginalSlot>,
                 signer: &MemberIdentity| {
        let (group, ana, announcements) = (&group, &ana, &floor.announcements);
        let signer = signer.clone();
        async move { plant_floor(group, ana, header, &copies, announcements, &signer).await }
    };

    plant(floor.header.clone(), floor.copies.clone(), &ana.identity).await;
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    laptop.database().close().await.unwrap();

    let by_ben =
        coven_format::floor::FloorHeader { author: ben.device_id(), ..floor.header.clone() };
    plant(by_ben, floor.copies.clone(), &ben.identity).await;
    restore_refused(&group, &ana, |damaged| {
        damaged.path == path.as_str() && matches!(damaged.failure, Refusal::NotAuthorized)
    })
    .await;

    plant(floor.header.clone(), floor.copies.clone(), &ben.identity).await;
    restore_refused(&group, &ana, |damaged| {
        damaged.path == path.as_str() && matches!(damaged.failure, Refusal::Signature { .. })
    })
    .await;

    // Each copy moved to a slot number between its neighbours' that holds no
    // original, so the copies keep their order.
    let originals: Vec<_> = ana
        .database()
        .kept_slots()
        .await
        .unwrap()
        .into_iter()
        .map(|kept| kept.original().slot.get())
        .collect();
    // Ana's copy is a key-copy slot, Carol's her admission, whose boxes are the
    // store key's copy and her own circle's (§13.2): every box of a slot goes to
    // one member.
    let routes = |copy: &coven_format::floor::OriginalSlot| {
        let object = coven_format::sealed_slot::BoundedSlot::decode(&copy.object).unwrap();
        let members: std::collections::BTreeSet<_> =
            object.prefix.kind.boxes().map(|(_, copy)| copy.routing.member).collect();
        let [member] = members.into_iter().collect::<Vec<_>>()[..] else {
            panic!("one member");
        };
        member
    };
    let members: Vec<_> = floor.copies.iter().map(routes).collect();
    assert_eq!(members, [ana.identity.member(), carol.identity.member()]);
    for index in 0..floor.copies.len() {
        let below = index.checked_sub(1).map_or(0, |before| floor.copies[before].slot.get());
        let above = floor.copies.get(index + 1).map_or(floor.header.at + 1, |next| next.slot.get());
        let to = (below + 1..above).find(|slot| !originals.contains(slot)).unwrap();
        let mut copies = floor.copies.clone();
        copies[index].slot = slot(to);
        plant(floor.header.clone(), copies, &ana.identity).await;
        let moved = ObjectPath::slot(group.store, to.try_into().unwrap());
        restore_refused(&group, &ana, |damaged| {
            damaged.path == moved.as_str() && matches!(damaged.failure, Refusal::Decryption { .. })
        })
        .await;
    }
    for device in [&ana, &ben, &carol] {
        device.database().close().await.unwrap();
    }
}

/// A circle below the store, whose rebuild starts from the store's first
/// snapshot, which covers slot `kept`, and reads every slot after it, and a
/// floor that keeps them.
struct BelowTheStore {
    group: Group,
    ana: Device,
    ben: Device,
    garden: coven_foundation::id_source::CircleId,
    kept: u64,
    floor: FloorObject,
}

async fn below_the_store() -> BelowTheStore {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    // Ben's own circle would wait for a rebuild beside Garden's.
    let own = private_circle(&ben).await;
    ben.sync
        .operations()
        .administer(coven_format::admin::StoreChange::DeleteCircle { circle: own })
        .await
        .unwrap();
    let garden = ben.invites().create_circle("Garden".into()).await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let history = ana.history().await;
    let kept = history.announcements.values().next().expect("the store's snapshot").covers;
    // Slots between the store's snapshot and Garden's.
    pin(ben.database(), "00000000-0000-4000-8000-000000000001", garden, "early").await;
    ben.sync.pass().await.unwrap();
    ben.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();

    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    for _ in 0..3 {
        ana.sync.pass().await.unwrap();
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(private_circle(&ana).await)).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    let floor = ana.stored_floor().await;
    assert!(floor.header.first.get() <= kept + 1, "Garden keeps the store's history");
    BelowTheStore { group, ana, ben, garden, kept, floor }
}

impl BelowTheStore {
    /// A floor past what Garden's rebuild reads, and within what each named
    /// snapshot covers, whose deleted slots are gone.
    async fn delete_what_the_rebuild_reads(&self) {
        let mut header = self.floor.header.clone();
        header.first = slot(self.kept + 3);
        let floor = &self.floor;
        let identity = &self.ana.identity;
        plant_floor(&self.group, &self.ana, header, &floor.copies, &floor.announcements, identity)
            .await;
        for deleted in [self.kept + 1, self.kept + 2] {
            let path = ObjectPath::slot(self.group.store, slot(deleted).into());
            self.group.storage.delete(&path).await.unwrap();
        }
    }

    async fn laptop(&self) -> Device {
        self.group.joining.store(true, std::sync::atomic::Ordering::SeqCst);
        self.group.laptop(&self.ben).await
    }

    /// The record that says the first deleted slot is missing.
    async fn missing(&self, laptop: &Device) -> Option<PendingReason> {
        let subject = PendingSubject::Audience(Audience::Circle(self.garden));
        let records = laptop.database().pending::<PendingRecord>().await.unwrap();
        records.into_iter().find(|record| record.subject == subject).map(|record| record.reason)
    }

    fn first_deleted(&self) -> PendingReason {
        let path = ObjectPath::slot(self.group.store, slot(self.kept + 1).into());
        PendingReason::Missing { path }
    }
}

/// A floor that deleted the store's history of a circle below the store, which
/// no device writes (§16.6): a new device's rebuild of the circle records the
/// first slot it can't read as missing, and queues no marker after its first
/// (§18.3).
#[tokio::test]
async fn a_rebuild_whose_history_was_deleted_is_reported() {
    let below = below_the_store().await;
    below.delete_what_the_rebuild_reads().await;
    let laptop = below.laptop().await;

    let mut markers = std::collections::BTreeSet::new();
    for _ in 0..6 {
        laptop.sync.pass().await.unwrap();
        markers.extend(
            laptop
                .database()
                .rebuilds_waiting()
                .await
                .unwrap()
                .into_values()
                .filter_map(|wait| wait.marker),
        );
    }
    assert_eq!(below.missing(&laptop).await, Some(below.first_deleted()));
    assert_eq!(markers.len(), 1);
    for device in [&below.ana, &below.ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Run one pass of a new laptop's Garden rebuild, with `during` run while it
/// reads the store's snapshot.
async fn rebuild_while<F: std::future::Future<Output = ()>>(
    below: &BelowTheStore,
    laptop: &Device,
    during: F,
) -> Result<(), SyncError> {
    // The pass that sends the marker.
    laptop.sync.pass().await.unwrap();
    assert!(!laptop.database().rebuild_plans().await.unwrap().is_empty());
    let history = laptop.history().await;
    let first = history.announcements.values().next().expect("the store's snapshot");
    let start = coven_sync_objects::snapshot_object::path(
        below.group.store,
        &coven_format::test_utils::newest_file(first),
    )
    .unwrap();
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    laptop.storage.hold_next_read(start, entered, resumed).await;
    let held = async {
        entering.await.unwrap();
        during.await;
        resume.send(()).unwrap();
    };
    tokio::join!(laptop.sync.pass(), held).0.map(drop)
}

/// The floor moves past a slot while Garden's rebuild runs: the pass ends with
/// no record of it, and Garden waits as it did. The next attempt begins with
/// that floor, so it records the slot as missing.
#[tokio::test]
async fn a_floor_that_moves_during_a_rebuild_leaves_the_circle_as_it_was() {
    let below = below_the_store().await;
    let laptop = below.laptop().await;
    rebuild_while(&below, &laptop, below.delete_what_the_rebuild_reads()).await.unwrap();
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert!(waits.contains_key(&Audience::Circle(below.garden)), "{waits:?}");
    assert!(!matches!(below.missing(&laptop).await, Some(PendingReason::Missing { .. })));

    laptop.sync.pass().await.unwrap();
    assert_eq!(below.missing(&laptop).await, Some(below.first_deleted()));
    for device in [&below.ana, &below.ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// The floor that moved past a slot is damaged: that is no failure of Garden's,
/// so the pass ends with it and Garden gets no record of a failure.
#[tokio::test]
async fn a_damaged_floor_during_a_rebuild_ends_the_pass() {
    let below = below_the_store().await;
    let laptop = below.laptop().await;
    let mut body = None;
    let damage = async {
        below.delete_what_the_rebuild_reads().await;
        let (device, number) = below.ana.stored_floor().await.body();
        let path = ObjectPath::floor_body(below.group.store, device, number.into());
        below.group.storage.corrupt_byte(&path, 0).await.unwrap();
        body = Some(path);
    };
    let pass = rebuild_while(&below, &laptop, damage).await;
    let body = body.expect("the floor was damaged");
    assert!(
        matches!(&pass, Err(SyncError::Damaged(damaged)) if damaged.path == body.as_str()),
        "{pass:?}"
    );
    let reason = below.missing(&laptop).await;
    assert!(matches!(reason, Some(PendingReason::Waits(_))), "{reason:?}");
    for device in [&below.ana, &below.ben, &laptop] {
        device.database().close().await.unwrap();
    }
}
