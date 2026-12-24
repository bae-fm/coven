//! The objects a store keeps are read once, hashed once, and hold nothing a
//! provider or an outsider reads (§2.3, §12).
#![cfg(feature = "test-utils")]
use coven_crypto::StoreKeyring;
use coven_format::sealed_slot::SlotKind;
use coven_format::sealed_slot::SlotObjectPrefix;
use coven_format::FormatVersion;
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::*;
use coven_sync::*;
use coven_sync_objects::history::History;
use coven_sync_objects::slot_object::open;
use coven_sync_objects::slot_object::open_bounded;
use coven_sync_objects::slot_object::SlotBody;
use std::num::NonZeroU64;

/// Ana's store after one write: its slots, and the history of every slot
/// before the writes slot that holds the write, as Ben reads them.
async fn written(group: &Group) -> (Device, History, ObjectPath, Vec<u8>) {
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "one").await;
    ana.sync.pass().await.unwrap();
    let last = ana.database().applied_slot().await.unwrap();
    ana.database().close().await.unwrap();
    let slot = |number| ObjectPath::slot(group.store, NonZeroU64::new(number).unwrap());
    let mut history = History::default();
    for number in 1..last {
        let path = slot(number);
        let bytes = coven_storage::Storage::read(&group.storage, &path).await.unwrap();
        let received = open_bounded(bytes, &path, &group.ring, &history).unwrap();
        history.consume(received, ben.identity.member());
    }
    let path = slot(last);
    let bytes = coven_storage::Storage::read(&group.storage, &path).await.unwrap();
    (ben, history, path, bytes)
}

/// A bounded slot's bytes are hashed once: the signature's digest and the
/// complete object's digest share one pass.
#[tokio::test]
async fn a_bounded_slot_is_hashed_once() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let path = ObjectPath::slot(group.store, NonZeroU64::new(1).unwrap());
    let bytes = coven_storage::Storage::read(&group.storage, &path).await.unwrap();
    let counter = coven_foundation::test_work::Counter::new();
    counter.scope(|| open_bounded(bytes.clone(), &path, &group.ring, &History::default())).unwrap();
    assert_eq!(counter.take().object_bytes_hashed, bytes.len());
    ana.database().close().await.unwrap();
}

/// A writes slot is read from the input database once: the pass that opens
/// its chunks also hashes them for its signature. Only the clear prefix's
/// first read reaches past the prefix.
#[tokio::test]
async fn a_writes_slot_is_read_once() {
    let group = Group::new();
    let (ben, history, path, bytes) = written(&group).await;
    let size = bytes.len() as u64;
    let input = ben
        .database()
        .observe_input(path.as_str().into(), vec![1], Vec::new(), false)
        .await
        .unwrap()
        .unwrap();
    input.keep_range(0, bytes).await.unwrap();
    let retained = input.local_bytes(size).await.unwrap();
    let counter = coven_foundation::test_work::Counter::new();
    let received = counter
        .scope(|| {
            open(retained, &path, &group.ring, &history, |audience| {
                matches!(audience, Audience::Store)
            })
        })
        .unwrap();
    assert!(received.writes());
    let read = counter.take().retained_bytes_read as u64;
    assert!(
        read <= size + SlotObjectPrefix::MAX_LENGTH as u64,
        "read {read} bytes of a {size}-byte slot"
    );
    ben.database().close().await.unwrap();
}

/// Neither the provider nor an outsider reads names, values, key commitments
/// or operation contents: every object the store holds is ciphertext around
/// what the app wrote (§2.3).
#[tokio::test]
async fn stored_objects_never_hold_names_values_or_operation_contents() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let gifts = ana.invites().create_circle("Moonlit Gifts".into()).await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", gifts, "a distinctive pin value")
        .await;
    insert(ana.database(), "note-id-distinct", "a distinctive note title").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Circle(gifts)).await.unwrap();

    let objects = group.storage.list(&coven_storage::ObjectPrefix::all(group.store)).await.unwrap();
    assert!(objects.len() > 3, "slots, snapshots and the floor are stored: {}", objects.len());
    let key = [7u8; 32];
    let secrets: [&[u8]; 8] = [
        b"a distinctive note title",
        b"a distinctive pin value",
        b"note-id-distinct",
        b"Moonlit Gifts",
        b"notes",
        b"pins",
        b"INSERT",
        &key,
    ];
    for object in objects {
        let bytes = group.storage.read(&object.path).await.unwrap();
        for secret in secrets {
            assert!(
                !bytes.windows(secret.len()).any(|window| window == secret),
                "{:?} holds {:?}",
                object.path,
                String::from_utf8_lossy(secret)
            );
        }
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A writes slot's clear prefix names only its kind, format and sealing store
/// key. The slot's device and claim number, and which audiences a write's
/// parts belong to, are in headers encrypted under the store key: every member
/// can read them before deciding which parts to open, and the provider can't
/// (§12).
#[tokio::test]
async fn a_writes_slots_device_claim_and_audiences_are_under_the_store_key() {
    let group = Group::new();
    let ana = group.device(1).await;
    let reader = group.device(2).await;
    group.create(&ana).await;
    let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
    ana.database()
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES('n','a store part')", ())?;
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001',?1,'a circle part')",
                (gifts.to_string(),),
            )?;
            Ok(())
        })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    let last = ana.database().applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, NonZeroU64::new(last).unwrap());
    let bytes = coven_storage::Storage::read(&group.storage, &path).await.unwrap();

    let store_key = group.ring.store_key_ids().next().unwrap();
    let length = SlotObjectPrefix::length(&bytes).unwrap();
    let prefix = SlotObjectPrefix::decode(&bytes[..length]).unwrap();
    assert_eq!(
        prefix,
        SlotObjectPrefix { format: FormatVersion::CURRENT, key: store_key, kind: SlotKind::Writes }
    );
    let circle_id = gifts.0.as_bytes();
    assert!(!bytes.windows(circle_id.len()).any(|window| window == circle_id));

    let slot = |number| ObjectPath::slot(group.store, NonZeroU64::new(number).unwrap());
    let mut history = History::default();
    for number in 1..last {
        let earlier = coven_storage::Storage::read(&group.storage, &slot(number)).await.unwrap();
        let received = open_bounded(earlier, &slot(number), &group.ring, &history).unwrap();
        history.consume(received, ana.identity.member());
    }
    let size = bytes.len() as u64;
    let input = reader
        .database()
        .observe_input(path.as_str().into(), vec![9], Vec::new(), false)
        .await
        .unwrap()
        .unwrap();
    input.keep_range(0, bytes).await.unwrap();
    let opened =
        open(input.local_bytes(size).await.unwrap(), &path, &group.ring, &history, |audience| {
            matches!(audience, Audience::Store)
        })
        .unwrap();
    let (envelope, body) = opened.into_parts();
    let SlotBody::Writes { writes, .. } = body else { panic!("a writes slot") };
    assert_eq!(envelope.header.device, writes[0].header.header.position.device);
    assert!(envelope.header.claim > 0);
    let audiences: Vec<_> =
        writes[0].header.parts.iter().map(|part| part.audience.clone()).collect();
    assert_eq!(audiences, [Audience::Store, Audience::Circle(gifts)]);

    // Without the store key that sealed it, nothing in the body is read.
    let other = StoreKeyring::new(coven_crypto::StoreKey::from_bytes(
        coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(77)),
        [5; 32],
    ));
    let refused = open(input.local_bytes(size).await.unwrap(), &path, &other, &history, |_| true);
    assert!(matches!(refused, Err(SyncError::KeyUnavailable { key, .. }) if key == store_key));
    for device in [&ana, &reader] {
        device.database().close().await.unwrap();
    }
}
