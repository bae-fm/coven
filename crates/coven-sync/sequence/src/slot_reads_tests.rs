use crate::test_support::history::HistoryGroup;
use coven_crypto::StoreKeyring;
use coven_crypto::SIGNATURE_LEN;
use coven_format::sealed_slot::SlotKind;
use coven_format::sealed_slot::SlotObjectPrefix;
use coven_format::sealed_write::WriteObjectPrefix;
use coven_format::sequence::SlotFrame;
use coven_format::FormatVersion;
use coven_merge::Audience;
use coven_storage::ObjectPath;
use coven_sync_objects::chunk_reader::ChunkReader;
use coven_sync_objects::history::History;
use coven_sync_objects::slot_object::inner;
use coven_sync_objects::slot_object::open_bounded;
use coven_sync_objects::slot_object::SlotBody;
use std::io::Seek;
use std::num::NonZeroU64;
use std::sync::Arc;

#[tokio::test]
async fn inner_lengths_never_read_past_the_declared_object() {
    let group = HistoryGroup::new();
    let device = group.device(1).await;
    let store_key = group.ring.store_key(group.ring.store_key_ids().next().unwrap()).unwrap();
    for (index, (parts, length, consumed)) in
        [(0, 10, 0), (1, 23, 23), (0, 27, 27)].into_iter().enumerate()
    {
        let path = ObjectPath::slot(group.store, NonZeroU64::new(index as u64 + 1).unwrap());
        let mut plaintext = WriteObjectPrefix {
            format: FormatVersion::CURRENT,
            store_key: store_key.id(),
            part_keys: vec![store_key.id(); parts],
        }
        .encode()
        .unwrap();
        plaintext.truncate(23);
        plaintext.extend_from_slice(&1024u32.to_be_bytes());
        plaintext.resize(1024, 0);
        let prefix = SlotObjectPrefix {
            format: FormatVersion::CURRENT,
            key: store_key.id(),
            kind: SlotKind::Writes,
        }
        .encode()
        .unwrap();
        let key = Arc::new(store_key.derive());
        let sealed = key.seal_object_chunk(path.as_str(), &prefix, 0, 0, &plaintext).unwrap();
        let bytes =
            coven_format::sealed_stream::StreamObjectLayout::new().encode_chunk(&sealed).unwrap();
        let input = device
            .database()
            .observe_input(path.as_str().into(), vec![index as u8], Vec::new(), false)
            .await
            .unwrap()
            .unwrap();
        let size = bytes.len() as u64;
        input.keep_range(0, bytes).await.unwrap();
        let mut plaintext = ChunkReader::new(
            input.local_bytes(size).await.unwrap(),
            0,
            plaintext.len() as u64,
            Arc::from(path.as_str()),
            Arc::from(prefix),
            key,
            0,
        );
        assert!(inner(
            &mut plaintext,
            &path,
            length,
            &group.ring,
            &History::default(),
            |audience| matches!(audience, Audience::Store)
        )
        .is_err());
        assert_eq!(
            plaintext.stream_position().unwrap(),
            consumed,
            "the declared object ends at {length}"
        );
    }
    device.database().close().await.unwrap();
}

/// Slot one carries its author's public key, and that key verifies its
/// signature: a creation signed by another key is refused (§10.3).
#[test]
fn slot_one_is_verified_with_the_key_it_carries() {
    let path = coven_format::test_utils::slot_path(1);
    let ring = StoreKeyring::new(coven_format::test_utils::store_key());
    let creation = || SlotFrame::Admin(coven_format::test_utils::creation_change());
    let signed = coven_format::test_utils::creation_slot();

    let received = open_bounded(signed.clone(), &path, &ring, &History::default()).unwrap();
    assert!(
        matches!(received.into_parts().1, SlotBody::Bounded { frame, .. } if frame == creation())
    );

    let mut forged = signed;
    let signed_len = forged.len() - SIGNATURE_LEN;
    let mut hash = coven_crypto::ObjectHasher::new();
    hash.update(&forged[..signed_len]);
    let impostor = coven_format::test_utils::keys_from_seed(0x44);
    forged[signed_len..]
        .copy_from_slice(impostor.sign_object(path.as_str(), &hash.finish()).as_bytes());
    assert!(open_bounded(forged, &path, &ring, &History::default()).is_err());
}
