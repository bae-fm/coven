use super::*;
use crate::object_input::tests::{store, Fixture};
use coven_format::{sealed_snapshot::SnapshotObjectPrefix, sealed_write::WriteObjectPrefix};
use coven_foundation::id_source::KeyId;
use coven_storage::{
    test_utils::{BodyFailure, Faults, MemoryRequest, MemoryStorage},
    ObjectPath,
};
use std::sync::Arc;

/// The whole retained object and its missing suffix through one stream.
async fn whole(input: &ObjectInput, storage: &dyn Storage) -> Result<Vec<u8>, SyncError> {
    input.receive(storage).await?;
    let mut bytes = Vec::new();
    input.local_bytes().await?.read_to_end(&mut bytes).unwrap();
    Ok(bytes)
}

/// Read a body of `length` bytes that storage sends in frames of `chunk`
/// bytes: the reads share one response, and no received buffer is past the
/// frame or the stream's buffer. The reads need a body past byte 65,564,
/// where the second ends.
async fn split_transport_frames_share_one_response(chunk: usize, length: usize) {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    let bytes: Vec<_> = (0..length).map(|i| (i % 251) as u8).collect();
    storage.create(&path, &bytes).await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let mut faults = Faults::none();
    faults.read_chunk_size = chunk;
    storage.set_faults(faults).await;
    let before = storage.request_trace().len();
    let mut stream = input.stream(storage.as_ref()).await;
    assert_eq!(stream.read_exact(23).await.unwrap(), bytes[..23]);
    assert_eq!(stream.read_exact(65_541).await.unwrap(), bytes[23..65_564]);
    assert_eq!(stream.read_exact(bytes.len() - 65_564).await.unwrap(), bytes[65_564..]);
    stream.drain().await.unwrap();
    assert!(input.received().await.unwrap());
    assert_eq!(&storage.request_trace()[before..], &[MemoryRequest::Read(path, None)]);
    let buffers = storage.received_buffers().await;
    assert_eq!(buffers.iter().sum::<usize>(), bytes.len());
    assert!(buffers.iter().all(|n| *n <= chunk.min(BUFFER)));
}

// Frames of one and three bytes take a body just past the second read's end.
coven_foundation::test_cases! {
    tokio::test;
    split_transport_frames_share_one_response;
    frames_of_one_byte_share_one_response_and_bounded_received_buffers(1, 65_600);
    frames_of_three_bytes_share_one_response_and_bounded_received_buffers(3, 65_600);
    frames_a_byte_under_the_buffer_share_one_response_and_bounded_received_buffers(65_535, 200_003);
    frames_of_the_buffers_size_share_one_response_and_bounded_received_buffers(65_536, 200_003);
    frames_a_byte_over_the_buffer_share_one_response_and_bounded_received_buffers(65_537, 200_003);
}

async fn a_failed_transport_eof_is_read_again(failure: BodyFailure) {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let mut receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    let bytes = vec![7; 150_000];
    storage.create(&path, &bytes).await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let mut faults = Faults::none();
    faults.body_failures.insert(path.clone(), failure);
    storage.set_faults(faults).await;
    let retained =
        if matches!(failure, BodyFailure::Truncated(_)) { 149_999 } else { 2 * BUFFER as u64 };
    {
        let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
        let result = input.stream(storage.as_ref()).await.drain().await;
        assert!(matches!(result, Err(SyncError::Storage(_))));
        assert!(!input.received().await.unwrap());
        assert_eq!(receiver.db.input_budget().await.unwrap().retained, retained);
    }
    receiver.reopen().await;
    storage.set_faults(Faults::none()).await;
    let before = storage.reads().await.len();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    assert_eq!(whole(&input, storage.as_ref()).await.unwrap(), bytes);
    let reads = storage.reads().await;
    assert_eq!(&reads[before..], &[(path, retained, 150_000 - retained)]);
    assert!(input.received().await.unwrap());
}

coven_foundation::test_cases! {
    tokio::test;
    a_failed_transport_eof_is_read_again;
    an_interrupted_body_is_read_again_from_its_retained_bytes(BodyFailure::Interrupted(150_000));
    a_truncated_body_is_read_again_from_its_retained_bytes(BodyFailure::Truncated(149_999));
    a_body_with_an_extra_byte_is_read_again_from_its_retained_bytes(BodyFailure::ExtraByte);
}

#[tokio::test]
async fn empty_response_completion_survives_reopen_without_a_second_request() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let mut receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, &[]).await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let before = storage.reads().await.len();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    assert!(whole(&input, storage.as_ref()).await.unwrap().is_empty());
    assert!(input.received().await.unwrap());
    drop(input);
    receiver.reopen().await;
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    assert!(whole(&input, storage.as_ref()).await.unwrap().is_empty());
    assert_eq!(storage.reads().await.len() - before, 1);
}

#[tokio::test]
async fn failed_input_commit_preserves_neither_completion_nor_bytes() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    receiver.db.set_input_budget(0).await.unwrap();
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, b"content").await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    assert!(matches!(
        whole(&input, storage.as_ref()).await,
        Err(SyncError::Database(coven_database::DbError::InputBudgetExceeded { .. }))
    ));
    assert!(!input.received().await.unwrap());
    assert_eq!(receiver.db.input_budget().await.unwrap().retained, 0);
}

/// The longest write header that `header_end` reads: a store's largest header,
/// its first chunk, and the roots of the most parts.
fn maximum_write_header() -> Vec<u8> {
    let key = KeyId(uuid::Uuid::from_u128(1));
    let write = WriteObjectPrefix {
        format: coven_format::FormatVersion::CURRENT,
        store_key: key,
        part_keys: vec![key; 65_536],
    };
    let mut header = write.encode().unwrap();
    let plaintext = 16 * 1024 * 1024;
    header.extend((plaintext as u32).to_be_bytes());
    // The largest header, then one root per part and the header signature.
    header.resize(
        header.len()
            + plaintext
            + coven_crypto::SEALED_OBJECT_CHUNK_OVERHEAD
            + WriteObjectPrefix::tail_length(65_536),
        0,
    );
    assert_eq!(header.len(), WriteObjectPrefix::MAX_HEADER_END);
    header
}

/// The longest signed prefix a snapshot object starts with.
fn maximum_snapshot_prefix() -> Vec<u8> {
    let key = KeyId(uuid::Uuid::from_u128(1));
    let snapshot = SnapshotObjectPrefix {
        audience: coven_merge::Audience::Circle(coven_foundation::id_source::CircleId(
            uuid::Uuid::from_u128(2),
        )),
        key,
        after: 0,
        through: u64::MAX,
        purpose: coven_format::sequence::Purpose::Raise(u32::MAX),
    };
    let mut signed = snapshot.encode().unwrap();
    signed.extend([0; 64]);
    assert_eq!(signed.len(), SnapshotObjectPrefix::MAX_SIGNED_PREFIX);
    signed
}

/// Reading `expected`, whose length `boundary` finds, takes two ranges, and
/// the stream that follows reads each later byte once.
async fn a_maximum_header_takes_two_ranges(
    expected: Vec<u8>,
    maximum: usize,
    boundary: fn(&[u8]) -> Result<usize, coven_format::Error>,
) {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    let mut bytes = expected.clone();
    bytes.extend([7; 1000]);
    storage.create(&path, &bytes).await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let before = storage.reads().await.len();
    assert_eq!(input.prefix(storage.as_ref(), maximum, boundary).await.unwrap(), expected);
    let header_reads = storage.reads().await;
    assert_eq!(header_reads.len() - before, 2);
    assert_eq!(header_reads[before].1, 0);
    assert_eq!(header_reads[before].2, 64);
    let mut stream = input.stream(storage.as_ref()).await;
    stream.drain().await.unwrap();
    let reads = storage.reads().await;
    let mut through = 0;
    for (_, start, length) in &reads[before..] {
        assert_eq!(*start, through);
        through += length;
    }
    assert_eq!(through, object.size);
    assert_eq!(reads.len() - header_reads.len(), 1);
}

coven_foundation::test_cases! {
    tokio::test;
    a_maximum_header_takes_two_ranges;
    a_maximum_write_header_uses_two_ranges_and_preserves_every_overread_byte(
        maximum_write_header(),
        WriteObjectPrefix::MAX_HEADER_END,
        WriteObjectPrefix::header_end
    );
    a_maximum_snapshot_prefix_uses_two_ranges_and_preserves_every_overread_byte(
        maximum_snapshot_prefix(),
        SnapshotObjectPrefix::MAX_SIGNED_PREFIX,
        SnapshotObjectPrefix::signed_length
    );
}

#[tokio::test]
async fn retaining_the_rest_continues_over_local_input_without_another_request() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    let bytes: Vec<_> = (0..150_001).map(|i| (i % 253) as u8).collect();
    storage.create(&path, &bytes).await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let mut stream = input.stream(storage.as_ref()).await;
    assert_eq!(stream.read_exact(70_000).await.unwrap(), bytes[..70_000]);
    stream.retain_rest().await.unwrap();
    let requests = storage.request_count();
    assert_eq!(stream.position(), 70_000);
    assert_eq!(stream.read_exact(bytes.len() - 70_000).await.unwrap(), bytes[70_000..]);
    stream.drain().await.unwrap();
    assert_eq!(storage.request_count(), requests);
    drop(stream);
    input.receive(storage.as_ref()).await.unwrap();
    assert_eq!(storage.request_count(), requests);
}
