use super::*;
use crate::snapshot::{ReadFrame, SnapshotEncoder, SnapshotRun};
use crate::tests::Generator;
use crate::{chunks::PlaintextChunks, test_utils, value::Value, FRAME_PREFIX_LEN};

#[test]
fn losses_stream_more_rows_than_a_frame_can_hold() {
    let count = 70_000;
    let mut header = test_utils::snapshot_header();
    header.counts = [0, 0, 0, 0, count, 0, 0, 0, 0, 0, 0, 0, 0];
    let (mut encoder, first) = SnapshotEncoder::start(header).unwrap();
    let mut index = 0;
    let frames = std::iter::once(Ok(first)).chain(std::iter::from_fn(move || {
        if index > count {
            return None;
        }
        if index == count {
            index += 1;
            return Some(encoder.finish());
        }
        let mut row = test_utils::excluded_loss();
        row.row.key = crate::key::encode_key(&[Value::Integer(index as i64)]).unwrap();
        index += 1;
        Some(encoder.record(SnapshotRecord::Loss(row)))
    }));
    let mut decoder =
        SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
    let oracle = test_utils::oracle();
    let mut received = 0;
    for chunk in PlaintextChunks::new(frames) {
        let chunk = chunk.unwrap();
        let mut bytes = chunk.as_slice();
        while let Some(record) = decoder.next_record(&mut bytes, &oracle).unwrap() {
            if let SnapshotRecord::Loss(loss) = record {
                assert_eq!(
                    crate::key::decode_key(&loss.row.key).unwrap(),
                    [Value::Integer(received)]
                );
                received += 1;
            }
        }
    }
    assert_eq!(received as u64, count);
    decoder.finish().unwrap();
}

#[test]
fn missing_end_markers_partial_frames_and_wrong_prefix_audiences_are_refused() {
    let frames = test_utils::snapshot_frames();
    let bytes = frames.concat();
    for end in 0..bytes.len() {
        let mut decoder =
            SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
        let mut input = &bytes[..end];
        let result = (|| {
            while decoder.next_record(&mut input, &test_utils::oracle())?.is_some() {}
            decoder.finish()
        })();
        assert!(result.is_err(), "truncation {end}");
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    let mut decoder =
        SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
    let mut input = trailing.as_slice();
    while decoder.next_record(&mut input, &test_utils::oracle()).unwrap().is_some() {}
    assert!(decoder.finish().is_err());
    let mut decoder = SnapshotChunkDecoder::new(crate::sealed_snapshot::SnapshotObjectPrefix {
        audience: coven_merge::Audience::Circle(coven_crypto::CircleId(uuid::Uuid::from_u128(1))),
        ..test_utils::snapshot_prefix(&test_utils::snapshot_header())
    });
    assert!(decoder.next_record(&mut bytes.as_slice(), &test_utils::oracle()).is_err());
}

#[test]
fn generated_snapshot_chunks_never_panic() {
    let mut source = Generator(0x29fa_143du64);
    for n in 0..25_000 {
        let mut bytes: Vec<_> = (0..n % 512).map(|_| source.next() as u8).collect();
        if n % 2 == 0 && bytes.len() >= 7 {
            bytes[..3].copy_from_slice(&[5, 0, 1]);
            let length = (bytes.len() - 7) as u32;
            bytes[3..7].copy_from_slice(&length.to_be_bytes());
        }
        let mut decoder =
            SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
        let mut input = bytes.as_slice();
        let result = (|| {
            while decoder.next_record(&mut input, &test_utils::oracle())?.is_some() {}
            decoder.finish()
        })();
        assert!(result.is_err());
    }
}

/// The header's decoder and the frames after the header, of `bytes` in one cut.
fn cut(bytes: &[u8]) -> (SnapshotChunkDecoder, Vec<Vec<u8>>) {
    let mut decoder =
        SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
    let cut = decoder.cut(bytes).unwrap();
    assert_eq!(cut.refused, None);
    let frames = cut.frames.into_iter().map(Cow::into_owned).collect();
    (decoder, frames)
}

/// The run of `frames`, which come after the next `before` ones, and the
/// records it reads.
fn run(
    snapshot: &SnapshotDecoder,
    before: usize,
    frames: &[Vec<u8>],
) -> Result<(SnapshotRun, Vec<SnapshotRecord>), Error> {
    let oracle = test_utils::oracle();
    let mut run = snapshot.run_after(before as u64);
    let mut records = Vec::new();
    for frame in frames {
        records.extend(run.frame(ReadFrame::new(frame)?, &oracle)?);
    }
    Ok((run, records))
}

/// A loader stages each decoded record's frame and reads it back as the same
/// record, without decoding the snapshot again.
#[test]
fn each_decoded_record_reads_back_from_its_frame() {
    let (mut decoder, frames) = cut(&test_utils::snapshot_frames().concat());
    let oracle = test_utils::oracle();
    let snapshot = decoder.after_header().unwrap();
    let mut records = 0;
    for frame in &frames {
        let Some(record) = snapshot.frame(frame, &oracle).unwrap() else { continue };
        let counter = coven_foundation::test_work::Counter::new();
        let read = counter.scope(|| SnapshotRecord::decode_checked(frame, &oracle));
        assert_eq!(read.unwrap(), record);
        assert_eq!(counter.take().snapshot_decodes, 0);
        records += 1;
    }
    decoder.finish().unwrap();
    assert!(records > 0);
    let mut header = test_utils::snapshot_frames().remove(0);
    assert!(SnapshotRecord::decode_checked(&header, &oracle).is_err());
    header.truncate(header.len() - 1);
    assert!(SnapshotRecord::decode_checked(&header, &oracle).is_err());
}

/// Bytes cut into frames in batches of any size give each frame once.
#[test]
fn batches_cut_into_the_same_frames() {
    let bytes = test_utils::snapshot_frames().concat();
    let (_, whole) = cut(&bytes);
    assert_eq!(whole, test_utils::snapshot_frames()[1..]);
    let mut decoder =
        SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
    let mut frames = Vec::new();
    for batch in bytes.chunks(97) {
        frames.extend(decoder.cut(batch).unwrap().frames.into_iter().map(Cow::into_owned));
    }
    assert_eq!(frames, whole);
}

/// The frames before one that no snapshot has are cut, and the refusal of that
/// one comes with them.
#[test]
fn a_refused_frame_comes_after_the_frames_before_it() {
    let mut bytes = test_utils::snapshot_frames().concat();
    bytes.extend([0xff; FRAME_PREFIX_LEN]);
    let mut decoder =
        SnapshotChunkDecoder::new(test_utils::snapshot_prefix(&test_utils::snapshot_header()));
    let cut = decoder.cut(&bytes).unwrap();
    assert_eq!(cut.frames, test_utils::snapshot_frames()[1..]);
    assert!(cut.refused.is_some());
}

/// Runs decoded apart from each other, the last one first, read the records
/// that one decoder reads, wherever the frames are cut.
#[test]
fn runs_decoded_apart_read_the_records_of_one_decoder() {
    for size in 1..=test_utils::snapshot_frames().len() {
        let (mut decoder, frames) = cut(&test_utils::snapshot_frames().concat());
        let snapshot = decoder.after_header().unwrap();
        let mut runs: Vec<_> = frames
            .chunks(size)
            .enumerate()
            .rev()
            .map(|(n, frames)| run(snapshot, n * size, frames).unwrap())
            .collect();
        let mut records = Vec::new();
        while let Some((run, read)) = runs.pop() {
            snapshot.append(run).unwrap();
            records.extend(read);
        }
        decoder.finish().unwrap();
        assert_eq!(records, test_utils::snapshot_records(), "runs of {size}");
    }
}

/// A run can't compare its first record with the one before it, so going on
/// after the run does.
#[test]
fn a_run_out_of_order_after_the_one_before_it_is_refused() {
    let (mut decoder, frames) = cut(&test_utils::snapshot_frames().concat());
    let snapshot = decoder.after_header().unwrap();
    let (first, _) = run(snapshot, 0, &frames[..1]).unwrap();
    // The write that the first run ended with, again.
    let (again, _) = run(snapshot, 1, &frames[..1]).unwrap();
    snapshot.append(first).unwrap();
    assert_eq!(
        snapshot.append(again).unwrap_err(),
        Error::Invalid { field: "snapshot record order", rule: crate::error::Rule::Order }
    );
}

/// The counts say which section a run's frames are of, wherever it begins.
#[test]
fn a_run_refuses_a_record_of_another_section() {
    let (mut decoder, frames) = cut(&test_utils::snapshot_frames().concat());
    let snapshot = decoder.after_header().unwrap();
    assert!(run(snapshot, 0, &frames[frames.len() - 2..]).is_err());
    assert!(run(snapshot, frames.len() - 1, &frames[..1]).is_err());
    assert!(run(snapshot, frames.len(), &frames[frames.len() - 1..]).is_err());
}

/// Reading only the history passes over every other record, and still
/// refuses a stream without its end marker.
#[test]
fn history_reading_returns_only_original_slots_and_claims() {
    let bytes = test_utils::snapshot_frames().concat();
    let oracle = test_utils::oracle();
    let prefix = test_utils::snapshot_prefix(&test_utils::snapshot_header());
    let mut full = SnapshotChunkDecoder::new(prefix.clone());
    let mut input = bytes.as_slice();
    let mut expected = Vec::new();
    while let Some(record) = full.next_record(&mut input, &oracle).unwrap() {
        if matches!(
            record,
            SnapshotRecord::Admin(_)
                | SnapshotRecord::KeyCopy(_)
                | SnapshotRecord::Announcement(_)
                | SnapshotRecord::Claim(_)
        ) {
            expected.push(record);
        }
    }
    let mut history = SnapshotChunkDecoder::new(prefix.clone());
    let mut found = Vec::new();
    for chunk in bytes.chunks(97) {
        let mut chunk = chunk;
        while let Some(record) = history.next_history(&mut chunk).unwrap() {
            found.push(record);
        }
    }
    history.finish().unwrap();
    assert_eq!(expected.len(), 5);
    assert_eq!(found, expected);
    let mut truncated = SnapshotChunkDecoder::new(prefix);
    let mut input = &bytes[..bytes.len() - 1];
    while truncated.next_history(&mut input).unwrap().is_some() {}
    assert!(truncated.finish().is_err());
}
