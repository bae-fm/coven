use super::{take, walk_snapshot, walk_write};
use crate::{
    chunks::FrameDecoder,
    sealed_floor::{FloorPrefixDecoder, FloorPrefixEncoder},
    sealed_slot::{BoundedSlot, SlotObjectPrefix},
    sealed_stream::StreamObjectLayout,
    sealed_write::WriteObjectPrefix,
    snapshot::{SnapshotDecoder, SnapshotEncoder},
    test_utils as f,
    tests::{blob_mutations, hex, mutations, sealed_mutations, within},
    write_stream::WriteHeaderFrame,
    Error,
};

fn stream(mut bytes: &[u8], mut visit: impl FnMut(&[u8])) -> Result<(), Error> {
    let mut reader = StreamObjectLayout::new();
    let mut writer = StreamObjectLayout::new();
    while bytes.len() > 64 {
        let length = reader.chunk_length(bytes)?;
        let piece = take(&mut bytes, length)?;
        let sealed = reader.decode_chunk(piece)?;
        assert_eq!(writer.encode_chunk(sealed)?, piece);
        visit(sealed);
    }
    reader.read_signature(bytes)?;
    writer.read_signature(bytes)?;
    Ok(())
}

fn floor(mut bytes: &[u8], visit: impl FnMut(&[u8])) -> Result<(), Error> {
    let first = take(&mut bytes, FloorPrefixDecoder::HEADER_LENGTH)?;
    let mut reader = FloorPrefixDecoder::start(first)?;
    let (mut writer, header) =
        FloorPrefixEncoder::start(reader.key, reader.first, reader.remaining())?;
    assert_eq!(first, header);
    while reader.remaining() > 0 {
        let length = reader.copy_length(bytes)?;
        let piece = take(&mut bytes, length)?;
        assert_eq!(writer.copy(&reader.copy(piece)?)?, piece);
    }
    reader.finish()?;
    writer.finish()?;
    stream(bytes, visit)
}

#[test]
#[expect(
    clippy::let_underscore_must_use,
    reason = "the mutations check that decoding never panics; any result is fine"
)]
fn every_sequence_envelope_fixture_decodes_all_truncations_and_bit_changes() {
    for text in [
        include_str!("../../fixtures/sealed-creation.hex"),
        include_str!("../../fixtures/sealed-announcement.hex"),
        include_str!("../../fixtures/sealed-circle-announcement.hex"),
    ] {
        let bytes = hex(text);
        assert_eq!(BoundedSlot::decode(&bytes).unwrap().encode().unwrap(), bytes);
        mutations(&bytes, |changed| {
            if let Ok(object) = BoundedSlot::decode(changed) {
                assert_eq!(object.encode().unwrap(), changed);
            }
        });
    }
    let bytes = hex(include_str!("../../fixtures/sealed-floor.hex"));
    let mut bodies = Vec::new();
    floor(&bytes, |sealed| bodies.push(within(&bytes, sealed))).unwrap();
    sealed_mutations(&bytes, &bodies, |changed| {
        let _ = floor(changed, |_| {});
    });
    for text in [
        include_str!("../../fixtures/sealed-writes-slot.hex"),
        include_str!("../../fixtures/sealed-refused-writes-slot.hex"),
        include_str!("../../fixtures/sealed-reset-ignored-writes-slot.hex"),
    ] {
        let bytes = hex(text);
        let decode = |mut bytes: &[u8], visit: &mut dyn FnMut(&[u8])| -> Result<(), Error> {
            let length = SlotObjectPrefix::length(bytes)?;
            let prefix = take(&mut bytes, length)?;
            assert_eq!(SlotObjectPrefix::decode(prefix)?.encode()?, prefix);
            stream(bytes, visit)
        };
        let mut bodies = Vec::new();
        decode(&bytes, &mut |sealed| bodies.push(within(&bytes, sealed))).unwrap();
        sealed_mutations(&bytes, &bodies, |changed| {
            let _ = decode(changed, &mut |_| {});
        });
    }
    let bytes = hex(include_str!("../../fixtures/sealed-circle-snapshot.hex"));
    walk_snapshot(&bytes, |_, _| {}).unwrap();
    mutations(&bytes, |changed| {
        let _ = walk_snapshot(changed, |_, _| {});
    });
    let bytes = hex(include_str!("../../fixtures/sealed-migration-write.hex"));
    let prefix_length = WriteObjectPrefix::length(&bytes).unwrap();
    let piece_length = WriteObjectPrefix::header_chunk_length(&bytes[prefix_length..]).unwrap();
    let sealed =
        WriteObjectPrefix::header_chunk(&bytes[prefix_length..prefix_length + piece_length])
            .unwrap();
    let path = format!("coven/write/{}/1/4", f::STORE_ID);
    let header = f::store_key()
        .derive()
        .open_object_chunk(&path, &bytes[..prefix_length], 0, 0, sealed)
        .unwrap();
    let lengths: Vec<_> = WriteHeaderFrame::decode(&header)
        .unwrap()
        .parts
        .iter()
        .map(|part| part.plaintext_length)
        .collect();
    walk_write(&bytes, &header, &lengths, |_, _| {}).unwrap();
    mutations(&bytes, |changed| {
        let _ = walk_write(changed, &header, &lengths, |_, _| {});
    });
}

fn snapshot(
    bytes: &[u8],
    prefix: &crate::sealed_snapshot::SnapshotObjectPrefix,
) -> Result<Vec<u8>, Error> {
    let mut input = bytes;
    let mut frames = FrameDecoder::new(None);
    let first = frames.next(&mut input)?.ok_or(Error::Truncated)?;
    let mut reader = SnapshotDecoder::start(&first, prefix)?;
    let (mut writer, mut encoded) = SnapshotEncoder::start(reader.header().clone())?;
    while let Some(frame) = frames.next(&mut input)? {
        if let Some(record) = reader.frame(&frame, &f::oracle())? {
            encoded.extend(writer.record(record)?);
        }
    }
    frames.finish()?;
    reader.finish()?;
    encoded.extend(writer.finish()?);
    Ok(encoded)
}

#[test]
fn claim_snapshot_fixtures_decode_all_truncations_and_bit_changes() {
    let mut prefix = f::snapshot_prefix(&f::snapshot_header());
    prefix.through = 10;
    for bytes in include_str!("../../fixtures/snapshot-claims.hex").lines().map(hex) {
        assert_eq!(snapshot(&bytes, &prefix).unwrap(), bytes);
        mutations(&bytes, |changed| {
            if let Ok(encoded) = snapshot(changed, &prefix) {
                assert_eq!(encoded, changed);
            }
        });
    }
    for bytes in include_str!("../../fixtures/snapshot-settlement-claims.hex").lines().map(hex) {
        let decode = |mut bytes: &[u8]| -> Result<Vec<u8>, Error> {
            let length = crate::sealed_snapshot::SnapshotObjectPrefix::length(bytes)?;
            let piece = take(&mut bytes, length)?;
            let prefix = crate::sealed_snapshot::SnapshotObjectPrefix::decode(piece)?;
            let mut encoded = prefix.encode()?;
            encoded.extend(snapshot(bytes, &prefix)?);
            Ok(encoded)
        };
        assert_eq!(decode(&bytes).unwrap(), bytes);
        mutations(&bytes, |changed| {
            if let Ok(encoded) = decode(changed) {
                assert_eq!(encoded, changed);
            }
        });
    }
}

struct Pinned {
    write_prefix: Vec<u8>,
    snapshot_prefix: Vec<u8>,
    write: Vec<u8>,
    /// Where the pieces of `write` meet: its header frame and its chunks.
    write_boundaries: Vec<usize>,
    snapshot: Vec<u8>,
    /// Where the chunks of `snapshot` meet.
    snapshot_boundaries: Vec<usize>,
}

/// The offsets at which `pieces` meet in their concatenation.
fn boundaries(pieces: &[Vec<u8>]) -> Vec<usize> {
    pieces[..pieces.len() - 1]
        .iter()
        .scan(0, |end, piece| {
            *end += piece.len();
            Some(*end)
        })
        .collect()
}

fn pinned() -> Pinned {
    let pieces: Vec<_> = include_str!("../../fixtures/v1.hex").lines().map(hex).collect();
    let write_at = f::frame_examples().len();
    let header = WriteHeaderFrame::decode(&pieces[write_at + 1]).unwrap();
    let chunks = header.parts.iter().map(|part| part.chunk_count()).sum::<u64>();
    let snapshot_at = write_at + 2 + usize::try_from(chunks).unwrap();
    Pinned {
        write_prefix: pieces[write_at].clone(),
        snapshot_prefix: pieces[snapshot_at].clone(),
        write: pieces[write_at + 1..snapshot_at].concat(),
        write_boundaries: boundaries(&pieces[write_at + 1..snapshot_at]),
        snapshot: pieces[snapshot_at + 1..].concat(),
        snapshot_boundaries: boundaries(&pieces[snapshot_at + 1..]),
    }
}

fn decode_write(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let record = crate::write_stream::decode_plaintext(bytes)?;
    f::write_plaintext(&record)
}

#[test]
fn pinned_plaintext_chunks_decode_and_reencode_exactly() {
    let pinned = pinned();
    assert_eq!(decode_write(&pinned.write).unwrap(), pinned.write);
    let prefix =
        crate::sealed_snapshot::SnapshotObjectPrefix::decode(&pinned.snapshot_prefix).unwrap();
    assert_eq!(snapshot(&pinned.snapshot, &prefix).unwrap(), pinned.snapshot);
}

#[test]
fn pinned_object_prefixes_decode_every_truncation_and_bit_change() {
    let pinned = pinned();
    mutations(&pinned.write_prefix, |changed| {
        if let Ok(encoded) = WriteObjectPrefix::decode(changed).and_then(|p| p.encode()) {
            assert_eq!(encoded, changed);
        }
    });
    mutations(&pinned.snapshot_prefix, |changed| {
        let encoded = crate::sealed_snapshot::SnapshotObjectPrefix::decode(changed)
            .and_then(|prefix| prefix.encode());
        if let Ok(encoded) = encoded {
            assert_eq!(encoded, changed);
        }
    });
}

#[test]
fn pinned_plaintext_write_decodes_its_truncations_and_bit_changes() {
    let pinned = pinned();
    let blob = f::chunked_write_blob();
    blob_mutations(&pinned.write, &blob, &pinned.write_boundaries, |changed| {
        if let Ok(encoded) = decode_write(changed) {
            assert_eq!(encoded, changed);
        }
    });
}

#[test]
fn pinned_plaintext_snapshot_decodes_its_truncations_and_bit_changes() {
    let pinned = pinned();
    let prefix =
        crate::sealed_snapshot::SnapshotObjectPrefix::decode(&pinned.snapshot_prefix).unwrap();
    let blob = f::chunked_snapshot_blob();
    blob_mutations(&pinned.snapshot, &blob, &pinned.snapshot_boundaries, |changed| {
        if let Ok(encoded) = snapshot(changed, &prefix) {
            assert_eq!(encoded, changed);
        }
    });
}

/// The truncations and bit changes of line `line` of `fixture` that are
/// text: each that `reencoded` accepts, it encodes to the same text.
fn text_mutations(fixture: &str, line: usize, reencoded: impl Fn(&str) -> Option<String>) {
    let text = fixture.lines().nth(line).expect("the fixture's line");
    mutations(text.as_bytes(), |changed| {
        if let Ok(text) = std::str::from_utf8(changed) {
            if let Some(encoded) = reencoded(text) {
                assert_eq!(encoded, text);
            }
        }
    });
}

const CODES: &str = include_str!("../../fixtures/codes.txt");
const FILE_REFERENCE: &str = include_str!("../../fixtures/file-reference.txt");

#[test]
fn pinned_restore_code_text_decodes_every_truncation_and_bit_change() {
    text_mutations(CODES, 0, |text| {
        let code = crate::codes::RestoreCode::from_text(text).ok()?;
        Some(code.to_text().expect("an accepted code encodes").as_str().to_owned())
    });
}

#[test]
fn pinned_invite_code_text_decodes_every_truncation_and_bit_change() {
    text_mutations(CODES, 1, |text| {
        let code = crate::codes::InviteCode::from_text(text).ok()?;
        Some(code.to_text().expect("an accepted code encodes").as_str().to_owned())
    });
}

#[test]
fn pinned_pairing_code_text_decodes_every_truncation_and_bit_change() {
    text_mutations(CODES, 2, |text| {
        let code = crate::codes::PairingCode::from_text(text).ok()?;
        Some(code.to_text().expect("an accepted code encodes").as_str().to_owned())
    });
}

#[test]
fn pinned_object_path_text_decodes_every_truncation_and_bit_change() {
    text_mutations(FILE_REFERENCE, 0, |text| {
        Some(crate::path::ObjectPath::parse(text).ok()?.as_str().to_owned())
    });
}

#[test]
fn pinned_file_reference_text_decodes_every_truncation_and_bit_change() {
    text_mutations(FILE_REFERENCE, 1, |text| {
        let reference = crate::file_reference::FileReference::decode(text).ok()?;
        Some(reference.encode().as_str().to_owned())
    });
}
