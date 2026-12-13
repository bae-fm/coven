//! Authentication and bounded decoding of a complete sequence slot.

use crate::{
    chunk_reader::{ChunkReader, PartPlaintext, SlotPlaintext},
    history::History,
};
use coven_crypto::{MemberIdentity, ObjectHasher, Signature, StoreKeyring, SIGNATURE_LEN};
use coven_database::{
    DownloadedPartStream, DownloadedWriteStream, HeaderEvidence, RetainedBytes, WriteAuthorship,
};
use coven_format::{
    floor::OriginalSlot,
    path::ObjectPath,
    sealed_slot::{BoundedSlot, SlotKind, SlotObjectPrefix},
    sealed_write::WriteObjectPrefix,
    sequence::{SlotFrame, SlotHeader},
    writes_slot,
};
use coven_merge::{Audience, Slot};
use coven_sync_base::{
    write_object::{checked, damaged},
    Refusal, SyncError,
};
use std::{
    io::{Read, Seek, SeekFrom},
    sync::Arc,
};

/// An authenticated slot: its signed envelope and its decoded body.
pub struct ReceivedSlot {
    envelope: SlotEnvelope,
    body: SlotBody,
}
/// Where a slot lives, its sealed header and routing, and its complete digest.
pub struct SlotEnvelope {
    pub(crate) path: ObjectPath,
    /// The slot's sealed header.
    pub header: SlotHeader,
    pub(crate) prefix: SlotObjectPrefix,
    /// The digest of the complete object.
    pub digest: [u8; 32],
}
impl SlotEnvelope {
    /// The slot the envelope's path names. Decoding checked the header's
    /// predecessor against that path, so `after` is one less than it.
    pub fn slot(&self) -> Slot {
        self.path.slot_number().expect("an opened slot's path names a slot")
    }
}
impl ReceivedSlot {
    /// The slot's signed envelope.
    pub fn envelope(&self) -> &SlotEnvelope {
        &self.envelope
    }
    /// Whether the slot carries writes.
    pub fn writes(&self) -> bool {
        matches!(self.body, SlotBody::Writes { .. })
    }
    /// The envelope and the body.
    pub fn into_parts(self) -> (SlotEnvelope, SlotBody) {
        (self.envelope, self.body)
    }
}
/// What a slot carries after its header.
pub enum SlotBody {
    /// An admin change, a key copy or an announcement.
    Bounded {
        /// The decoded frame.
        frame: SlotFrame,
        /// The slot's bytes, kept as the original.
        original: OriginalSlot,
    },
    /// A device's writes.
    Writes {
        /// The complete sealed slot's length, signature included.
        size: u64,
        /// One download stream for each write.
        writes: Vec<DownloadedWriteStream<PartPlaintext>>,
    },
}

/// The next `length` bytes of `input`, refused as truncated damage when it has fewer.
pub fn read_exact(
    input: &mut (impl Read + Seek),
    length: usize,
    path: &ObjectPath,
) -> Result<Vec<u8>, SyncError> {
    let position = input.stream_position().map_err(|error| read_error(path, error))?;
    let end = input.seek(SeekFrom::End(0)).map_err(|error| read_error(path, error))?;
    input.seek(SeekFrom::Start(position)).map_err(|error| read_error(path, error))?;
    if end.checked_sub(position).is_none_or(|remaining| length as u64 > remaining) {
        return Err(damaged(path, Refusal::from(coven_format::Error::Truncated)));
    }
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes).map_err(|error| read_error(path, error))?;
    Ok(bytes)
}

/// The error for a failed read of the object at `path`: damage when the bytes caused it, else a
/// disk error.
pub(crate) fn read_error(path: &ObjectPath, error: std::io::Error) -> SyncError {
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        return damaged(path, Refusal::Parse { cause: Some(Arc::new(error)) });
    }
    match error.get_ref() {
        Some(cause) if cause.is::<coven_crypto::CryptoError>() => damaged(
            path,
            Refusal::Decryption {
                cause: Some(Arc::new(
                    *error
                        .into_inner()
                        .expect("cause")
                        .downcast::<coven_crypto::CryptoError>()
                        .expect("crypto error"),
                )),
            },
        ),
        Some(cause) if cause.is::<coven_format::Error>() => {
            let format = *error
                .into_inner()
                .expect("cause")
                .downcast::<coven_format::Error>()
                .expect("format error");
            match checked::<()>(path, Err(format)) {
                Err(error) => error,
                Ok(()) => unreachable!("error supplied"),
            }
        }
        _ => SyncError::disk(error),
    }
}

/// A complete slot's clear prefix: its kind, sealing key and any copy
/// routing. It authenticates nothing until the slot's signature verifies.
pub fn clear_prefix(
    mut input: RetainedBytes,
    path: &ObjectPath,
) -> Result<SlotObjectPrefix, SyncError> {
    let (mut head, length) = prefix_head(&mut input, path)?;
    head.truncate(length);
    checked(path, SlotObjectPrefix::decode(&head))
}

/// The slot's first bytes, read from its start, and the length of the clear
/// prefix they begin with. They hold the whole prefix: an admission's, which
/// only its bounded slot bounds, is read through that bound (D9).
fn prefix_head(
    input: &mut RetainedBytes,
    path: &ObjectPath,
) -> Result<(Vec<u8>, usize), SyncError> {
    let size = input.len();
    input.seek(SeekFrom::Start(0)).map_err(SyncError::disk)?;
    let mut head = read_exact(input, size.min(SlotObjectPrefix::MAX_LENGTH as u64) as usize, path)?;
    if checked(path, SlotObjectPrefix::admission(&head))? {
        let bound = size.min(coven_format::sequence::MAX_BOUNDED_SLOT as u64) as usize;
        head.extend(read_exact(input, bound - head.len(), path)?);
    }
    let length = checked(path, SlotObjectPrefix::length(&head))?;
    if length > head.len() {
        return Err(damaged(path, Refusal::from(coven_format::Error::Truncated)));
    }
    Ok((head, length))
}

/// Open the retained slot object, checking its signer against `history` and reading the parts whose
/// audience `readable` accepts.
pub fn open(
    mut input: RetainedBytes,
    path: &ObjectPath,
    ring: &StoreKeyring,
    history: &History,
    readable: impl Fn(&Audience) -> bool,
) -> Result<ReceivedSlot, SyncError> {
    let size = input.len();
    let (mut head, length) = prefix_head(&mut input, path)?;
    head.truncate(length);
    let prefix = checked(path, SlotObjectPrefix::decode(&head))?;
    if !matches!(prefix.kind, SlotKind::Writes) {
        if size > coven_format::sequence::MAX_BOUNDED_SLOT as u64 {
            return Err(damaged(path, Refusal::Parse { cause: None }));
        }
        input.seek(SeekFrom::Start(0)).map_err(SyncError::disk)?;
        let bytes = read_exact(&mut input, size as usize, path)?;
        return open_bounded(bytes, path, ring, history);
    }
    let sealed_length = size
        .checked_sub(length as u64 + SIGNATURE_LEN as u64)
        .ok_or_else(|| damaged(path, Refusal::from(coven_format::Error::Truncated)))?;
    let plaintext_length =
        checked(path, coven_format::sealed_stream::plaintext_length(sealed_length))?;
    if !history.accepted(ring, &coven_merge::Audience::Store, prefix.key) {
        return Err(SyncError::KeyUnavailable {
            audience: coven_merge::Audience::Store,
            key: prefix.key,
        });
    }
    let key = coven_sync_base::write_seal::derive(ring, &coven_merge::Audience::Store, prefix.key)?;
    // The chunks are hashed for the signature as they are opened, so the
    // slot is read once.
    let mut digest = DigestStream::new();
    digest.update(&head);
    let mut plain = ChunkReader::new(
        input.clone(),
        length as u64,
        plaintext_length,
        Arc::from(path.as_str()),
        Arc::from(head),
        Arc::new(key),
        0,
    )
    .hashing(digest);
    let head = read_exact(&mut plain, writes_slot::HEAD_LEN, path)?;
    let (header, count) = checked(path, writes_slot::decode_head(&head, path))?;
    let mut previous = None;
    let mut writes = Vec::new();
    for _ in 0..count {
        let field = read_exact(&mut plain, 8, path)?.try_into().expect("eight bytes");
        let position = plain.stream_position().map_err(SyncError::disk)?;
        let length =
            checked(path, writes_slot::decode_write_length(field, plain.len() - position))?;
        let write = inner(&mut plain, path, length, ring, history, &readable)?;
        checked(path, writes_slot::check_write(&header, previous, &write.header.header))?;
        if history
            .owner(write.header.header.position.device, write.header.header.read_through)
            .map_err(|failure| damaged(path, failure))?
            .0
            != header.author
        {
            return Err(damaged(path, Refusal::NotAuthorized));
        }
        if writes.first().is_some_and(|first: &DownloadedWriteStream<PartPlaintext>| {
            first.signer != write.signer
        }) {
            return Err(damaged(path, Refusal::NotAuthorized));
        }
        previous = Some(write.header.header.position.number);
        writes.push(write);
    }
    if plain.stream_position().map_err(SyncError::disk)? != plain.len() {
        return Err(damaged(path, Refusal::from(coven_format::Error::TrailingBytes)));
    }
    let digest = plain.digest().ok_or(coven_database::DbError::Invariant {
        what: "opening a writes slot reads each of its chunks once, in order",
    })?;
    input
        .seek(SeekFrom::Start(size - SIGNATURE_LEN as u64))
        .map_err(|error| read_error(path, error))?;
    let signature: [u8; SIGNATURE_LEN] =
        read_exact(&mut input, SIGNATURE_LEN, path)?.try_into().expect("a signature's length");
    let digest = digest.finish(signature).verify(
        path,
        &writes.first().expect("positive batch count").signer,
        None,
    )?;
    Ok(ReceivedSlot {
        envelope: SlotEnvelope { path: path.clone(), header, prefix, digest },
        body: SlotBody::Writes { size, writes },
    })
}

/// Open a bounded slot held whole in memory.
pub fn open_bounded(
    bytes: Vec<u8>,
    path: &ObjectPath,
    ring: &StoreKeyring,
    history: &History,
) -> Result<ReceivedSlot, SyncError> {
    let object = checked(path, BoundedSlot::decode(&bytes))?;
    let (header, frame) = bounded_plaintext(&bytes, path, ring)?;
    if !history.accepted(ring, &coven_merge::Audience::Store, object.prefix.key) {
        let introduced = match &frame {
            SlotFrame::Admin(change) => {
                crate::history::introductions(change).into_iter().find(|(audience, id, _)| {
                    *audience == coven_merge::Audience::Store && *id == object.prefix.key
                })
            }
            _ => None,
        };
        match introduced {
            Some((_, id, hash)) => {
                ring.store_key(id)?.check_hash(&hash).map_err(|error| {
                    damaged(path, Refusal::WrongIdentity { cause: Some(Arc::new(error)) })
                })?;
            }
            _ => {
                return Err(SyncError::KeyUnavailable {
                    audience: coven_merge::Audience::Store,
                    key: object.prefix.key,
                })
            }
        }
    }
    let signer = history.signer(&header, Some(&frame)).map_err(|failure| damaged(path, failure))?;
    let mut digest = DigestStream::new();
    digest.update(&bytes[..bytes.len() - SIGNATURE_LEN]);
    let digest = digest.finish(*object.signature.as_bytes()).verify(path, &signer, None)?;
    let prefix = object.prefix;
    Ok(ReceivedSlot {
        envelope: SlotEnvelope { path: path.clone(), header, prefix, digest },
        body: SlotBody::Bounded {
            frame,
            original: OriginalSlot {
                slot: path.slot_number().expect("checked slot path"),
                object: bytes,
            },
        },
    })
}

/// Bootstrap routing only. The caller must verify the original slot's
/// signature against reconstructed history before using it as authority.
pub fn bounded_plaintext(
    bytes: &[u8],
    path: &ObjectPath,
    ring: &StoreKeyring,
) -> Result<(SlotHeader, SlotFrame), SyncError> {
    let object = checked(path, BoundedSlot::decode(bytes))?;
    let prefix = object.prefix.encode()?;
    let key = coven_sync_base::write_seal::derive(
        ring,
        &coven_merge::Audience::Store,
        object.prefix.key,
    )?;
    let plain = key
        .open_object_chunk(path.as_str(), &prefix, 0, 0, object.chunk)
        .map_err(|error| damaged(path, Refusal::Decryption { cause: Some(Arc::new(error)) }))?;
    let (header, frame) = checked(path, SlotFrame::decode(&plain, path))?;
    checked(path, object.prefix.kind.check_frame(&frame))?;
    Ok((header, frame))
}

/// The digests of a complete signed object: what its signature covers and
/// its complete bytes. Computing them needs the bytes once; verifying them
/// against a signer later needs no bytes.
#[derive(Clone)]
pub struct SignedDigest {
    signed: coven_crypto::ObjectDigest,
    complete: [u8; 32],
    signature: Signature,
}

/// The digests of a signed object, taken as its bytes pass once, in order.
/// The signature covers every byte before it, so the complete digest goes on
/// from where the signed one stops.
pub(crate) struct DigestStream {
    signed: ObjectHasher,
}

impl DigestStream {
    /// A digest of no bytes yet.
    pub(crate) fn new() -> Self {
        Self { signed: ObjectHasher::new() }
    }
    /// The next bytes the signature covers: everything before it.
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        self.signed.update(bytes);
    }
    /// The object's last bytes, its signature.
    pub(crate) fn finish(self, signature: [u8; SIGNATURE_LEN]) -> SignedDigest {
        let mut complete = self.signed.clone();
        complete.update(&signature);
        SignedDigest {
            signed: self.signed.finish(),
            complete: *complete.finish().as_bytes(),
            signature: Signature::from_bytes(signature),
        }
    }
}

impl SignedDigest {
    /// The digests of the signed object in `input`.
    pub(crate) fn read(mut input: RetainedBytes, path: &ObjectPath) -> Result<Self, SyncError> {
        input.seek(SeekFrom::Start(0)).map_err(SyncError::disk)?;
        let mut left = input
            .len()
            .checked_sub(SIGNATURE_LEN as u64)
            .ok_or_else(|| damaged(path, Refusal::from(coven_format::Error::Truncated)))?;
        let mut digest = DigestStream::new();
        while left > 0 {
            let bytes = read_exact(
                &mut input,
                left.min(coven_format::chunks::CHUNK_SIZE as u64) as usize,
                path,
            )?;
            digest.update(&bytes);
            left -= bytes.len() as u64;
        }
        let signature: [u8; SIGNATURE_LEN] =
            read_exact(&mut input, SIGNATURE_LEN, path)?.try_into().expect("a signature's length");
        Ok(digest.finish(signature))
    }

    /// The SHA-256 of the complete object, which an announcement names.
    pub(crate) fn complete(&self) -> &[u8; 32] {
        &self.complete
    }

    /// Check the expected complete digest first, then the signature.
    pub(crate) fn verify(
        &self,
        path: &ObjectPath,
        signer: &coven_crypto::SigningKey,
        expected: Option<&[u8; 32]>,
    ) -> Result<[u8; 32], SyncError> {
        if expected.is_some_and(|expected| *expected != self.complete) {
            return Err(coven_sync_base::write_object::wrong_identity(path));
        }
        signer
            .verify_object(path.as_str(), &self.signed, &self.signature)
            .map_err(|error| damaged(path, Refusal::Signature { cause: Some(Arc::new(error)) }))?;
        Ok(self.complete)
    }
}

/// The next `length` bytes of one write, refused as truncated damage past its end.
fn read_inner(
    input: &mut std::io::Take<&mut SlotPlaintext>,
    length: usize,
    path: &ObjectPath,
) -> Result<Vec<u8>, SyncError> {
    if length as u64 > input.limit() {
        return Err(damaged(path, Refusal::from(coven_format::Error::Truncated)));
    }
    read_exact(input, length, path)
}

/// Open the write of `length` bytes that `input` is at, reading the parts whose audience `readable`
/// accepts.
#[expect(
    clippy::map_err_ignore,
    reason = "an identity hint that does not decode is a KeyIdentity mismatch"
)]
pub fn inner(
    input: &mut SlotPlaintext,
    path: &ObjectPath,
    length: u64,
    ring: &StoreKeyring,
    history: &History,
    readable: impl Fn(&Audience) -> bool,
) -> Result<DownloadedWriteStream<PartPlaintext>, SyncError> {
    let mut input = input.take(length);
    let mut bytes = read_inner(&mut input, 23, path)?;
    let prefix_length = checked(path, WriteObjectPrefix::length(&bytes))?;
    bytes.extend(read_inner(&mut input, prefix_length - bytes.len(), path)?);
    let prefix = checked(path, WriteObjectPrefix::decode(&bytes))?;
    let aad: Arc<[u8]> = Arc::from(bytes.clone());
    let mut hash = ObjectHasher::new();
    hash.update(&bytes);
    let mut piece = read_inner(&mut input, 4, path)?;
    let header_length = checked(path, WriteObjectPrefix::header_chunk_length(&piece))?;
    piece.extend(read_inner(&mut input, header_length - 4, path)?);
    hash.update(&piece);
    let sealed = checked(path, WriteObjectPrefix::header_chunk(&piece))?;
    let key =
        coven_sync_base::write_seal::derive(ring, &coven_merge::Audience::Store, prefix.store_key)?;
    let plain = key
        .open_identified_header::<{ coven_format::FRAME_PREFIX_LEN + 16 }>(&aad, sealed, |hint| {
            let write = coven_format::merge_fields::decode_write_id(
                &hint[coven_format::FRAME_PREFIX_LEN..],
            )
            .map_err(|_| coven_crypto::CryptoError::KeyIdentity)?;
            coven_format::writes_slot::identity(path.store(), write)
                .map_err(|_| coven_crypto::CryptoError::KeyIdentity)
        })
        .map_err(|error| damaged(path, Refusal::Decryption { cause: Some(Arc::new(error)) }))?;
    let header = checked(path, coven_format::write_stream::WriteHeaderFrame::decode(&plain))?;
    let identity: Arc<str> =
        Arc::from(coven_format::writes_slot::identity(path.store(), header.header.position)?);
    let signer = history.write_signer(&header).map_err(|failure| damaged(path, failure))?;
    let expected = checked(
        path,
        coven_format::sealed_write::sealed_length(
            plain.len(),
            &header.parts.iter().map(|part| part.plaintext_length).collect::<Vec<_>>(),
        ),
    )?;
    if expected != length {
        return Err(damaged(path, Refusal::Parse { cause: None }));
    }
    let tail_bytes =
        read_inner(&mut input, WriteObjectPrefix::tail_length(prefix.part_keys.len()), path)?;
    hash.update(&tail_bytes);
    let tail = checked(path, prefix.decode_tail(&tail_bytes))?;
    signer
        .verify_write_header(&identity, &aad, &piece, &tail.roots, &tail.signature)
        .map_err(|error| damaged(path, Refusal::Signature { cause: Some(Arc::new(error)) }))?;
    let evidence = HeaderEvidence {
        prefix: aad.to_vec(),
        header: piece,
        roots: tail.roots,
        signature: *tail.signature.as_bytes(),
    };
    let mut layout = checked(
        path,
        prefix
            .clone()
            .opened_header(&plain, header.parts.iter().map(|part| part.plaintext_length).collect()),
    )?;
    let mut parts = Vec::new();
    let mut hashers = Vec::new();
    while let Some(coordinate) = layout.next_chunk() {
        let part = &header.parts[coordinate.section as usize - 1];
        if coordinate.index == 0 {
            let readable = readable(&part.audience);
            let opens = readable && history.accepted(ring, &part.audience, coordinate.key);
            if readable && !opens {
                return Err(SyncError::KeyUnavailable {
                    audience: part.audience.clone(),
                    key: coordinate.key,
                });
            }
            if opens {
                let key = Arc::new(coven_sync_base::write_seal::derive(
                    ring,
                    &part.audience,
                    coordinate.key,
                )?);
                hashers.push(Some(key.authorship_hasher()));
                let position = input.get_mut().stream_position().map_err(SyncError::disk)?;
                parts.push(DownloadedPartStream::Opened(ChunkReader::new(
                    input.get_mut().clone(),
                    position,
                    part.plaintext_length,
                    identity.clone(),
                    aad.clone(),
                    key,
                    coordinate.section,
                )));
            } else {
                hashers.push(None);
                parts.push(DownloadedPartStream::Skipped);
            }
        }
        let mut bytes = read_inner(&mut input, 4, path)?;
        let chunk_length = checked(path, layout.chunk_length(&bytes))?;
        bytes.extend(read_inner(&mut input, chunk_length - 4, path)?);
        checked(path, layout.decode_chunk(&bytes))?;
        hash.update(&bytes);
    }
    let signature =
        checked(path, layout.read_signature(&read_inner(&mut input, SIGNATURE_LEN, path)?))?;
    checked(path, layout.finish(&[]))?;
    signer
        .verify_object(&identity, &hash.finish(), &signature)
        .map_err(|error| damaged(path, Refusal::Signature { cause: Some(Arc::new(error)) }))?;
    if input.limit() != 0 {
        return Err(damaged(path, Refusal::Parse { cause: None }));
    }
    Ok(DownloadedWriteStream {
        header,
        parts,
        signer,
        authorship: WriteAuthorship { evidence, hashers },
    })
}

/// The bytes of a bounded slot: `frame` sealed under `prefix`'s key and signed by `member`.
pub fn seal_bounded(
    path: &ObjectPath,
    header: &SlotHeader,
    frame: &SlotFrame,
    prefix: SlotObjectPrefix,
    ring: &StoreKeyring,
    member: &MemberIdentity,
) -> Result<Vec<u8>, SyncError> {
    let aad = prefix.encode()?;
    let plain = frame.encode(header, path)?;
    let key = coven_sync_base::write_seal::derive(ring, &coven_merge::Audience::Store, prefix.key)?;
    let sealed = key.reseal_object_chunk(path.as_str(), &aad, 0, 0, &plain);
    let mut bytes = prefix.encode_chunk(&sealed)?;
    let mut hash = ObjectHasher::new();
    hash.update(&bytes);
    bytes.extend_from_slice(member.keys().sign_object(path.as_str(), &hash.finish()).as_bytes());
    Ok(bytes)
}
