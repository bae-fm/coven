//! A floor observation and the original evidence it carries.

use crate::{
    chunk_reader::SlotPlaintext,
    history::History,
    slot_object::{read_exact, SignedDigest},
    snapshot_object,
};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::StoreDatabase;
use coven_format::{
    floor::{FloorFrames, FloorHeader, OriginalSlot},
    floor_pointer::{FloorPointerHeader, FloorPointerPrefix},
    sealed_floor::FloorPrefixDecoder,
};
use coven_foundation::id_source::DeviceId;
use coven_merge::Slot;
use coven_storage::{ObjectPath, Storage, StorageFailure, StoredObject};
use coven_sync_base::{object_input::ObjectInput, write_object::checked, SyncError};
use std::{io::Seek, sync::Arc};

/// The floor: the pointer at `<store>/floor` and the body it names (§16.4).
/// The pointer's revision is what a conditional replacement observes.
#[derive(Clone)]
pub struct FloorObject {
    pointer: StoredObject,
    pointer_signed: SignedDigest,
    pointer_header: FloorPointerHeader,
    pointer_prefix: FloorPointerPrefix,
    body_signed: SignedDigest,
    /// The floor body's header.
    pub header: FloorHeader,
    /// The original announcement slots the floor carries.
    pub announcements: Vec<OriginalSlot>,
    /// The original key-copy slots the floor carries.
    pub copies: Vec<OriginalSlot>,
}

/// What a floor routes to this member, read before any store key is held
/// (§13). The scan position, the keys and what its copies name all remain
/// unauthenticated until the floor and its history authenticate.
pub struct FloorRouting {
    /// The floor's sealing key.
    pub key: coven_foundation::id_source::KeyId,
    /// Its first kept slot.
    pub first: coven_merge::Slot,
    /// The keys its copies routed to this member open.
    pub keys: Vec<snapshot_object::RoutedKey>,
    /// What its copies say of this member.
    pub naming: snapshot_object::Naming,
}

/// How many times a read follows a pointer that moved before its body was
/// fetched. Each follow means another device replaced the floor meanwhile.
const FOLLOWS: usize = 8;

/// The pointer's clear prefix and revision, read without any key.
async fn pointer_prefix(
    database: &StoreDatabase,
    storage: &dyn Storage,
    path: &ObjectPath,
) -> Result<Option<(FloorPointerPrefix, StoredObject)>, SyncError> {
    let response = match storage.stream_object(path, None).await {
        Ok(response) => response,
        Err(error) if error.failure() == StorageFailure::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let object = response.metadata().clone();
    let input = ObjectInput::receive_response(database, storage, path, response).await?;
    let mut raw = input.local_bytes().await?;
    let prefix = read_exact(&mut raw, FloorPointerPrefix::LENGTH, path)?;
    let prefix = checked(path, FloorPointerPrefix::decode(&prefix))?;
    input.release().await?;
    Ok(Some((prefix, object)))
}

/// The floor's routing for this member, or `None` without a floor: the
/// pointer's clear prefix names the body and its digest, and the body's clear
/// prefix holds the key copies. A body with another digest is damaged.
pub async fn routed_keys(
    database: &StoreDatabase,
    storage: &dyn Storage,
    path: &ObjectPath,
    member: &MemberIdentity,
) -> Result<Option<FloorRouting>, SyncError> {
    let mut seen: Option<StoredObject> = None;
    for _ in 0..FOLLOWS {
        let Some((pointer, object)) = pointer_prefix(database, storage, path).await? else {
            return Ok(None);
        };
        if seen.as_ref() == Some(&object) {
            return Err(coven_sync_base::write_object::wrong_identity(
                &pointer.body_path(path.store()),
            ));
        }
        let body = pointer.body_path(path.store());
        let response = match storage.stream_object(&body, None).await {
            Ok(response) => response,
            // The pointer moved on and its writer deleted the body it named.
            Err(error) if error.failure() == StorageFailure::NotFound => {
                seen = Some(object);
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let input = ObjectInput::receive_response(database, storage, &body, response).await?;
        let mut raw = input.local_bytes().await?;
        let prefix = read_exact(&mut raw, FloorPrefixDecoder::HEADER_LENGTH, &body)?;
        let mut decoder = checked(&body, FloorPrefixDecoder::start(&prefix))?;
        let key = decoder.key;
        let first = decoder.first;
        let mut keys = Vec::new();
        let mut naming = snapshot_object::Naming::default();
        while decoder.remaining() > 0 {
            let mut bytes = read_exact(&mut raw, 12, &body)?;
            let length = checked(&body, decoder.copy_length(&bytes))?;
            bytes.extend(read_exact(&mut raw, length - bytes.len(), &body)?);
            let original = checked(&body, decoder.copy(&bytes))?;
            let routed = snapshot_object::routed(&original, body.store(), member)?;
            keys.extend(routed.keys);
            naming.add(routed.naming);
        }
        checked(&body, decoder.finish())?;
        let signed = SignedDigest::read(input.local_bytes().await?, &body)?;
        input.release().await?;
        if pointer.key != key || pointer.first != first || signed.complete() != &pointer.body {
            return Err(coven_sync_base::write_object::wrong_identity(&body));
        }
        return Ok(Some(FloorRouting { key, first, keys, naming }));
    }
    Err(coven_sync_base::write_object::wrong_identity(path))
}

impl FloorObject {
    /// Follow the pointer to its body. Unchanged pointer bytes reuse the
    /// authenticated floor read before; the fresh GET still observes the
    /// pointer's revision after the caller's sequence reads. A body that is
    /// gone because the pointer moved on is followed to the new pointer's.
    pub async fn read(
        database: &StoreDatabase,
        storage: &dyn Storage,
        path: &ObjectPath,
        previous: Option<&Self>,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<Self>, SyncError> {
        let mut seen: Option<StoredObject> = None;
        for _ in 0..FOLLOWS {
            let mut response = match storage.stream_object(path, None).await {
                Ok(response) => response,
                Err(error) if error.failure() == StorageFailure::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            if let Some(previous) = previous {
                if response.metadata() == &previous.pointer {
                    // A response that is read to its end leaves its connection
                    // to the next request.
                    let mut unchanged = [0; 1024];
                    while response.read(&mut unchanged).await? > 0 {}
                    return Ok(Some(previous.clone()));
                }
            }
            let pointer = response.metadata().clone();
            if seen.as_ref() == Some(&pointer) {
                return Err(coven_sync_base::write_object::wrong_identity(path));
            }
            let input = ObjectInput::receive_response(database, storage, path, response).await?;
            let mut raw = input.local_bytes().await?;
            let mut prefix_bytes = read_exact(&mut raw, FloorPointerPrefix::LENGTH, path)?;
            let prefix = checked(path, FloorPointerPrefix::decode(&prefix_bytes))?;
            let sealed = raw
                .len()
                .checked_sub(prefix_bytes.len() as u64 + 64)
                .ok_or(coven_format::Error::Truncated)?;
            let length = checked(path, coven_format::sealed_stream::plaintext_length(sealed))?;
            let key = coven_sync_base::write_seal::derive(
                ring,
                &coven_merge::Audience::Store,
                prefix.key,
            )?;
            let mut plain = SlotPlaintext::new(
                raw,
                prefix_bytes.len() as u64,
                length,
                Arc::from(path.as_str()),
                Arc::from(std::mem::take(&mut prefix_bytes)),
                Arc::new(key),
                0,
            );
            let pointer_header = checked(
                path,
                FloorPointerHeader::decode(&snapshot_object::frame(&mut plain, path)?),
            )?;
            if plain.stream_position().map_err(SyncError::disk)? < plain.len() {
                return Err(coven_sync_base::write_object::damaged(
                    path,
                    coven_format::Error::Truncated.into(),
                ));
            }
            let pointer_signed = SignedDigest::read(input.local_bytes().await?, path)?;
            input.release().await?;
            let body = prefix.body_path(path.store());
            let Some(body_read) =
                Self::read_body(database, storage, &body, prefix.first, ring, member).await?
            else {
                // The pointer moved on and its writer deleted the body it
                // named: read the pointer again.
                seen = Some(pointer);
                continue;
            };
            if body_read.signed.complete() != &prefix.body {
                return Err(coven_sync_base::write_object::wrong_identity(&body));
            }
            return Ok(Some(Self {
                pointer,
                pointer_signed,
                pointer_header,
                pointer_prefix: prefix,
                body_signed: body_read.signed,
                header: body_read.header,
                announcements: body_read.announcements,
                copies: body_read.copies,
            }));
        }
        Err(coven_sync_base::write_object::wrong_identity(path))
    }

    /// The body at its own path: its clear key copies, its signed header and
    /// the announcements, each checked against the pointer's `first`.
    async fn read_body(
        database: &StoreDatabase,
        storage: &dyn Storage,
        path: &ObjectPath,
        pointer_first: coven_merge::Slot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<Body>, SyncError> {
        let response = match storage.stream_object(path, None).await {
            Ok(response) => response,
            Err(error) if error.failure() == StorageFailure::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let input = ObjectInput::receive_response(database, storage, path, response).await?;
        let mut raw = input.local_bytes().await?;
        let mut prefix = read_exact(&mut raw, FloorPrefixDecoder::HEADER_LENGTH, path)?;
        let mut decoder = checked(path, FloorPrefixDecoder::start(&prefix))?;
        let key_id = decoder.key;
        let first = decoder.first;
        if first != pointer_first {
            return Err(coven_sync_base::write_object::wrong_identity(path));
        }
        let mut copies = Vec::new();
        while decoder.remaining() > 0 {
            let mut bytes = read_exact(&mut raw, 12, path)?;
            let length = checked(path, decoder.copy_length(&bytes))?;
            bytes.extend(read_exact(&mut raw, length - bytes.len(), path)?);
            let original = checked(path, decoder.copy(&bytes))?;
            snapshot_object::open_routing(&original, path.store(), ring, member)?;
            copies.push(original);
            prefix.extend(bytes);
        }
        checked(path, decoder.finish())?;
        let sealed = raw
            .len()
            .checked_sub(prefix.len() as u64 + 64)
            .ok_or(coven_format::Error::Truncated)?;
        let length = checked(path, coven_format::sealed_stream::plaintext_length(sealed))?;
        let key = coven_sync_base::write_seal::derive(ring, &coven_merge::Audience::Store, key_id)?;
        let mut plain = SlotPlaintext::new(
            raw,
            prefix.len() as u64,
            length,
            Arc::from(path.as_str()),
            Arc::from(prefix),
            Arc::new(key),
            0,
        );
        let mut decoder = checked(
            path,
            FloorFrames::decode_header(&snapshot_object::frame(&mut plain, path)?, first),
        )?;
        let header = decoder.header().clone();
        let mut announcements = Vec::new();
        while plain.stream_position().map_err(SyncError::disk)? < plain.len() {
            if let Some(original) =
                checked(path, decoder.frame(&snapshot_object::frame(&mut plain, path)?))?
            {
                announcements.push(original);
            }
        }
        checked(path, decoder.finish())?;
        let signed = SignedDigest::read(input.local_bytes().await?, path)?;
        input.release().await?;
        Ok(Some(Body { signed, header, announcements, copies }))
    }

    /// Call after reconstructing history through `at`, including bootstrap
    /// snapshots when the caller did not yet know this signer's binding. The
    /// pointer and the body are each signed by a member of the store at the
    /// slot they name.
    pub fn authenticate(&self, history: &History) -> Result<(), SyncError> {
        let path = self.pointer_path();
        let (_, signer) = history
            .owner(self.pointer_header.author, self.pointer_header.at)
            .map_err(|cause| coven_sync_base::write_object::damaged(&path, cause))?;
        self.pointer_signed.verify(&path, &signer, None)?;
        let body = self.pointer_prefix.body_path(path.store());
        let (_, signer) = history
            .owner(self.header.author, self.header.at)
            .map_err(|cause| coven_sync_base::write_object::damaged(&body, cause))?;
        self.body_signed.verify(&body, &signer, Some(&self.pointer_prefix.body))?;
        Ok(())
    }

    /// The observed revision a conditional replacement names.
    pub fn object(&self) -> &StoredObject {
        &self.pointer
    }

    /// The writer and number of the body the pointer names.
    pub fn body(&self) -> (DeviceId, Slot) {
        (self.pointer_prefix.device, self.pointer_prefix.number)
    }

    /// The floor pointer's path.
    fn pointer_path(&self) -> ObjectPath {
        self.pointer.path.clone()
    }
}

/// A floor body as read: its signature and what it carries.
struct Body {
    signed: SignedDigest,
    header: FloorHeader,
    announcements: Vec<OriginalSlot>,
    copies: Vec<OriginalSlot>,
}
