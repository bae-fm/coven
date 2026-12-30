//! Signed snapshot prefixes, and their bodies read once in one stream.

use crate::{
    history::{History, KeyCopy},
    slot_object::{read_exact, SignedDigest},
};
use coven_crypto::{MemberIdentity, Signature, StoreKeyring, SIGNATURE_LEN};
use coven_database::StoreDatabase;
use coven_format::{
    admin::SnapshotFileId,
    floor::OriginalSlot,
    path::ObjectPath,
    sealed_key::KeyCopyPrefix,
    sealed_slot::{BoxPlace, SlotObjectPrefix},
    sealed_snapshot::SnapshotObjectPrefix,
    sequence::{Purpose, SnapshotAnnouncement, SnapshotFile},
};
use coven_foundation::id_source::KeyId;
use coven_merge::Audience;
use coven_storage::{ByteRange, Storage};
use coven_sync_base::{
    object_input::ObjectInput,
    write_object::{checked, damaged},
    Refusal, SyncError,
};
use std::{
    collections::BTreeSet,
    io::{Read, Seek},
    sync::Arc,
};

#[path = "snapshot_body.rs"]
mod body;
pub use body::{BodyFailure, BodyProgress, SnapshotBody};

/// A snapshot object whose prefix has been read.
pub struct SnapshotObject {
    input: ObjectInput,
    prefix: SnapshotObjectPrefix,
    signature: Signature,
    prefix_bytes: Vec<u8>,
    /// The object's first bytes, from its start, that reading the prefix
    /// moved and the body goes on from: on a provider whose ranged read
    /// moves whole parts, the first part; otherwise none (§16.2).
    head: Vec<u8>,
}

/// The path of the snapshot `id` in `store`.
pub fn path(
    store: coven_foundation::id_source::StoreId,
    id: &SnapshotFileId,
) -> Result<ObjectPath, SyncError> {
    Ok(ObjectPath::snapshot(
        store,
        id.audience.clone(),
        id.device,
        std::num::NonZeroU64::new(id.number).ok_or(coven_database::DbError::DamagedDatabase)?,
    ))
}

impl SnapshotObject {
    /// The object's decoded prefix.
    pub fn prefix(&self) -> &SnapshotObjectPrefix {
        &self.prefix
    }
    /// The sealed object's size in storage.
    pub fn size(&self) -> u64 {
        self.input.object().size
    }
    /// The object's path.
    pub fn path(&self) -> &ObjectPath {
        &self.input.object().path
    }
    /// Keep `files` as this object's file evidence.
    pub async fn keep_files(&self, files: coven_database::FileEvidence) -> Result<(), SyncError> {
        self.input.keep_files(files).await
    }
    /// Release the retained prefix bytes for eviction; checked file
    /// evidence stays (§17.10).
    pub async fn release(&self) -> Result<(), SyncError> {
        self.input.clone().release().await
    }
    /// Read at most two bounded prefix ranges. The remaining body is streamed
    /// only when its rows or settlement evidence are needed. On a provider
    /// whose ranged read moves whole parts, the prefix comes instead with
    /// the object's first part, read once in one stream that stops at its
    /// end and kept for the body to go on from (§16.2, Appendix E.1).
    pub async fn read_prefix(
        database: &StoreDatabase,
        storage: &dyn Storage,
        path: &ObjectPath,
    ) -> Result<Self, SyncError> {
        let (input, head) = match ObjectInput::retained(database, path).await? {
            Some(input) => (input, Vec::new()),
            None => match storage.read_part_size() {
                Some(part) => {
                    let mut stream = storage.stream_object(path, None).await?;
                    let metadata = stream.metadata().clone();
                    let head = first_bytes(&mut stream, metadata.size.min(part.get())).await?;
                    drop(stream);
                    let kept = head.len().min(SnapshotObjectPrefix::MAX_SIGNED_PREFIX);
                    let response =
                        coven_storage::ObjectRead { metadata, bytes: head[..kept].to_vec() };
                    (
                        ObjectInput::receive_prefix(database, path, response, kept as u64).await?,
                        head,
                    )
                }
                None => {
                    let response = storage.read_object(path, Some(ByteRange::new(0, 64)?)).await?;
                    (ObjectInput::receive_prefix(database, path, response, 64).await?, Vec::new())
                }
            },
        };
        let decoded = async {
            let bytes = input
                .prefix(
                    storage,
                    SnapshotObjectPrefix::MAX_SIGNED_PREFIX,
                    SnapshotObjectPrefix::signed_length,
                )
                .await?;
            let (prefix, signature) = checked(path, SnapshotObjectPrefix::decode_signed(&bytes))?;
            Ok((prefix, signature, bytes[..bytes.len() - SIGNATURE_LEN].to_vec()))
        }
        .await;
        match decoded {
            Ok((prefix, signature, prefix_bytes)) => {
                Ok(Self { input, prefix, signature, prefix_bytes, head })
            }
            Err(refused) => Err(confirm_prefix(&input, storage, refused).await),
        }
    }

    /// The object is what `announcement` says of its file `file`: its size, and
    /// in its prefix the audience, the slots and the key. A preparation's file
    /// has its purpose; what an ordinary snapshot's file was written for is
    /// checked with its signature. A kept prefix that differs is refused only
    /// once a second read agrees.
    pub async fn check_announced(
        &self,
        storage: &dyn Storage,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
    ) -> Result<(), SyncError> {
        let prefix = &self.prefix;
        let prepared = announcement.prepared().is_some();
        if self.size() != file.size
            || prefix.audience != announcement.audience
            || (prefix.after, prefix.through, prefix.key) != (file.after, file.through, file.key)
            || (prepared && prefix.purpose != announcement.purpose())
        {
            let refused = coven_sync_base::write_object::wrong_identity(&self.input.object().path);
            return Err(confirm_prefix(&self.input, storage, refused).await);
        }
        Ok(())
    }

    /// Check that the writer belonged to the audience by `history`, and the
    /// prefix's signature.
    pub(crate) fn verify_prefix(
        &self,
        history: &History,
        id: &SnapshotFileId,
    ) -> Result<(), SyncError> {
        let path = &self.input.object().path;
        let (author, signer) =
            history.owner(id.device, self.prefix.through).map_err(|cause| damaged(path, cause))?;
        if !history.belonged(&id.audience, &author, self.prefix.through) {
            return Err(damaged(path, Refusal::NotAuthorized));
        }
        signer
            .verify_prefix(path.as_str(), &self.prefix_bytes, &self.signature)
            .map_err(|error| damaged(path, Refusal::Signature { cause: Some(Arc::new(error)) }))?;
        Ok(())
    }

    /// Check the signatures of the body and the prefix by the writer that
    /// `history` gives (§16.2, D9). `body` is a [`SnapshotBody::digest`],
    /// which the body's read already checked against the announcement's. An
    /// ordinary snapshot names no file written for a raise or a reset but the
    /// one that the audience's last raise or reset loaded: another has rows
    /// that the shared state never had.
    pub fn authenticate(
        &self,
        history: &History,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        body: &SignedDigest,
    ) -> Result<(), SyncError> {
        let path = &self.input.object().path;
        let id = announcement.id(file);
        let (_, signer) =
            history.owner(id.device, self.prefix.through).map_err(|cause| damaged(path, cause))?;
        body.verify(path, &signer, None)?;
        self.verify_prefix(history, &id)?;
        let loaded = || {
            history
                .last_boundary(&announcement.audience, announcement.covers)
                .is_some_and(|boundary| *boundary.snapshot() == id)
        };
        if announcement.prepared().is_none()
            && self.prefix.purpose != Purpose::Ordinary
            && !loaded()
        {
            return Err(coven_sync_base::write_object::wrong_identity(path));
        }
        Ok(())
    }
}

/// The first `length` bytes `stream` delivers.
async fn first_bytes(
    stream: &mut coven_storage::ObjectStream<'_>,
    length: u64,
) -> Result<Vec<u8>, SyncError> {
    let mut bytes = vec![0; length as usize];
    let mut filled = 0;
    while filled < bytes.len() {
        match stream.read(&mut bytes[filled..]).await? {
            0 => {
                return Err(coven_storage::StorageFailure::Protocol
                    .with_source("stream ended before the object")
                    .into())
            }
            read => filled += read,
        }
    }
    Ok(bytes)
}

/// A refusal judges the stored snapshot, not one read of it, and nothing
/// checks a prefix's transfer until the whole object's digest is known: a
/// kept prefix a check refused is read again, and the refusal stands only
/// when the fresh prefix is the kept one. A different one is dropped, and
/// the read fails with `Corrupted` (§19.1).
async fn confirm_prefix(
    input: &ObjectInput,
    storage: &dyn Storage,
    refused: SyncError,
) -> SyncError {
    if !matches!(refused, SyncError::Damaged(_)) {
        return refused;
    }
    match input.kept_ranges_stored(storage).await {
        Ok(true) => refused,
        Ok(false) => match input.clone().discard().await {
            Ok(()) => coven_sync_base::object_input::corrupted(&input.object().path),
            Err(error) => error,
        },
        Err(error) => error,
    }
}

/// The next frame of `input`, its length prefix included.
pub fn frame(input: &mut (impl Read + Seek), path: &ObjectPath) -> Result<Vec<u8>, SyncError> {
    let mut bytes = read_exact(input, coven_format::FRAME_PREFIX_LEN, path)?;
    let length = checked(path, coven_format::frame_length(&bytes))?;
    bytes.extend(read_exact(input, length - bytes.len(), path)?);
    Ok(bytes)
}

/// A store or circle key opened from a copy routed to this member.
#[derive(Clone)]
pub enum RoutedKey {
    /// A store key.
    Store(coven_crypto::StoreKey),
    /// A circle key.
    Circle(coven_crypto::CircleKey),
}

impl RoutedKey {
    /// Open the key `saved`'s box holds for `member`. A box sealed to a pair
    /// this member holds that doesn't open at its slot's path and place is
    /// that slot's damage, not a local failure.
    pub(crate) fn open(saved: &KeyCopy, member: &MemberIdentity) -> Result<Self, SyncError> {
        let (copy, path) = (&saved.copy, &saved.path);
        let opened = if saved.place == BoxPlace::Own {
            // The member's own circle box binds the store and its routing,
            // not the slot (D11).
            copy.open_own_circle_key(member, path.store()).map(Self::Circle)
        } else {
            let context = SlotObjectPrefix::copy_context(
                saved.format,
                saved.key,
                saved.place,
                &copy.routing,
            )?;
            match copy.routing.audience {
                coven_merge::Audience::Store => {
                    copy.open_store_key(member, path.as_str(), &context).map(Self::Store)
                }
                coven_merge::Audience::Circle(_) => {
                    copy.open_circle_key(member, path.as_str(), &context).map(Self::Circle)
                }
            }
        };
        opened.map_err(|error| damaged(path, Refusal::Decryption { cause: Some(Arc::new(error)) }))
    }

    /// Check the key against the hash its introduction committed to.
    pub fn check_hash(&self, hash: &[u8; 32]) -> Result<(), coven_crypto::MaterialError> {
        match self {
            Self::Store(key) => key.check_hash(hash),
            Self::Circle(key) => key.check_hash(hash),
        }
    }

    /// Add the key to `ring`.
    pub fn insert(self, ring: &mut StoreKeyring) -> Result<(), SyncError> {
        match self {
            Self::Store(key) => ring.insert_store_key(key)?,
            Self::Circle(key) => ring.insert_circle_key(key)?,
        }
        Ok(())
    }
}

/// What copies' routing, which is read without any key, says of a member
/// (§13.1).
#[derive(Clone, Default)]
pub struct Naming {
    /// The store keys a copy names the member for, with whichever pair.
    pub store_keys: BTreeSet<KeyId>,
    /// Whether a copy names the member but a pair it doesn't hold, one bound
    /// before or after its own (§12.3).
    pub other_pair: bool,
}

impl Naming {
    /// Note what the copy routed by `routing` says of `member`.
    pub fn note(&mut self, routing: &KeyCopyPrefix, member: &MemberIdentity) {
        if routing.member != member.member() {
            return;
        }
        if routing.audience == Audience::Store {
            self.store_keys.insert(routing.key);
        }
        self.other_pair |= !routing.held_by(member);
    }

    /// Add what other copies say of the same member.
    pub fn add(&mut self, other: Self) {
        self.store_keys.extend(other.store_keys);
        self.other_pair |= other.other_pair;
    }
}

/// What a slot's boxes route to a member.
pub struct Routed {
    /// The keys the boxes sealed to a pair the member holds open.
    pub keys: Vec<RoutedKey>,
    /// What the boxes' routing says of the member.
    pub naming: Naming,
}

/// What `original`'s boxes route to this member. Bootstrap may open a box
/// before knowing its signer's history. The keys are tentative until the
/// original slots and enclosing object authenticate.
pub fn routed(
    original: &OriginalSlot,
    store: coven_foundation::id_source::StoreId,
    member: &MemberIdentity,
) -> Result<Routed, SyncError> {
    let path = original.path(store);
    let object = checked(&path, coven_format::sealed_slot::BoundedSlot::decode(&original.object))?;
    let mut routed = Routed { keys: Vec::new(), naming: Naming::default() };
    for saved in KeyCopy::all(&path, &object.prefix) {
        routed.naming.note(saved.route(), member);
        if saved.route().held_by(member) {
            routed.keys.push(RoutedKey::open(&saved, member)?);
        }
    }
    Ok(routed)
}

/// Add to `ring` the keys `original` routes to `member`.
pub fn open_routing(
    original: &OriginalSlot,
    store: coven_foundation::id_source::StoreId,
    ring: &mut StoreKeyring,
    member: &MemberIdentity,
) -> Result<(), SyncError> {
    routed(original, store, member)?.keys.into_iter().try_for_each(|key| key.insert(ring))
}
