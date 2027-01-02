//! What a device and a storage service say to each other (format.md D16): one
//! request in one HTTPS exchange, signed with the device's access pair.

use crate::access::KeeperStop;
use coven_crypto::{AccessKey, AccessKeys, AccessStatement, CodeStatement, Signature};
use coven_format::membership::MembershipChange;
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_format::value::StorageTime;
use coven_foundation::id_source::{DeviceId, StoreId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The largest object, in bytes, that goes through the service. A larger one
/// goes to the storage supplier in parts.
pub const SMALL_OBJECT_LIMIT: usize = 64 * 1024;

/// The longest message, in bytes, before an object's bytes.
pub const MESSAGE_LIMIT: usize = 64 * 1024;

/// The longest body of a request.
pub const REQUEST_LIMIT: usize = PROOF + MESSAGE_LENGTH + MESSAGE_LIMIT + SMALL_OBJECT_LIMIT;

/// The access key and the signature before a request's message.
const PROOF: usize = 32 + 64;

/// The message's length, before the message.
const MESSAGE_LENGTH: usize = 4;

/// One request, with who asks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    /// The Unix second at which the device sent it.
    pub time: u64,
    /// At most two statements of who asks, as a device gives a keeping
    /// computer.
    pub statements: Vec<AccessStatement>,
    /// The statement of the code by which the device joins.
    pub code: Option<CodeStatement>,
    /// What it asks.
    pub request: Request,
}

/// What a device asks. An object's bytes follow a message that sends one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    /// Make the library that `permit` names, which the device that asks
    /// founds.
    Make {
        /// The permit's text.
        permit: String,
    },
    /// Take a later permit. Whoever has one may ask, without a statement.
    Present {
        /// The permit's text.
        permit: String,
    },
    /// Tell the library's amount of storage and what is used.
    Amount,
    /// Create an object of at most [`SMALL_OBJECT_LIMIT`], whose bytes follow.
    Create {
        /// Its path.
        path: ObjectPath,
        /// What the device tells of it.
        note: ObjectNote,
    },
    /// Replace the object at `path` if its revision is still `revision`.
    Replace {
        /// Its path.
        path: ObjectPath,
        /// The revision that the device read.
        revision: Uuid,
    },
    /// Tell what is at a path.
    Status {
        /// The path.
        path: ObjectPath,
    },
    /// Read the object, or its bytes from the first offset up to the second.
    Read {
        /// Its path.
        path: ObjectPath,
        /// The two offsets.
        range: Option<(u64, u64)>,
    },
    /// List the objects under `prefix` whose path sorts after `after`.
    List {
        /// The prefix.
        prefix: ObjectPrefix,
        /// The last path of the listing so far.
        after: Option<ObjectPath>,
    },
    /// Delete the object at `path`. An absent one is deleted.
    Delete {
        /// Its path.
        path: ObjectPath,
    },
    /// Begin to send an object in parts.
    BeginUpload {
        /// The upload, whose id the device made.
        upload: Upload,
        /// What the device tells of the object.
        note: ObjectNote,
    },
    /// Tell which parts of the upload have arrived.
    ResumeUpload(Upload),
    /// Sign the link by which the device sends one part.
    SignPart {
        /// The upload.
        upload: Upload,
        /// The part, from 1.
        number: u32,
        /// The SHA-256 of its bytes.
        #[serde(with = "hex_digits")]
        sha256: [u8; 32],
    },
    /// Put the object at its path, now that each part has arrived.
    FinishUpload(Upload),
    /// Tell the ids of the unfinished uploads that `device` began.
    DeviceUploads {
        /// The device.
        device: DeviceId,
    },
    /// End an unfinished upload. An ended one is ended.
    EndUpload {
        /// The device that began it.
        device: DeviceId,
        /// Its id.
        id: Uuid,
    },
}

/// An upload of the device that asks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upload {
    /// The path of the object.
    pub path: ObjectPath,
    /// The upload's id, which the object keeps.
    pub id: Uuid,
    /// The object's size in bytes.
    pub size: u64,
}

/// What a device tells the service of an object, whose bytes the service can't
/// read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ObjectNote {
    /// Nothing besides its path.
    Plain,
    /// The file of a bound reference, which the device's writes wait for
    /// (§17.4).
    Bound,
    /// A slot whose entry changes who belongs to the store.
    Membership(MembershipChange),
}

/// What is at a path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceObject {
    /// The path.
    pub path: ObjectPath,
    /// The object's size in bytes.
    pub size: u64,
    /// When it came to the path, or was last replaced there.
    pub stored_at: StorageTime,
    /// The object's id.
    pub id: Uuid,
    /// Its revision, which each replacement changes.
    pub revision: Uuid,
}

/// The service's answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Reply {
    /// The device may not ask it, and the service did nothing.
    Refused(Refusal),
    /// The request failed.
    Failed(Failed),
    /// The request is done.
    Done,
    /// The library's storage.
    Amount(StorageAmount),
    /// The object that the request created.
    Created(ServiceObject),
    /// What is at the path.
    Status(Option<ServiceObject>),
    /// The bytes that were asked for follow.
    Reading(ServiceObject),
    /// The bytes of `range`, which begin where the ones that were asked for do,
    /// are at `url`. A GET with that range reads them until the link ends. The
    /// device asks again for what follows them.
    ReadAt {
        /// The object.
        object: ServiceObject,
        /// The link.
        url: String,
        /// The offsets of the first byte and of the one after the last.
        range: (u64, u64),
    },
    /// One page of a listing. `more` says that another follows.
    Listed {
        /// The objects, by path.
        objects: Vec<ServiceObject>,
        /// Whether another page follows.
        more: bool,
    },
    /// The upload's object is at its path, or these parts of it have arrived.
    Resumed(Progress),
    /// A PUT of the part, with its length and its SHA-256, goes to `url` until
    /// the link ends.
    SendPartTo {
        /// The link.
        url: String,
    },
    /// The ids of a device's unfinished uploads.
    Uploads(Vec<Uuid>),
}

/// How far an upload is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Progress {
    /// The object is at its path.
    Published,
    /// The numbers of the parts that arrived whole, in order.
    Parts(Vec<u32>),
}

/// Why the service doesn't serve a device, or not this request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Refusal {
    /// The request is no request of this protocol.
    Malformed,
    /// The signature is not the access key's for this service, this store and
    /// this request.
    NotProven,
    /// The device's clock is too far from the service's, which reads `now` in
    /// Unix seconds.
    ClockSkew {
        /// The service's time.
        now: u64,
    },
    /// The service keeps no such library.
    NoLibrary,
    /// The permit is not one that this service takes for the library.
    Permit(PermitRefusal),
    /// Another device founded the library.
    LibraryExists,
    /// The library's history stopped the device.
    Stopped(KeeperStop),
    /// The service has no admission of the device; `ended` says that its
    /// invite or pairing has ended.
    NotAdmitted {
        /// Whether the invite or the pairing ended.
        ended: bool,
    },
    /// The invite or the pairing of the code ended.
    InviteEnded,
    /// The request is not the device's to make.
    NotAllowed,
}

/// Why a service refuses a permit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PermitRefusal {
    /// Whoever runs the service didn't sign it.
    NotSigned,
    /// It names another library.
    AnotherLibrary,
    /// The library took a later one.
    Replaced,
}

/// Why a request that the device may make failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Failed {
    /// The path is occupied.
    AlreadyExists,
    /// The object has another revision.
    Conflict,
    /// The path is empty.
    NotFound,
    /// The range ends past the object.
    InvalidRange,
    /// The service has no such upload.
    SessionExpired,
    /// A part is missing, or the upload has no such part.
    InvalidPart,
    /// The library's storage has no room for the object.
    Full(StorageFull),
    /// The library asked too much of the service.
    Limited {
        /// What waits.
        limit: RateLimit,
        /// For how many seconds.
        seconds: u32,
    },
    /// The service or its storage supplier failed. The request can be done or
    /// not.
    Unavailable,
}

/// What a library asked too much of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RateLimit {
    /// Requests, of each kind.
    Requests,
    /// Bytes of signed downloads. Each other request goes on.
    Downloads,
}

/// Why a storage service has no room for an object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageFull {
    /// What is full.
    pub limit: StorageLimit,
    /// How many bytes it may have.
    pub amount: u64,
    /// How many bytes it has, with the uploads under way.
    pub used: u64,
}

/// What a storage service counts of a library.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageLimit {
    /// The library's amount of storage.
    Amount,
    /// The library's amount, which has ended: the library takes no new file.
    Ended,
    /// The files of bound references that a full or closed library still takes.
    BoundFiles,
    /// The objects by which devices sync.
    SyncObjects,
}

/// How much storage a library has, and what is used of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageAmount {
    /// The bytes it may store.
    pub amount: u64,
    /// The Unix second from which it takes no new file.
    pub ends_at: u64,
    /// The bytes it stores, with the uploads under way.
    pub used: u64,
}

/// Bytes that are no message of this protocol.
#[derive(Debug, thiserror::Error)]
pub enum MalformedMessage {
    /// The bytes end before the message does, or are more than a message has.
    #[error("a message of the storage service has another length")]
    Length,
    /// The access key is no key.
    #[error("the access key of a request to the storage service")]
    Key(#[source] coven_crypto::CryptoError),
    /// The message is no message of this protocol.
    #[error("reading a message of the storage service")]
    Json(#[from] serde_json::Error),
}

/// A request as it arrived: the key it shows, the signature, and what these
/// bytes say once the signature holds.
pub struct SignedRequest<'a> {
    access: AccessKey,
    signature: Signature,
    signed: &'a [u8],
}

impl<'a> SignedRequest<'a> {
    /// Read the proof of a request's body.
    pub fn read(body: &'a [u8]) -> Result<Self, MalformedMessage> {
        if body.len() > REQUEST_LIMIT {
            return Err(MalformedMessage::Length);
        }
        let (access, rest) = body.split_first_chunk::<32>().ok_or(MalformedMessage::Length)?;
        let (signature, signed) = rest.split_first_chunk::<64>().ok_or(MalformedMessage::Length)?;
        let access = AccessKey::from_bytes(*access).map_err(MalformedMessage::Key)?;
        Ok(Self { access, signature: Signature::from_bytes(*signature), signed })
    }

    /// The access key that the request shows.
    pub fn access(&self) -> &AccessKey {
        &self.access
    }

    /// Check the signature for `store` at the service with this address.
    pub fn verify(&self, address: &str, store: StoreId) -> Result<(), coven_crypto::CryptoError> {
        self.access.verify_request(address, store, self.signed, &self.signature)
    }

    /// The message, and the object's bytes after it.
    pub fn message(&self) -> Result<(Message, &'a [u8]), MalformedMessage> {
        read_framed(self.signed)
    }
}

/// The body of the request `message`, with an object's bytes, to the service at
/// `address` about `store`.
pub fn signed_request(
    keys: &AccessKeys,
    address: &str,
    store: StoreId,
    message: &Message,
    bytes: &[u8],
) -> Result<Vec<u8>, serde_json::Error> {
    let signed = framed(message, bytes)?;
    let mut body = Vec::with_capacity(PROOF + signed.len());
    body.extend_from_slice(keys.public().as_bytes());
    body.extend_from_slice(keys.sign_request(address, store, &signed).as_bytes());
    body.extend_from_slice(&signed);
    Ok(body)
}

/// The body of an answer: `reply`, then an object's bytes.
pub fn answer_body(reply: &Reply, bytes: &[u8]) -> Result<Vec<u8>, serde_json::Error> {
    framed(reply, bytes)
}

/// Read an answer's body: the reply, and the object's bytes after it.
pub fn read_answer(body: &[u8]) -> Result<(Reply, &[u8]), MalformedMessage> {
    read_framed(body)
}

fn framed<T: Serialize>(message: &T, bytes: &[u8]) -> Result<Vec<u8>, serde_json::Error> {
    let message = serde_json::to_vec(message)?;
    let mut framed = Vec::with_capacity(MESSAGE_LENGTH + message.len() + bytes.len());
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(&message);
    framed.extend_from_slice(bytes);
    Ok(framed)
}

fn read_framed<T: for<'de> Deserialize<'de>>(
    framed: &[u8],
) -> Result<(T, &[u8]), MalformedMessage> {
    let (length, rest) =
        framed.split_first_chunk::<MESSAGE_LENGTH>().ok_or(MalformedMessage::Length)?;
    let length = u32::from_be_bytes(*length) as usize;
    let (message, bytes) = rest.split_at_checked(length).ok_or(MalformedMessage::Length)?;
    Ok((serde_json::from_slice(message)?, bytes))
}

/// A SHA-256 as its hexadecimal digits.
mod hex_digits {
    pub(super) fn serialize<S: serde::Serializer>(
        sum: &[u8; 32],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex::encode(sum))
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<[u8; 32], D::Error> {
        let digits = <String as serde::Deserialize>::deserialize(deserializer)?;
        let mut sum = [0; 32];
        hex::decode_to_slice(digits, &mut sum).map_err(serde::de::Error::custom)?;
        Ok(sum)
    }
}

#[cfg(test)]
#[path = "protocol_tests.rs"]
mod tests;
