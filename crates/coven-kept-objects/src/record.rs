//! What is in front of each object's bytes or description (format.md D10).

use crate::KeptObjectError;
use coven_format::value::StorageTime;
use coven_foundation::clock::ClockRef;
use coven_foundation::files::{FileReader, KeptFile, KeptStorage};
use uuid::Uuid;

/// The first eight bytes of an object's file: which form it has, and the
/// version of its layout.
const BYTES: [u8; 8] = *b"covenob\x01";
const DESCRIBED: [u8; 8] = *b"covenod\x01";

/// The length of the record: the kind, the publication time's seconds and
/// nanoseconds, the object's id and its revision.
pub const RECORD_LEN: u64 = 8 + 8 + 4 + 16 + 16;

/// What follows a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Form {
    /// The object's bytes.
    Bytes,
    /// The description of the original that the object is made from.
    Described,
}

/// What the folder says of an object, in front of its bytes or description,
/// so one step publishes both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRecord {
    /// This computer's time as the object was published or replaced.
    pub stored_at: StorageTime,
    /// The object's identity, which a replacement keeps.
    pub object: Uuid,
    /// New with each replacement.
    pub revision: Uuid,
}

impl ObjectRecord {
    /// The record of an object that is published now.
    pub(crate) fn now(
        clock: &ClockRef,
        object: Uuid,
        revision: Uuid,
    ) -> Result<Self, KeptObjectError> {
        let stored_at =
            StorageTime::from_system_time(clock.now()).map_err(KeptObjectError::Clock)?;
        Ok(Self { stored_at, object, revision })
    }

    /// Write the record in front of the object's bytes in `file`, with the
    /// time that `clock` reads now, and flush the file. It comes after the
    /// bytes, so that the time is the publication's and not the start of the
    /// work.
    pub fn write(
        storage: &KeptStorage,
        file: &KeptFile,
        clock: &ClockRef,
        object: Uuid,
        revision: Uuid,
    ) -> Result<Self, KeptObjectError> {
        let record = Self::now(clock, object, revision)?;
        storage.write_at(file, 0, &record.encode(Form::Bytes))?;
        storage.flush_file(file)?;
        Ok(record)
    }

    pub(crate) fn encode(&self, form: Form) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(RECORD_LEN as usize);
        bytes.extend(match form {
            Form::Bytes => BYTES,
            Form::Described => DESCRIBED,
        });
        bytes.extend(self.stored_at.seconds().to_be_bytes());
        bytes.extend(self.stored_at.nanos().to_be_bytes());
        bytes.extend(self.object.as_bytes());
        bytes.extend(self.revision.as_bytes());
        bytes
    }

    /// Read the record of `file`, with the form of what follows it. A file
    /// without a whole record is a failure, not an absent object.
    pub(crate) fn read(file: &FileReader) -> Result<(Self, Form), KeptObjectError> {
        if file.size() < RECORD_LEN {
            return Err(KeptObjectError::malformed("it is shorter than its record"));
        }
        let bytes = file.read_at(0, RECORD_LEN as usize)?;
        let mut kind = [0; 8];
        let mut seconds = [0; 8];
        let mut nanos = [0; 4];
        let mut object = [0; 16];
        let mut revision = [0; 16];
        let mut rest = &bytes[..];
        for field in [&mut kind[..], &mut seconds, &mut nanos, &mut object, &mut revision] {
            let (value, after) = rest.split_at(field.len());
            field.copy_from_slice(value);
            rest = after;
        }
        let form = match kind {
            BYTES => Form::Bytes,
            DESCRIBED => Form::Described,
            _ => return Err(KeptObjectError::malformed("it is of an unknown kind")),
        };
        let stored_at = StorageTime::new(u64::from_be_bytes(seconds), u32::from_be_bytes(nanos))
            .map_err(KeptObjectError::malformed)?;
        let record = Self {
            stored_at,
            object: Uuid::from_bytes(object),
            revision: Uuid::from_bytes(revision),
        };
        Ok((record, form))
    }
}
