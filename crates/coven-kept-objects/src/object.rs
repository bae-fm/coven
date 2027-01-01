//! One object of the storage folder, opened at its path.

use crate::description::{self, Description};
use crate::record::Form;
use crate::{KeptObjectError, ObjectRecord, RECORD_LEN};
use coven_format::chunks::CHUNK_SIZE;
use coven_format::file::{FileChunk, FileHeader, FILE_HEADER_LEN};
use coven_format::path::ObjectPath;
use coven_foundation::files::{FileReader, KeptFiles, LeasePlace, OriginalProblem, UserFile};

/// How many of an object's bytes one read takes in.
const READ_AHEAD: u64 = 1024 * 1024;

/// How many chunks of an original one read takes in.
const CHUNKS_TOGETHER: u64 = READ_AHEAD / CHUNK_SIZE as u64;

/// An object as its file had it when this was opened. The open file keeps its
/// revision also after a replacement or a deletion.
pub struct KeptObject {
    path: ObjectPath,
    record: ObjectRecord,
    /// The length of the encrypted object, in either form.
    size: u64,
    file: FileReader,
    content: Content,
}

/// What an object's file has after its record.
enum Content {
    Bytes,
    Described(Description),
}

/// A chunk of an original that a read checked, and how the check went.
pub(crate) struct CheckedChunk {
    pub(crate) index: u64,
    pub(crate) problem: Option<OriginalProblem>,
}

impl KeptObject {
    /// Open the object at `path`, or `None` when there is none.
    pub fn open(files: &KeptFiles<'_>, path: &ObjectPath) -> Result<Option<Self>, KeptObjectError> {
        let Some(file) = files.open(path.as_str())? else {
            return Ok(None);
        };
        let (record, form) = ObjectRecord::read(&file)?;
        let (size, content) = match form {
            Form::Bytes => (file.size() - RECORD_LEN, Content::Bytes),
            Form::Described => {
                let description = Description::read(&file)?;
                let size =
                    description.header.encrypted_size().map_err(KeptObjectError::malformed)?;
                (size, Content::Described(description))
            }
        };
        Ok(Some(Self { path: path.clone(), record, size, file, content }))
    }

    /// Its path.
    pub fn path(&self) -> &ObjectPath {
        &self.path
    }

    /// Its time, id and revision.
    pub fn record(&self) -> &ObjectRecord {
        &self.record
    }

    /// The length of the encrypted object.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The person's original that it is made from, as its staging recorded
    /// it, or `None` when the folder has its bytes.
    pub fn original(&self) -> Option<&UserFile> {
        match &self.content {
            Content::Bytes => None,
            Content::Described(description) => Some(&description.original),
        }
    }

    /// The stored bytes from `start` on, at most up to `end` and at least
    /// one, for an object whose file has them.
    pub(crate) fn stored_bytes(&self, start: u64, end: u64) -> Result<Vec<u8>, KeptObjectError> {
        let length = (end - start).min(READ_AHEAD);
        Ok(self.file.read_at(RECORD_LEN + start, length as usize)?)
    }

    /// The stored bytes of `chunk`, for an object whose file has them.
    pub(crate) fn stored_chunk(&self, chunk: &FileChunk) -> Result<Vec<u8>, KeptObjectError> {
        Ok(self.file.read_at(RECORD_LEN + chunk.offset, chunk.stored_length())?)
    }

    /// The description of an object that has one.
    fn description(&self) -> &Description {
        match &self.content {
            Content::Described(description) => description,
            Content::Bytes => unreachable!("only a described object has an original"),
        }
    }

    /// The header that the file's own bytes start with, or its description's.
    pub(crate) fn header(&self) -> Result<FileHeader, KeptObjectError> {
        match &self.content {
            Content::Described(description) => Ok(description.header),
            Content::Bytes if self.size < FILE_HEADER_LEN as u64 => {
                Err(KeptObjectError::malformed("it is shorter than a file's header"))
            }
            Content::Bytes => FileHeader::decode(&self.file.read_at(RECORD_LEN, FILE_HEADER_LEN)?)
                .map_err(KeptObjectError::Header),
        }
    }
}

/// Open the original of `object` in `place`, once its size and modification
/// time are those its staging recorded.
pub(crate) fn open_original(
    object: &KeptObject,
    place: LeasePlace,
) -> Result<FileReader, KeptObjectError> {
    object.description().open_original(place)
}

/// The plaintext of `chunk`, read once from the original of `object` and
/// checked against its hash. How that check went goes to `checked`.
pub(crate) fn checked_chunk(
    object: &KeptObject,
    original: &FileReader,
    chunk: &FileChunk,
    checked: &mut Vec<CheckedChunk>,
) -> Result<Vec<u8>, KeptObjectError> {
    let read = description::checked_chunk(object.description(), &object.file, original, chunk);
    let problem = read.as_ref().err().and_then(KeptObjectError::original_problem);
    // Another failure, such as of the description's own file, checked nothing.
    if problem.is_some() || read.is_ok() {
        checked.push(CheckedChunk { index: chunk.index, problem });
    }
    read
}

/// The bytes of `object` from `start` on, at most up to `end`, made from
/// `original`: as many whole chunks as one read takes in. Each chunk read
/// goes to `checked`. A chunk that fails ends the bytes before it, and
/// fails the read when it is the first.
pub(crate) fn encrypted_bytes(
    object: &KeptObject,
    original: &FileReader,
    start: u64,
    end: u64,
    checked: &mut Vec<CheckedChunk>,
) -> Result<Vec<u8>, KeptObjectError> {
    let description = object.description();
    let mut bytes = Vec::new();
    let mut position = start;
    if position < FILE_HEADER_LEN as u64 {
        let until = end.min(FILE_HEADER_LEN as u64);
        bytes.extend(&description.header.encode()[position as usize..until as usize]);
        position = until;
    }
    for _ in 0..CHUNKS_TOGETHER {
        if position >= end {
            break;
        }
        let chunk = description.header.chunk_at(position).map_err(KeptObjectError::malformed)?;
        let plain = match checked_chunk(object, original, &chunk, checked) {
            Ok(plain) => plain,
            // The next read starts at this chunk and says why.
            Err(_) if !bytes.is_empty() => break,
            Err(error) => return Err(error),
        };
        let sealed = description
            .header
            .seal_chunk(&description.key, object.path.as_str(), chunk.index, &plain)
            .map_err(KeptObjectError::malformed)?;
        let until = end.min(chunk.end());
        let within = |at: u64| (at - chunk.offset) as usize;
        bytes.extend(&sealed[within(position)..within(until)]);
        position = until;
    }
    Ok(bytes)
}

impl std::fmt::Debug for KeptObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptObject")
            .field("path", &self.path)
            .field("size", &self.size)
            .field("described", &self.original().is_some())
            .finish_non_exhaustive()
    }
}
