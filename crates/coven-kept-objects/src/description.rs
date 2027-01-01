//! The description of a person's original, in place of the bytes of the
//! object that is made from it (§20.3, format.md D10).

use crate::{KeptObjectError, RECORD_LEN};
use coven_crypto::{ContentHash, ContentHasher, FileKey};
use coven_format::file::{FileChunk, FileHeader, FILE_HEADER_LEN};
use coven_foundation::files::{
    path_bytes, path_from_bytes, time_bytes, time_from_bytes, FileReader, LeasePlace,
    ObservationError, UserFile, UserOriginal, TIME_LEN,
};

const KEY_LEN: usize = 32;
const HASH_LEN: usize = 32;

/// The length of what every description has before its path: the object's
/// header, the file's key, the original's modification time and the length
/// of the path.
const FIXED_LEN: usize = FILE_HEADER_LEN + KEY_LEN + TIME_LEN + 4;

/// What makes an object's bytes from a person's original. The chunk hashes
/// stay in the file until a read needs them.
pub(crate) struct Description {
    pub(crate) header: FileHeader,
    pub(crate) key: FileKey,
    /// The original as its staging recorded it.
    pub(crate) original: UserFile,
    /// Where the first chunk's hash is in the description's file.
    hashes_at: u64,
}

impl Description {
    /// The description of `original`, whose chunks have the hashes `chunks`,
    /// for a file encrypted under `key`.
    pub(crate) fn encode(key: &FileKey, original: &UserFile, chunks: &[ContentHash]) -> Vec<u8> {
        let path = path_bytes(&original.path);
        let length = u32::try_from(path.len()).expect("a path is shorter than 4 GiB");
        let mut bytes = Vec::with_capacity(FIXED_LEN + path.len() + chunks.len() * HASH_LEN);
        bytes.extend(FileHeader::new(original.size).encode());
        bytes.extend(key.to_secret_bytes().as_bytes());
        bytes.extend(time_bytes(original.modified_at));
        bytes.extend(length.to_be_bytes());
        bytes.extend(path);
        for chunk in chunks {
            bytes.extend(chunk.as_bytes());
        }
        bytes
    }

    /// Read the description after the record of `file`, without its hashes.
    pub(crate) fn read(file: &FileReader) -> Result<Self, KeptObjectError> {
        let length = file.size() - RECORD_LEN;
        if length < FIXED_LEN as u64 {
            return Err(KeptObjectError::malformed("its description is cut"));
        }
        let fixed = file.read_at(RECORD_LEN, FIXED_LEN)?;
        let (header, rest) = fixed.split_at(FILE_HEADER_LEN);
        let (key, rest) = rest.split_at(KEY_LEN);
        let (modified, path_length) = rest.split_at(TIME_LEN);
        let header = FileHeader::decode(header).map_err(KeptObjectError::malformed)?;
        let modified_at = time_from_bytes(modified.try_into().expect("a time's length"))
            .ok_or_else(|| KeptObjectError::malformed("its original has no possible time"))?;
        let path_length = u32::from_be_bytes(path_length.try_into().expect("four bytes"));
        let hashes_at = RECORD_LEN + FIXED_LEN as u64 + u64::from(path_length);
        let end = header
            .chunk_count()
            .checked_mul(HASH_LEN as u64)
            .and_then(|hashes| hashes.checked_add(hashes_at));
        if end != Some(file.size()) {
            return Err(KeptObjectError::malformed("its description has another length"));
        }
        let path = file.read_at(RECORD_LEN + FIXED_LEN as u64, path_length as usize)?;
        let path = path_from_bytes(path).map_err(KeptObjectError::malformed)?;
        Ok(Self {
            header,
            key: FileKey::from_bytes(key.try_into().expect("a key's length")),
            original: UserFile { path, size: header.size(), modified_at },
            hashes_at,
        })
    }

    /// Open the original in `place`, once its size and modification time are
    /// those its staging recorded.
    pub(crate) fn open_original(&self, place: LeasePlace) -> Result<FileReader, KeptObjectError> {
        UserOriginal::at(self.original.path.clone())
            .open_reader(place, self.original.size, self.original.modified_at)
            .map_err(KeptObjectError::of_original)
    }
}

/// The plaintext of `chunk`, read once from `original` and checked against its
/// hash in `file`, the file of `description`. The caller encrypts these bytes
/// and reads none of them again: an edited original under the same key and
/// index would put two plaintexts under one key and nonce.
pub(crate) fn checked_chunk(
    description: &Description,
    file: &FileReader,
    original: &FileReader,
    chunk: &FileChunk,
) -> Result<Vec<u8>, KeptObjectError> {
    let hash_at = description.hashes_at + chunk.index * HASH_LEN as u64;
    let expected = file.read_at(hash_at, HASH_LEN)?;
    let plain = original
        .read_at(chunk.plaintext_start(), chunk.plaintext_length)
        .map_err(KeptObjectError::of_original)?;
    let mut hash = ContentHasher::new();
    hash.update(&plain);
    if hash.finish().as_bytes()[..] != expected[..] {
        let path = description.original.path.clone();
        return Err(KeptObjectError::of_original(ObservationError::Changed(path)));
    }
    Ok(plain)
}
