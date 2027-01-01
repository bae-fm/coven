//! Objects of a person's originals, for tests of this crate and of those that
//! serve them.

use crate::{make_objects, NewObject, NewObjectSource};
use coven_crypto::{ContentHash, ContentHasher, FileKey};
use coven_format::chunks::CHUNK_SIZE;
use coven_format::file::FileHeader;
use coven_format::path::ObjectPath;
use coven_foundation::clock::{ClockRef, SystemClock};
use coven_foundation::files::{KeptStorage, UserFile};
use coven_foundation::id_source::UuidIds;
use std::path::Path;
use std::sync::Arc;

const KEY: [u8; 32] = [9; 32];

/// Write a person's file at `path` with `bytes`, and give its facts.
pub fn original(path: &Path, bytes: &[u8]) -> UserFile {
    std::fs::write(path, bytes).unwrap();
    let metadata = std::fs::metadata(path).unwrap();
    UserFile {
        path: path.to_path_buf(),
        size: metadata.len(),
        modified_at: metadata.modified().unwrap(),
    }
}

/// Write `bytes` over an original, and give it its recorded time back.
pub fn edit_keeping_time(original: &UserFile, bytes: &[u8]) {
    std::fs::write(&original.path, bytes).unwrap();
    let file = std::fs::File::options().write(true).open(&original.path).unwrap();
    file.set_modified(original.modified_at).unwrap();
}

/// Make the object at `path` of `original`, whose staging read `bytes`.
pub fn describe(storage: &KeptStorage, path: &ObjectPath, original: &UserFile, bytes: &[u8]) {
    let source = NewObjectSource::Original(original.clone());
    let object = NewObject::new(path.clone(), key(), chunk_hashes(bytes), source);
    assert!(make_objects(storage, &clock(), &UuidIds, &[object]).unwrap().is_empty());
}

/// The system's clock.
pub fn clock() -> ClockRef {
    Arc::new(SystemClock)
}

/// The key of each file that these make.
pub fn key() -> FileKey {
    FileKey::from_bytes(KEY)
}

/// What staging `bytes` records of each chunk.
pub fn chunk_hashes(bytes: &[u8]) -> Vec<ContentHash> {
    bytes
        .chunks(CHUNK_SIZE)
        .map(|chunk| {
            let mut hash = ContentHasher::new();
            hash.update(chunk);
            hash.finish()
        })
        .collect()
}

/// The object at `path` of a file with `bytes`, as format.md D12 lays it out.
/// The tests of `coven-sync-files` compare a described object with the one that
/// an upload stored.
pub fn sealed(path: &ObjectPath, bytes: &[u8]) -> Vec<u8> {
    let header = FileHeader::new(bytes.len() as u64);
    let mut object = header.encode().to_vec();
    for (index, chunk) in bytes.chunks(CHUNK_SIZE).enumerate() {
        object.extend(header.seal_chunk(&key(), path.as_str(), index as u64, chunk).unwrap());
    }
    object
}
