//! Making the objects of this computer's own files (§20.3): a description of
//! a person's original, and the encrypted object of coven's copy of app bytes.

use crate::description::Description;
use crate::record::Form;
use crate::{KeptObjectError, ObjectRecord, RECORD_LEN};
use coven_crypto::{ContentHash, ContentHasher, FileKey};
use coven_format::file::FileHeader;
use coven_format::path::ObjectPath;
use coven_foundation::clock::ClockRef;
use coven_foundation::files::{
    AtomicFile, FileReader, KeptFile, KeptStorage, ObservationError, Publication, UserFile,
};
use coven_foundation::id_source::IdSource;

/// How many objects are written together before one flush of the drive. Each
/// keeps its file open until then, and a process may open few.
const MADE_TOGETHER: usize = 32;

/// An object to make, at a path that nothing has yet and that is recorded for
/// removal (Appendix C.3).
pub struct NewObject {
    /// Its path.
    path: ObjectPath,
    /// The file's key, which makes this object's bytes and no other's.
    key: FileKey,
    /// The SHA-256 of each 64 KiB of the file, as its staging read them.
    chunks: Vec<ContentHash>,
    /// Where the file's bytes are.
    source: NewObjectSource,
}

impl NewObject {
    /// The object at `path` of the file in `source`, encrypted under `key`,
    /// each 64 KiB of which has its SHA-256 in `chunks`.
    pub fn new(
        path: ObjectPath,
        key: FileKey,
        chunks: Vec<ContentHash>,
        source: NewObjectSource,
    ) -> Self {
        Self { path, key, chunks, source }
    }
}

/// Where the bytes of a file to store are.
pub enum NewObjectSource {
    /// The person's original, which stays where it is: the object describes
    /// it. Making it reads no original.
    Original(UserFile),
    /// Coven's copy of app bytes, of this size, which the object replaces.
    Copy {
        /// The copy.
        file: AtomicFile,
        /// Its size.
        size: u64,
    },
}

/// Make each of `objects` in `storage`, durable when this returns. Returns
/// the paths of those whose copy is gone or fails its hashes, which have no
/// object: the other ones are made. Blocks.
pub fn make_objects(
    storage: &KeptStorage,
    clock: &ClockRef,
    ids: &dyn IdSource,
    objects: &[NewObject],
) -> Result<Vec<ObjectPath>, KeptObjectError> {
    let mut damaged = Vec::new();
    for together in objects.chunks(MADE_TOGETHER) {
        let mut files = Vec::with_capacity(together.len());
        let mut names = Vec::with_capacity(together.len());
        let made = together.iter().try_for_each(|object| {
            let name = ids.new_id().to_string();
            files.push(storage.with_files(|files| files.stage(&name))?);
            let file = files.last().expect("the file made now");
            if write(storage, clock, ids, file, object)? {
                names.push(object.path.as_str());
            } else {
                files.pop().expect("the file made now").discard()?;
                damaged.push(object.path.clone());
            }
            Ok::<_, KeptObjectError>(())
        });
        if let Err(error) = made.and_then(|()| Ok(storage.flush_files(&files)?)) {
            discard(files);
            return Err(error);
        }
        let published =
            storage.with_files(|folder| folder.publish_all_new(files.into_iter().zip(names)))?;
        if published.contains(&Publication::Occupied) {
            return Err(KeptObjectError::malformed("the id source gave an object's id twice"));
        }
    }
    Ok(damaged)
}

/// Delete files that get no name. One that stays goes with the next writer of
/// the folder.
fn discard(files: Vec<KeptFile>) {
    for file in files {
        if let Err(error) = file.discard() {
            tracing::warn!(%error, "kept a file that got no name");
        }
    }
}

/// Write `object` into `file`. False when its copy is gone or damaged.
fn write(
    storage: &KeptStorage,
    clock: &ClockRef,
    ids: &dyn IdSource,
    file: &KeptFile,
    object: &NewObject,
) -> Result<bool, KeptObjectError> {
    let form = match &object.source {
        NewObjectSource::Original(original) => {
            let description = Description::encode(&object.key, original, &object.chunks);
            storage.write_at(file, RECORD_LEN, &description)?;
            Form::Described
        }
        NewObjectSource::Copy { file: copy, size } => {
            let copy = match copy.open_reader() {
                Ok(copy) if copy.size() == *size => copy,
                Ok(_) | Err(ObservationError::Missing(_)) => return Ok(false),
                Err(error) => return Err(error.into()),
            };
            if !seal(storage, file, object, &copy)? {
                return Ok(false);
            }
            Form::Bytes
        }
    };
    let record = ObjectRecord::now(clock, ids.new_id(), ids.new_id())?;
    storage.write_at(file, 0, &record.encode(form))?;
    Ok(true)
}

/// Encrypt `copy` into `file`, each chunk once its bytes match their hash.
/// False when one doesn't.
fn seal(
    storage: &KeptStorage,
    file: &KeptFile,
    object: &NewObject,
    copy: &FileReader,
) -> Result<bool, KeptObjectError> {
    let header = FileHeader::new(copy.size());
    storage.write_at(file, RECORD_LEN, &header.encode())?;
    for index in 0..header.chunk_count() {
        let chunk = header.chunk(index).map_err(KeptObjectError::malformed)?;
        let plain = match copy.read_at(chunk.plaintext_start(), chunk.plaintext_length) {
            Ok(plain) => plain,
            Err(ObservationError::Changed(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let mut hash = ContentHasher::new();
        hash.update(&plain);
        if object.chunks.get(index as usize) != Some(&hash.finish()) {
            return Ok(false);
        }
        let sealed = header
            .seal_chunk(&object.key, object.path.as_str(), index, &plain)
            .map_err(KeptObjectError::malformed)?;
        storage.write_at(file, RECORD_LEN + chunk.offset, &sealed)?;
    }
    Ok(true)
}
