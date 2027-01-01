//! The plaintext of a stored file, for the reads of the computer that keeps
//! the store: from the person's original, or from the object in the folder.

use crate::object::{checked_chunk, CheckedChunk};
use crate::{KeptObject, KeptObjectError, KeptObjects};
use coven_crypto::FileKey;
use coven_format::chunks::CHUNK_SIZE;
use coven_format::file::{FileChunk, FileHeader};
use coven_foundation::files::{FileReader, LeasePlace};
use std::sync::Arc;

/// A stored file open for reads of its plaintext. It keeps its place of the
/// app's budget until it and its reads end.
#[derive(Clone)]
pub struct KeptFileReader(Arc<Open>);

struct Open {
    objects: KeptObjects,
    object: KeptObject,
    header: FileHeader,
    bytes: PlainBytes,
}

enum PlainBytes {
    /// The person's original, which keeps the place while it is open.
    Original(FileReader),
    /// The object's own bytes, under the file's key.
    Sealed { key: FileKey, _place: LeasePlace },
}

impl KeptFileReader {
    /// Open the file of `object` in `place`. Blocks.
    pub(crate) fn open(
        objects: KeptObjects,
        object: KeptObject,
        key: FileKey,
        place: LeasePlace,
    ) -> Result<Self, KeptObjectError> {
        let header = object.header()?;
        let bytes = match object.original() {
            Some(_) => PlainBytes::Original(objects.original(&object, place)?),
            None => PlainBytes::Sealed { key, _place: place },
        };
        Ok(Self(Arc::new(Open { objects, object, header, bytes })))
    }

    /// The file's plaintext size, as its header gives it.
    pub fn plaintext_size(&self) -> u64 {
        self.0.header.size()
    }

    /// The length of the encrypted object.
    pub fn object_size(&self) -> u64 {
        self.0.object.size()
    }

    /// Exactly `length` bytes of plaintext from `offset` on, each chunk of
    /// them checked. The caller asks for bytes within the file.
    pub async fn read_at(&self, offset: u64, length: usize) -> Result<Vec<u8>, KeptObjectError> {
        let file = self.0.clone();
        self.0.objects.run("read a stored file", move |_| file.plain(offset, length)).await
    }
}

impl Open {
    fn plain(&self, offset: u64, length: usize) -> Result<Vec<u8>, KeptObjectError> {
        let mut bytes = Vec::with_capacity(length);
        let end = offset + length as u64;
        let mut checked = Vec::new();
        let mut read = Ok(());
        while read.is_ok() && offset + (bytes.len() as u64) < end {
            let position = offset + bytes.len() as u64;
            read = self
                .header
                .chunk(position / CHUNK_SIZE as u64)
                .map_err(KeptObjectError::malformed)
                .and_then(|chunk| {
                    let plain = self.chunk(&chunk, &mut checked)?;
                    let start = (position - chunk.plaintext_start()) as usize;
                    let until = (end - chunk.plaintext_start()).min(plain.len() as u64) as usize;
                    bytes.extend(&plain[start..until]);
                    Ok(())
                });
        }
        if matches!(self.bytes, PlainBytes::Original(_)) {
            self.objects
                .found(&self.object, |findings| findings.checked_chunks(&self.object, checked))?;
        }
        read.map(|()| bytes)
    }

    fn chunk(
        &self,
        chunk: &FileChunk,
        checked: &mut Vec<CheckedChunk>,
    ) -> Result<Vec<u8>, KeptObjectError> {
        match &self.bytes {
            PlainBytes::Original(original) => checked_chunk(&self.object, original, chunk, checked),
            PlainBytes::Sealed { key, .. } => {
                let sealed = self.object.stored_chunk(chunk)?;
                self.header
                    .open_chunk(key, self.object.path().as_str(), chunk.index, &sealed)
                    .map_err(KeptObjectError::Damaged)
            }
        }
    }
}

impl std::fmt::Debug for KeptFileReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptFileReader").field("object", &self.0.object).finish_non_exhaustive()
    }
}
