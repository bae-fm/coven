//! A range of an open file: a stream of it in bounded buffers, and what a
//! range must be.

use super::*;

/// A borrowed stream of bounded authenticated plaintext buffers.
pub struct FileRangeStream<'a, M: FilesMode = Writer> {
    file: &'a FileStream<M>,
    offset: u64,
    remaining: u64,
    empty: bool,
}
impl<'a, M: FilesMode> FileRangeStream<'a, M> {
    /// A stream of `len` bytes of `file` from `offset`, which `file` has.
    pub(super) fn new(file: &'a FileStream<M>, offset: u64, len: u64) -> Self {
        Self { file, offset, remaining: len, empty: len == 0 }
    }

    /// Yield the next buffer, or `None` after the exact requested range.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, FileReadError> {
        if self.empty {
            self.empty = false;
            self.file.read_at(self.offset, self.remaining).await?;
            self.remaining = 0;
            return Ok(None);
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        let length = self.remaining.min(REQUEST_BYTES - CHUNK_SIZE as u64);
        let bytes = self.file.read_at(self.offset, length).await?;
        self.offset += length;
        self.remaining -= length;
        Ok(Some(bytes))
    }
}

/// Refuse a range outside `file`.
pub(super) fn check_range(file: &FileRef, offset: u64, len: u64) -> Result<(), FileReadError> {
    if offset.checked_add(len).is_none_or(|end| end > file.size()) {
        return Err(FileReadError::RangeOutOfBounds {
            id: file.id().to_string(),
            offset,
            end: offset.saturating_add(len),
            size: file.size(),
        });
    }
    Ok(())
}
/// A range's length as this device's memory counts it.
#[expect(
    clippy::map_err_ignore,
    reason = "a size past the target integer is TooLarge, which names the field and size"
)]
pub(super) fn range_length(len: u64) -> Result<usize, DbError> {
    usize::try_from(len).map_err(|_| DbError::TooLarge {
        field: "file range",
        actual: len,
        maximum: usize::MAX as u64,
    })
}
