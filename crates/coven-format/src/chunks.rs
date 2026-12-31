//! Fixed-size plaintext chunks and bounded reconstruction of individual frames.

use crate::error::{require, Error, Rule};
use crate::{frame_length, FRAME_PREFIX_LEN};
use std::borrow::Cow;

/// Plaintext bytes in a full file, write-part or snapshot chunk.
pub const CHUNK_SIZE: usize = 64 * 1024;

/// How many chunks `length` plaintext bytes cut into; none when empty.
pub fn chunk_count(length: u64) -> u64 {
    length.div_ceil(CHUNK_SIZE as u64)
}

/// Where chunk `index` begins in the plaintext.
pub fn chunk_start(index: u64) -> u64 {
    index * CHUNK_SIZE as u64
}

/// The plaintext length of chunk `index` of `length` bytes: full, except a
/// shorter last chunk. The caller keeps `index` below the chunk count.
pub fn chunk_length(length: u64, index: u64) -> usize {
    (length - chunk_start(index)).min(CHUNK_SIZE as u64) as usize
}

/// Cut a sequence of bounded byte pieces into fixed-size chunks, retaining at most one frame
/// and one output chunk. Only the last chunk may be shorter than [`CHUNK_SIZE`].
pub struct PlaintextChunks<I> {
    frames: I,
    frame: Vec<u8>,
    offset: usize,
    ended: bool,
}

impl<I: Iterator<Item = Result<Vec<u8>, Error>>> PlaintextChunks<I> {
    /// The pieces come from a write, snapshot or slot encoder, in stream order.
    pub fn new(frames: I) -> Self {
        Self { frames, frame: Vec::new(), offset: 0, ended: false }
    }

    fn chunk(&mut self) -> Result<Vec<u8>, Error> {
        let mut chunk = Vec::new();
        chunk.try_reserve_exact(CHUNK_SIZE)?;
        while chunk.len() < CHUNK_SIZE {
            if self.offset == self.frame.len() {
                match self.frames.next() {
                    Some(frame) => {
                        self.frame = frame?;
                        self.offset = 0;
                    }
                    None => {
                        self.ended = true;
                        break;
                    }
                }
            }
            let count = (CHUNK_SIZE - chunk.len()).min(self.frame.len() - self.offset);
            chunk.extend_from_slice(&self.frame[self.offset..self.offset + count]);
            self.offset += count;
        }
        Ok(chunk)
    }
}

impl<I: Iterator<Item = Result<Vec<u8>, Error>>> Iterator for PlaintextChunks<I> {
    type Item = Result<Vec<u8>, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        match self.chunk() {
            Ok(chunk) if chunk.is_empty() => None,
            Ok(chunk) => Some(Ok(chunk)),
            Err(error) => {
                self.ended = true;
                Some(Err(error))
            }
        }
    }
}

/// Holds only one unfinished frame. A known remaining length lets the write
/// decoder refuse a frame that crosses its part's end before reserving memory.
pub struct FrameDecoder {
    bytes: Vec<u8>,
    remaining: Option<u64>,
}

impl FrameDecoder {
    /// Bound the complete stream when its length is known.
    pub fn new(remaining: Option<u64>) -> Self {
        Self { bytes: Vec::new(), remaining }
    }

    /// Consume bytes through one bounded frame, retaining an unfinished frame.
    /// A frame that `input` has whole is borrowed from it.
    pub fn next<'a>(&mut self, input: &mut &'a [u8]) -> Result<Option<Cow<'a, [u8]>>, Error> {
        if let Some(frame) = self.whole(input) {
            return Ok(Some(Cow::Borrowed(frame)));
        }
        loop {
            let target = if self.bytes.len() < FRAME_PREFIX_LEN {
                FRAME_PREFIX_LEN
            } else {
                frame_length(&self.bytes)?
            };
            if let Some(remaining) = self.remaining {
                require(
                    (target - self.bytes.len()) as u64 <= remaining,
                    "frame crosses stream end",
                    Rule::StreamLength,
                )?;
            }
            if self.bytes.len() == target {
                // A complete prefix may also be an empty frame.
                let length = frame_length(&self.bytes)?;
                if length == self.bytes.len() {
                    return Ok(Some(Cow::Owned(std::mem::take(&mut self.bytes))));
                }
                continue;
            }
            if input.is_empty() {
                return Ok(None);
            }
            let count = (target - self.bytes.len()).min(input.len());
            self.bytes.try_reserve_exact(count)?;
            self.bytes.extend_from_slice(&input[..count]);
            *input = &input[count..];
            if let Some(remaining) = &mut self.remaining {
                *remaining -= count as u64;
            }
        }
    }

    /// The next frame, when it starts and ends in `input`. `next` gathers the
    /// bytes of any other, and names what is wrong with a prefix.
    fn whole<'a>(&mut self, input: &mut &'a [u8]) -> Option<&'a [u8]> {
        if !self.bytes.is_empty() {
            return None;
        }
        let Ok(length) = frame_length(input) else { return None };
        if self.remaining.is_some_and(|remaining| length as u64 > remaining) {
            return None;
        }
        let (frame, rest) = input.split_at_checked(length)?;
        *input = rest;
        if let Some(remaining) = &mut self.remaining {
            *remaining -= length as u64;
        }
        Some(frame)
    }

    /// Reject an incomplete frame or a stream shorter than its declared length.
    pub fn finish(&self) -> Result<(), Error> {
        if self.bytes.is_empty() && self.remaining.is_none_or(|n| n == 0) {
            Ok(())
        } else {
            Err(Error::Truncated)
        }
    }
}

#[cfg(test)]
#[path = "chunks_tests.rs"]
mod tests;
