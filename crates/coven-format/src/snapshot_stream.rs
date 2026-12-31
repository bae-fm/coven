//! Feed opened snapshot chunks to the frame decoder without retaining rows.

use crate::chunks::FrameDecoder;
use crate::error::Error;
use crate::sealed_snapshot::SnapshotObjectPrefix;
use crate::snapshot::{SnapshotDecoder, SnapshotHeader, SnapshotRecord, WriteSlots};
use std::borrow::Cow;

/// Incrementally reconstruct frames and check the snapshot's end marker.
/// A loader cuts each batch of opened bytes into frames with [`Self::cut`] and
/// decodes them in runs. A caller that reads the records one at a time calls
/// [`Self::next_record`] repeatedly on each opened chunk, updating the oracle
/// after each applied-write record before asking for the next record.
pub struct SnapshotChunkDecoder {
    prefix: SnapshotObjectPrefix,
    frames: FrameDecoder,
    snapshot: Option<SnapshotDecoder>,
}

/// The frames after the header that a batch of opened bytes completes.
pub struct SnapshotFrames<'a> {
    /// Each whole frame, in order.
    pub frames: Vec<Cow<'a, [u8]>>,
    /// Why the bytes after those frames start no frame.
    pub refused: Option<Error>,
}

impl SnapshotChunkDecoder {
    /// Supply the authenticated prefix, including the snapshot’s coverage.
    pub fn new(prefix: SnapshotObjectPrefix) -> Self {
        Self { prefix, frames: FrameDecoder::new(None), snapshot: None }
    }

    /// Header metadata becomes available as soon as its frame is complete.
    pub fn header(&self) -> Option<&SnapshotHeader> {
        self.snapshot.as_ref().map(SnapshotDecoder::header)
    }

    /// Consume bytes through the next complete record, or all available bytes
    /// if its frame is unfinished. `None` means this input has no further record.
    /// Discard the decoder after an error; commit staged rows only after `finish`.
    pub fn next_record<O: WriteSlots>(
        &mut self,
        bytes: &mut &[u8],
        oracle: &O,
    ) -> Result<Option<SnapshotRecord>, O::Error>
    where
        O::Error: From<Error>,
    {
        while let Some(frame) = self.frames.next(bytes)? {
            if let Some(snapshot) = &mut self.snapshot {
                if let Some(record) = snapshot.frame(&frame, oracle)? {
                    return Ok(Some(record));
                }
            } else {
                let snapshot = SnapshotDecoder::start(&frame, &self.prefix)?;
                self.snapshot = Some(snapshot);
            }
        }
        Ok(None)
    }

    /// Like [`Self::next_record`], before the store's historical signing keys
    /// are known: only original slots and last claims are decoded, and every
    /// other record is counted and passed over ([`SnapshotDecoder::history_frame`]).
    /// A loader still decodes every record.
    pub fn next_history(&mut self, bytes: &mut &[u8]) -> Result<Option<SnapshotRecord>, Error> {
        while let Some(frame) = self.frames.next(bytes)? {
            if let Some(snapshot) = &mut self.snapshot {
                if let Some(record) = snapshot.history_frame(&frame)? {
                    return Ok(Some(record));
                }
            } else {
                self.snapshot = Some(SnapshotDecoder::start(&frame, &self.prefix)?);
            }
        }
        Ok(None)
    }

    /// Cut `bytes` into the frames they complete, for a caller that decodes
    /// them in runs ([`SnapshotDecoder::run_after`]). The header is read here.
    /// Discard the decoder after an error, one in the answer included.
    pub fn cut<'a>(&mut self, mut bytes: &'a [u8]) -> Result<SnapshotFrames<'a>, Error> {
        let mut cut = SnapshotFrames { frames: Vec::new(), refused: None };
        loop {
            match self.frames.next(&mut bytes) {
                Ok(None) => return Ok(cut),
                Ok(Some(frame)) if self.snapshot.is_none() => {
                    self.snapshot = Some(SnapshotDecoder::start(&frame, &self.prefix)?);
                }
                Ok(Some(frame)) => cut.frames.push(frame),
                Err(refused) => {
                    cut.refused = Some(refused);
                    return Ok(cut);
                }
            }
        }
    }

    /// The decoder of the frames after the header, once the header is read.
    pub fn after_header(&mut self) -> Option<&mut SnapshotDecoder> {
        self.snapshot.as_mut()
    }

    /// Refuse EOF without the complete header, declared records and end marker.
    pub fn finish(&self) -> Result<(), Error> {
        self.frames.finish()?;
        self.snapshot.as_ref().ok_or(Error::Truncated)?.finish()
    }
}

#[cfg(test)]
#[path = "snapshot_stream_tests.rs"]
mod tests;
