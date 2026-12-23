//! The checksums S3 states with a download, which show whether the bytes
//! arrived as they were stored. They keep no secret and prove no author: an
//! object's own seal does that (Appendix D).
//!
//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! Adapted from aws-smithy-checksums 0.65.0 (`src/lib.rs`). Changed for coven:
//! one hasher for the five algorithms, without HTTP headers or trailers.

use sha2::Digest as _;

/// An algorithm S3 states a checksum in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumAlgorithm {
    /// CRC-64/NVME.
    Crc64Nvme,
    /// CRC-32C (Castagnoli).
    Crc32c,
    /// CRC-32 (ISO-HDLC).
    Crc32,
    /// SHA-1.
    Sha1,
    /// SHA-256.
    Sha256,
}

/// A checksum being computed over a download as it arrives.
pub struct ChecksumHasher(State);

enum State {
    Crc64(crc_fast::Digest),
    Crc32(crc_fast::Digest),
    Sha1(sha1::Sha1),
    Sha256(sha2::Sha256),
}

impl ChecksumHasher {
    /// A checksum of no bytes yet.
    pub fn new(algorithm: ChecksumAlgorithm) -> Self {
        use crc_fast::{CrcAlgorithm, Digest};
        Self(match algorithm {
            ChecksumAlgorithm::Crc64Nvme => State::Crc64(Digest::new(CrcAlgorithm::Crc64Nvme)),
            ChecksumAlgorithm::Crc32c => State::Crc32(Digest::new(CrcAlgorithm::Crc32Iscsi)),
            ChecksumAlgorithm::Crc32 => State::Crc32(Digest::new(CrcAlgorithm::Crc32IsoHdlc)),
            ChecksumAlgorithm::Sha1 => State::Sha1(sha1::Sha1::new()),
            ChecksumAlgorithm::Sha256 => State::Sha256(sha2::Sha256::new()),
        })
    }

    /// Add the next bytes.
    pub fn update(&mut self, bytes: &[u8]) {
        match &mut self.0 {
            State::Crc64(crc) | State::Crc32(crc) => crc.update(bytes),
            State::Sha1(sha) => sha.update(bytes),
            State::Sha256(sha) => sha.update(bytes),
        }
    }

    /// The checksum of every byte added, a CRC's in big-endian order.
    pub fn finish(self) -> Vec<u8> {
        match self.0 {
            State::Crc64(crc) => crc.finalize().to_be_bytes().to_vec(),
            // A 32-bit CRC is the low half of what the library returns.
            State::Crc32(crc) => crc.finalize().to_be_bytes()[4..].to_vec(),
            State::Sha1(sha) => sha.finalize().to_vec(),
            State::Sha256(sha) => sha.finalize().to_vec(),
        }
    }
}

#[cfg(test)]
#[path = "transfer_checksum_tests.rs"]
mod tests;
