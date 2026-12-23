//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! The expected values are those of aws-smithy-checksums 0.65.0
//! (`src/lib.rs`). Changed for coven: one check for the five algorithms.

use super::*;

/// The bytes arrive in pieces, as a download's do.
fn it_matches_the_sdks_value(algorithm: ChecksumAlgorithm, expected: &str) {
    let mut hasher = ChecksumHasher::new(algorithm);
    for piece in b"test data".chunks(4) {
        hasher.update(piece);
    }
    assert_eq!(hex::encode(hasher.finish()), expected);
}

coven_foundation::test_cases! {
    test;
    it_matches_the_sdks_value;
    crc32(ChecksumAlgorithm::Crc32, "d308aeb2");
    crc32c(ChecksumAlgorithm::Crc32c, "3379b4ca");
    crc64nvme(ChecksumAlgorithm::Crc64Nvme, "aecaf3af9c98a855");
    sha1(ChecksumAlgorithm::Sha1, "f48dd853820860816c75d54d0f584dc863327a7c");
    sha256(ChecksumAlgorithm::Sha256, "916f0027a575074ce72a331777c3478d6513f786a591bd892da1a577bf2335f9");
}
