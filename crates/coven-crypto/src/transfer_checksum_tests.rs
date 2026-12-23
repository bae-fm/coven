//! Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//! SPDX-License-Identifier: Apache-2.0
//!
//! The expected values are those of aws-smithy-checksums 0.65.0
//! (`src/lib.rs`). Changed for coven: one test over a table.

use super::*;

#[test]
fn each_checksum_matches_the_sdks_value_however_its_bytes_arrive() {
    let data = "test data";
    for (algorithm, expected) in [
        (ChecksumAlgorithm::Crc32, "d308aeb2"),
        (ChecksumAlgorithm::Crc32c, "3379b4ca"),
        (ChecksumAlgorithm::Crc64Nvme, "aecaf3af9c98a855"),
        (ChecksumAlgorithm::Sha1, "f48dd853820860816c75d54d0f584dc863327a7c"),
        (
            ChecksumAlgorithm::Sha256,
            "916f0027a575074ce72a331777c3478d6513f786a591bd892da1a577bf2335f9",
        ),
    ] {
        for split in 0..=data.len() {
            let mut hasher = ChecksumHasher::new(algorithm);
            hasher.update(&data.as_bytes()[..split]);
            hasher.update(&data.as_bytes()[split..]);
            assert_eq!(hex::encode(hasher.finish()), expected, "{algorithm:?} split at {split}");
        }
    }
}
