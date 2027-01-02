//! The rules of a storage service: a program that keeps coven stores for the
//! people who have them, and can read none of it (§20.11).
//!
//! The service decides what is at each path of a library, whom it lets in, and
//! how much the library stores. Small objects go through it. Large ones go
//! straight between a device and a storage supplier, by links that the service
//! signs. This crate has the rules and the protocol, and no I/O: a [`Host`]
//! keeps the records and reaches the supplier. `coven-storage` has the
//! device's side.

pub mod access;
mod amount;
mod bucket;
mod caller;
mod host;
mod library;
mod meter;
mod objects;
pub mod protocol;
mod records;
mod roster;
mod uploads;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

pub use bucket::BucketSettings;
pub use coven_crypto::{PermitKey, PermitKeys, SecretText, StoragePermit};
pub use coven_format::membership::MembershipChange;
pub use coven_foundation::id_source::StoreId;
pub use host::{BucketRequest, BucketResponse, Host, RecordChange, Region};
pub use library::{Library, ServiceSettings};
pub use uploads::{part_count, part_size, NotTidied};

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
