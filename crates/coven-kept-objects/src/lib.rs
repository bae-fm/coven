//! The objects in the storage folder of a computer that keeps a store
//! (§20.3, Appendix E.13). Each is a file at the object's path, in one of two
//! forms (format.md D10): the object's record and then its bytes, or the
//! record and then a description of the person's original, from which this
//! computer makes the bytes when a device asks.
//!
//! `KeptStorage` below gives a file its name in one step and answers with no
//! name that a power loss could undo. This crate decides what is in a file.
//! The storage provider and the computer's own file reads open objects
//! through it, and staging makes them with it.

mod description;
mod error;
mod findings;
mod making;
mod object;
mod objects;
mod plain;
mod record;

pub use error::KeptObjectError;
pub use findings::{OriginalProblemWatch, UnavailableObject};
pub use making::{make_objects, NewObject, NewObjectSource};
pub use object::KeptObject;
pub use objects::KeptObjects;
pub use plain::KeptFileReader;
pub use record::{ObjectRecord, RECORD_LEN};

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
