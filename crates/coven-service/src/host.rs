//! What the service's rules take from the program that runs them: a clock, ids,
//! the records of one library, and the way to the storage supplier.

use crate::bucket::BucketSettings;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::time::SystemTime;
use uuid::Uuid;

/// Where a library's large objects are. It is recorded when the library is
/// made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Region {
    /// The European Union.
    Europe,
    /// The United States.
    UnitedStates,
}

/// One change of a library's records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordChange {
    /// Put these bytes at the key.
    Put(String, Vec<u8>),
    /// Remove the key.
    Remove(String),
}

/// A request to a storage supplier. Its URL has its signature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketRequest {
    /// The HTTP method.
    pub method: &'static str,
    /// The signed URL.
    pub url: String,
    /// The body.
    pub body: Vec<u8>,
}

/// A storage supplier's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketResponse {
    /// The HTTP status.
    pub status: u16,
    /// The headers, by lowercase name.
    pub headers: Vec<(String, String)>,
    /// The body.
    pub body: Vec<u8>,
}

/// The program that runs the rules for one library. It runs them on one thread,
/// so a run of calls without an `await` between them is one step: no other
/// request of the library sees its middle.
pub trait Host {
    /// The records, or the way to the supplier, failed.
    type Error: std::error::Error + 'static;

    /// The time.
    fn now(&self) -> SystemTime;
    /// A new id.
    fn new_id(&self) -> Uuid;
    /// The bytes at `key`.
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, Self::Error>;
    /// At most `limit` records whose key starts with `prefix` and sorts after
    /// `after`, by key.
    fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>, Self::Error>;
    /// Make the changes together, so that they last before any answer that
    /// follows from them goes out.
    fn commit(&self, changes: Vec<RecordChange>) -> Result<(), Self::Error>;
    /// Run [`crate::Library::tidy`] at `time`, in place of the time asked for
    /// before.
    fn tidy_at(&self, time: SystemTime) -> Result<(), Self::Error>;
    /// The supplier's bucket for a region, where the service has one.
    fn bucket(&self, region: Region) -> Option<&BucketSettings>;
    /// Send a request to a supplier.
    fn send(
        &self,
        request: BucketRequest,
    ) -> impl Future<Output = Result<BucketResponse, Self::Error>>;
    /// Log that `doing` failed. The text names no person, address or path.
    fn failed(&self, doing: &str, error: &dyn std::error::Error);
}
