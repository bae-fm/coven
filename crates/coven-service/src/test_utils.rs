//! A storage service in memory: the records of a library, and a storage
//! supplier that answers as Backblaze does.

mod supplier;
pub use supplier::{Supplier, SupplierFault};

use crate::bucket::BucketSettings;
use crate::host::{BucketRequest, BucketResponse, Host, RecordChange, Region};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::IdSourceRef;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::task::Poll;
use std::time::SystemTime;
use uuid::Uuid;

/// The records of one library in memory, beside a [`Supplier`] that every
/// region uses.
pub struct MemoryHost {
    clock: ClockRef,
    ids: IdSourceRef,
    supplier: Arc<Supplier>,
    records: RefCell<BTreeMap<String, Vec<u8>>>,
    tidy_at: Cell<Option<SystemTime>>,
    failures: RefCell<Vec<String>>,
    held: Cell<bool>,
}

/// The supplier gave no answer.
#[derive(Debug, thiserror::Error)]
#[error("the connection to the supplier ended")]
pub struct NoAnswer;

impl MemoryHost {
    /// A library with no record yet.
    pub fn new(clock: ClockRef, ids: IdSourceRef, supplier: Arc<Supplier>) -> Self {
        Self {
            clock,
            ids,
            supplier,
            records: RefCell::default(),
            tidy_at: Cell::new(None),
            failures: RefCell::default(),
            held: Cell::new(false),
        }
    }

    /// The supplier.
    pub fn supplier(&self) -> &Supplier {
        &self.supplier
    }

    /// Keep the supplier's answers back, or let them through. A request that
    /// waits has reached the supplier. Nothing wakes its task: a test polls it.
    pub fn hold_answers(&self, held: bool) {
        self.held.set(held);
    }

    /// When the library asked to tidy.
    pub fn tidies_at(&self) -> Option<SystemTime> {
        self.tidy_at.get()
    }

    /// What failed since the last call.
    pub fn take_failures(&self) -> Vec<String> {
        self.failures.take()
    }

    /// The keys of the records.
    pub fn keys(&self) -> Vec<String> {
        self.records.borrow().keys().cloned().collect()
    }
}

impl Host for MemoryHost {
    type Error = NoAnswer;

    fn now(&self) -> SystemTime {
        self.clock.now()
    }

    fn new_id(&self) -> Uuid {
        self.ids.new_id()
    }

    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, NoAnswer> {
        Ok(self.records.borrow().get(key).cloned())
    }

    fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>, NoAnswer> {
        let records = self.records.borrow();
        let listed = records
            .range(prefix.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .filter(|(key, _)| after.is_none_or(|after| key.as_str() > after))
            .take(limit);
        Ok(listed.map(|(key, value)| (key.clone(), value.clone())).collect())
    }

    fn commit(&self, changes: Vec<RecordChange>) -> Result<(), NoAnswer> {
        let mut records = self.records.borrow_mut();
        for change in changes {
            match change {
                RecordChange::Put(key, value) => records.insert(key, value),
                RecordChange::Remove(key) => records.remove(&key),
            };
        }
        Ok(())
    }

    fn tidy_at(&self, time: SystemTime) -> Result<(), NoAnswer> {
        self.tidy_at.set(Some(time));
        Ok(())
    }

    fn bucket(&self, _region: Region) -> Option<&BucketSettings> {
        Some(self.supplier.settings())
    }

    async fn send(&self, request: BucketRequest) -> Result<BucketResponse, NoAnswer> {
        let BucketRequest { method, url, body } = request;
        let answer = self.supplier.answer(method, &url, &[], &body);
        std::future::poll_fn(|_| if self.held.get() { Poll::Pending } else { Poll::Ready(()) })
            .await;
        answer.ok_or(NoAnswer)
    }

    fn failed(&self, doing: &str, error: &dyn std::error::Error) {
        self.failures.borrow_mut().push(format!("{doing}: {error}"));
    }
}
