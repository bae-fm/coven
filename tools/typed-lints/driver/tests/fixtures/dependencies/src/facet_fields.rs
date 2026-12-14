// The facet rule of the policy of this folder: each line that holds a finding
// of `clippy::facet_keeps_more_than_its_owner` holds a `finding` comment.

use std::sync::{Arc, Mutex};

use crate::facets::Catalog;
use crate::Clock;

// A facet keeps nothing its owner does not: no other capability, no value of
// its own, no type that adds one, and no lock it holds by value.
pub struct Server {
    catalog: Arc<Catalog>,
    cache: Mutex<u8>,
}

pub struct Extra {
    catalog: Arc<Catalog>,
    hits: u64,
}

pub struct Status {
    catalog: Arc<Catalog>,
    clock: Clock,     // finding
    hits: u64,        // finding
    extra: Extra,     // finding
    cache: Mutex<u8>, // finding
}

impl Server {
    pub fn status(&self) -> Status {
        todo!()
    }
}
