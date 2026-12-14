// The facet rule of the policy of this folder: each line that holds a finding
// of `clippy::facet_keeps_more_than_its_owner` holds a `finding` comment.

use std::marker::PhantomData;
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
    packed: Packed,   // finding
}

// A union groups nothing for a facet, though each field of it is one the
// owner keeps.
#[derive(Clone, Copy)]
pub union Packed {
    catalog: &'static Catalog,
}

impl Server {
    pub fn status(&self) -> Status {
        todo!()
    }
}

// A field whose type the bounds of the owner or the facet give is that type.
pub trait Timed {
    type Timer;
}

pub struct Stopwatch<T: Timed<Timer = Clock>> {
    timer: T::Timer,
    kind: PhantomData<T>,
}

pub struct Lap<T: Timed<Timer = Clock>> {
    timer: Clock,
    kind: PhantomData<T>,
}

impl<T: Timed<Timer = Clock>> Stopwatch<T> {
    pub fn lap(&self) -> Lap<T> {
        todo!()
    }
}
