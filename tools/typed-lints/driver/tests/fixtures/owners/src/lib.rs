// The crate `clippy::built_outside_composition_root` checks under the policy
// of this folder: each line that builds an owner, a construction-only
// capability or a handle outside a composition root ends in `// finding`.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use owners_base::files::StoreDir;
use owners_base::{SystemClock, Wrapper};

pub struct Builder;
pub struct Service {
    clock: SystemClock,
}
pub struct Counter {
    count: AtomicU64,
}
pub struct Plain {
    value: u32,
}
/// Holds a lock by value, and `Shared` holds it through an `Arc`: the lock
/// is shared, so `Locked` is an owner.
pub struct Locked {
    state: Mutex<u32>,
}
pub struct Shared {
    inner: Arc<Locked>,
}
pub struct Task {
    counter: Counter,
}
pub struct Query;
pub struct Requests;
/// A facet of `Service`: its owner and itself build it, and asking the owner
/// for it builds nothing.
pub struct Panel {
    clock: SystemClock,
}
pub struct Directory;
/// Holds shared state only in a test build: no owner in production code.
pub struct Probed {
    value: u32,
    #[cfg(feature = "test-utils")]
    probe: AtomicU64,
}
/// Holds its clocks in a `Vec`, which keeps them behind a raw pointer.
pub struct Clocks {
    clocks: Vec<SystemClock>,
}

impl Builder {
    pub fn open() -> Service {
        let _ = Counter { count: AtomicU64::new(0) };
        let _ = || SystemClock;
        Service { clock: SystemClock }
    }

    pub fn run() {
        let clock = SystemClock; // finding
        let _ = Wrapper::new(clock);
        let _ = Counter { count: AtomicU64::new(0) }; // finding
        let _ = Plain { value: 1 };
        let _ = Query.requests();
        let _ = Requests; // finding
        let _ = StoreDir::open(); // finding
        let _ = Arc::new(Locked { state: Mutex::new(0) }); // finding
        let _ = <SystemClock as Default>::default(); // finding
        let _ = Task { counter: Counter { count: AtomicU64::new(0) } }; // finding
        let _ = || SystemClock; // finding
        let _ = Clocks { clocks: Vec::new() }; // finding
        let _ = Probed {
            value: 1,
            #[cfg(feature = "test-utils")]
            probe: AtomicU64::new(0),
        };
    }

    pub fn borrow(service: &Service, shared: &Shared, task: &Task) -> u32 {
        let _ = (&service.clock, &shared.inner, &task.counter.count);
        Plain { value: 0 }.value
    }
}

impl Query {
    pub fn requests(&self) -> Requests {
        Requests
    }
}

impl Requests {
    pub fn again(&self) -> Requests {
        Requests
    }
}

impl Service {
    pub fn panel(&self) -> Panel {
        Panel { clock: self.clock.clone() }
    }
}

impl Panel {
    pub fn again(&self) -> Panel {
        Panel { clock: self.clock.clone() }
    }
}

pub fn facets(service: &Service, clock: SystemClock) {
    let _ = service.panel();
    let _ = service.panel().again();
    let _ = Panel { clock }; // finding
}

impl Clone for Service {
    fn clone(&self) -> Self {
        Self { clock: self.clock.clone() }
    }
}

impl Directory {
    pub fn file(&self) -> StoreDir {
        StoreDir::open()
    }

    pub fn other(&self) -> StoreDir {
        StoreDir::open() // finding
    }
}

fn make_dir() -> StoreDir {
    StoreDir::open()
}

pub fn uses() {
    let _ = make_dir(); // finding
    let _ = Directory.file();
}

#[expect(clippy::built_outside_composition_root, reason = "the fixture's mark")]
pub fn marked() -> Counter {
    Counter { count: AtomicU64::new(0) }
}

pub static REGISTRY: Mutex<u32> = Mutex::new(0);
pub static NEXT: AtomicU64 = AtomicU64::new(0); // finding
pub static PLAIN: u32 = 1;
pub static INNER: Plain = Plain { value: 2 };
pub static HELD: Holder = // finding
    Holder { count: AtomicU64::new(0) }; // finding
pub struct Holder {
    count: AtomicU64,
}

/// An owner a builder's steps hand on whole.
pub struct Building {
    counter: Counter,
}

impl Building {
    pub fn step(self) -> Building {
        self
    }
}

pub fn steps(building: Building) -> Building {
    building.step()
}

pub fn with_test_only_code() {
    #[cfg(feature = "test-utils")]
    let _ = SystemClock;
}

/// A root an attribute macro exports: the function the macro writes hands on
/// what the root built.
#[owners_export::export(Service)]
pub fn open_service() -> Service {
    Service { clock: SystemClock }
}

/// A function that is no root, which calls one, and which the macro exports:
/// the function the macro writes builds what this one returns.
#[owners_export::export(Service)] // finding
pub fn service_elsewhere() -> Service {
    Builder::open() // finding
}

/// A test-only owner that a derive builds: the derive's impl is test code.
#[cfg(feature = "test-utils")]
#[derive(Default)]
pub struct TestCounter {
    count: AtomicU64,
}

/// What another platform builds: the policy's row names a type in it.
#[cfg(feature = "another-platform")]
mod elsewhere {
    pub struct Task;
}

#[cfg(feature = "test-utils")]
pub fn fixture() -> Service {
    Service { clock: SystemClock }
}
