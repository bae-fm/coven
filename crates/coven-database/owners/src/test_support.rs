//! What a test of a whole store is built from: stores in a temporary
//! folder, the writes and slots of other devices that reach them, the
//! records tests give sync's facts and the pending conditions, and the
//! hooks the store publishes under `test-utils`.

mod app_calls;
pub mod pending;
mod remote;
mod sequence;
mod store;
pub mod sync_facts;

pub use remote::*;
pub use sequence::*;
pub use store::*;
pub use sync_facts::sync_functions;
