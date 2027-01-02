//! What a test of a whole store is built from: stores in a temporary
//! folder, the writes and slots of other devices that reach them, the
//! records tests give sync's facts and the pending conditions, and the
//! hooks the store publishes under `test-utils`.

pub mod app;
mod app_calls;
pub mod boundary;
pub mod downloads;
pub mod files;
pub mod joining;
pub mod judging;
pub mod lean;
pub mod lean_effects;
pub mod library;
pub mod migration_kinds;
pub mod migrations;
pub mod moves;
pub mod pending;
pub mod pictures;
mod remote;
pub mod removal;
pub mod retention;
mod sequence;
pub mod snapshots;
mod store;
pub mod sync_facts;
pub mod upload;

pub use app::{count, notes, sql, NOTES};
pub use remote::*;
pub use sequence::*;
pub use store::*;
pub use sync_facts::sync_functions;
