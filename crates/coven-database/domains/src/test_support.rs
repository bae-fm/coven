//! What a test of a domain module, here or in a crate above this one, opens a
//! database with.

mod app_store;
mod coven_tables;

pub use app_store::AppStore;
pub use coven_tables::{coven_tables, refused_as_internal};
