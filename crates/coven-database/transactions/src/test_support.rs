//! What a test of a transaction opens a database and runs a write with, on
//! top of the domains' test support.

mod local_write;

pub use coven_database_domains::test_support::*;
pub use local_write::local_write;
