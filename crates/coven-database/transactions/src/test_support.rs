//! What a test of a transaction opens a database and runs a write with, on
//! top of the domains' test support.

mod local_write;
mod migration_store;

pub use coven_database_domains::test_support::*;
pub use local_write::{local_write, queued_records, write_batch};
pub use migration_store::{
    compiled, database_error, fingerprint, notes, notes_migrations, notes_tables, store_layout,
    text_key, MadeStore, Migrate, Migrated, MigrationStore, ReadOnlyStore, NOTES,
};
