//! What a test of a transaction opens a database and runs a write with, on
//! top of the domains' test support.

mod local_write;
mod migration_store;

pub use coven_database_domains::test_support::*;
pub use local_write::local_write;
pub use migration_store::{
    database_error, fingerprint, notes, notes_migrations, notes_tables, text_key, Migrate,
    Migrated, MigrationStore, ReadOnlyStore, NOTES,
};
