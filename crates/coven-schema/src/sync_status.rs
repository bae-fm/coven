//! The SQL of the view "coven_sync_status" and of the table of its facts
//! that outlast the process, whose row coven-database writes
//! (`internal_schema_sync_status.rs`).

/// The sync status view, which app SQL reads.
pub const SYNC_STATUS: &str = "coven_sync_status";

macro_rules! coven_sync_record_tables {
    ($visit:ident) => {
        // How the last pass ended, as sync encodes it, and when sync last
        // finished, in milliseconds since the Unix epoch by the store's
        // clock: the sync status's facts that outlast the process (§19.1),
        // in one row from the store's creation on.
        $visit!(
            _coven_sync_record,
            "
            CREATE TABLE _coven_sync_record (
                singleton INTEGER PRIMARY KEY NOT NULL CHECK(singleton=1),
                last_pass BLOB,
                last_synced INTEGER CHECK(last_synced>=0)
            ) STRICT;
            INSERT INTO _coven_sync_record(singleton,last_pass,last_synced) VALUES(1,NULL,NULL);
        "
        );
    };
}

/// What this installation's sync state is computed from (§19.1), in one
/// row: the facts of the sync this process runs, from the host table
/// `_coven_sync_run` (`MEMORY_TABLES`), with how the last pass ended and
/// when sync last finished, from `_coven_sync_record`.
pub(crate) const VIEW: &str =
    "CREATE VIEW coven_sync_status(storage,provider,location,last_pass,moved,last_synced,halted) AS
        SELECT u.storage,u.provider,u.location,c.last_pass,u.moved,c.last_synced,u.halted
        FROM _coven_sync_record AS c JOIN _coven_sync_run AS u;";
