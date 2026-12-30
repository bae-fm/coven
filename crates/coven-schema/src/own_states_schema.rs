//! The audiences in this device's own state (coven.md §18.5), what each
//! migration of it had read of the device's queue, and the migration writes
//! that tell what a write had read of an audience's shared state.

macro_rules! coven_own_states_tables {
    ($visit:ident) => {
        // An audience's rows here come from this device until a load of the
        // audience. `marker` is the first of this device's writes that can be a
        // migration write of that state: the migration's own, or for a circle
        // made in it, the newest write the device's captures cover.
        $visit!(
            _coven_own_states,
            "
            CREATE TABLE _coven_own_states (
                audience TEXT PRIMARY KEY NOT NULL,
                marker BLOB NOT NULL CHECK(length(marker)=8)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // One row for each migration of an own state that read this device's
        // queue: the last write it read, and the breaking version that the
        // audience's rows had then.
        $visit!(
            _coven_own_reads,
            "
            CREATE TABLE _coven_own_reads (
                audience TEXT NOT NULL REFERENCES _coven_own_states(audience),
                through BLOB NOT NULL CHECK(length(through)=8),
                version INTEGER NOT NULL CHECK(version>=0),
                PRIMARY KEY(audience,through)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // Each device's migration writes, landed ones and this device's
        // queued ones, with what each had read and its app's version.
        $visit!(
            _coven_migration_writes,
            "
            CREATE TABLE _coven_migration_writes (
                device BLOB NOT NULL CHECK(length(device)=8),
                number BLOB NOT NULL CHECK(length(number)=8),
                read_through BLOB NOT NULL CHECK(length(read_through)=8),
                schema_version INTEGER NOT NULL,
                PRIMARY KEY(device,number)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
