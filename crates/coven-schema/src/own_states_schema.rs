//! The audiences in this device's own state (coven.md §18.5), what each
//! migration of it had read of the device's queue and which of those changes it
//! saw refused, and the migration writes that tell what a write had read of an
//! audience's shared state.

macro_rules! coven_own_states_tables {
    ($visit:ident) => {
        // An audience's rows here come from this device until a load of the
        // audience. `marker` is the first of this device's writes that can be a
        // migration write of that state: the migration's own, or for a circle
        // made in it, the next one. `made` is the app's version when a circle
        // that this device made, and that no raise had reached, came to be: the
        // circle had no rows then.
        $visit!(
            _coven_own_states,
            "
            CREATE TABLE _coven_own_states (
                audience TEXT PRIMARY KEY NOT NULL,
                marker BLOB NOT NULL CHECK(length(marker)=8),
                made INTEGER CHECK(made IS NULL OR made>0)
            ) STRICT, WITHOUT ROWID;
        "
        );
        // Each change of this device's that a migration of an own state read
        // in the queue: whether the newest such migration saw it refused,
        // whether it is refused now, and the schema version of its write,
        // which can be forgotten while the change is kept here (§16.7).
        $visit!(
            _coven_captured_changes,
            "
            CREATE TABLE _coven_captured_changes (
                number BLOB NOT NULL CHECK(length(number)=8),
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                saw INTEGER NOT NULL CHECK(saw IN (0,1)),
                refused INTEGER NOT NULL CHECK(refused IN (0,1)),
                schema_version INTEGER NOT NULL CHECK(schema_version BETWEEN 0 AND 4294967295),
                PRIMARY KEY(number,table_name,key,audience)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_captured_by_audience ON _coven_captured_changes(audience,number);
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
