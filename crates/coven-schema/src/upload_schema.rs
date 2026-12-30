//! The writes waiting for their upload, and the format and keys each upload's
//! first attempt fixed.

macro_rules! coven_uploads_tables {
    ($visit:ident) => {
        $visit!(_coven_uploads, "
            CREATE TABLE _coven_uploads (
                device BLOB NOT NULL CHECK(length(device) = 8),
                number BLOB NOT NULL CHECK(length(number) = 8 AND number > x'0000000000000000'),
                record BLOB NOT NULL,
                PRIMARY KEY(device, number)
            ) STRICT;
        ");
        // What changes about a queued write after it is queued lives beside
        // its record, never in its row: SQLite rewrites a row's whole record
        // on any update, so setting a field next to the write's plaintext
        // would write all of it again.
        $visit!(_coven_upload_keys, "
            CREATE TABLE _coven_upload_keys (
                device BLOB NOT NULL,
                number BLOB NOT NULL,
                sealing_keys BLOB NOT NULL,
                PRIMARY KEY(device, number),
                FOREIGN KEY(device,number) REFERENCES _coven_uploads(device,number) ON DELETE CASCADE
            ) STRICT, WITHOUT ROWID;
        ");
        // The rows a queued write changes, named as it names them, kept beside
        // its record for the reason its dismissed rows are.
        $visit!(_coven_queued_rows, "
            CREATE TABLE _coven_queued_rows (
                device BLOB NOT NULL,
                number BLOB NOT NULL,
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                PRIMARY KEY(device,number,table_name,key,audience),
                FOREIGN KEY(device,number) REFERENCES _coven_uploads(device,number) ON DELETE CASCADE
            ) STRICT, WITHOUT ROWID;
        ");
        // The rows a queued write's dismissals name, kept beside its record
        // from the moment it is queued: an applied slot finds the rows each
        // queued write changes without reading the queue's plaintext (§6.2).
        $visit!(_coven_queued_dismissals, "
            CREATE TABLE _coven_queued_dismissals (
                device BLOB NOT NULL,
                number BLOB NOT NULL,
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                PRIMARY KEY(device,number,table_name,key,audience),
                FOREIGN KEY(device,number) REFERENCES _coven_uploads(device,number) ON DELETE CASCADE
            ) STRICT, WITHOUT ROWID;
        ");
    };
}
