//! Which rows changed since the newest ordinary snapshot of their audience
//! (§16.1).

macro_rules! coven_changed_rows_tables {
    ($visit:ident) => {
        // The last slot that could have changed the shared record of a row,
        // under each name its table has had. An ordinary snapshot's
        // announcement deletes the rows whose slot it covers.
        $visit!(
            _coven_changed_rows,
            "
            CREATE TABLE _coven_changed_rows (
                audience TEXT NOT NULL,
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                slot BLOB NOT NULL CHECK(length(slot)=8),
                PRIMARY KEY(audience,table_name,key)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
