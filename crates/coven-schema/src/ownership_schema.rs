//! Each row's selected original creation (§9.6), kept apart from merge state
//! and dismissible losses.

macro_rules! coven_creations_tables {
    ($visit:ident) => {
        $visit!(
            _coven_creations,
            "
            CREATE TABLE _coven_creations (
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                write_id BLOB NOT NULL CHECK(length(write_id)=16),
                creator BLOB,
                PRIMARY KEY(audience,table_name,key)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
