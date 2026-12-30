//! The accepted changes that hold nothing of their row any more, and the
//! references that a column no longer holds as their write set them (§9.5,
//! §16.7, D7).

macro_rules! coven_past_changes_tables {
    ($visit:ident) => {
        // An accepted change that neither sets a cell of its row nor supplies
        // its generation, named as its write named it. `ended` is the slot at
        // which it stopped, an empty blob while that slot isn't known, or
        // NULL when this device's queue ended it: the landed rows still have
        // it, so putting back the landed row takes it out.
        $visit!(_coven_past_changes, "
            CREATE TABLE _coven_past_changes (
                write_id INTEGER NOT NULL REFERENCES _coven_writes(id),
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                ended BLOB CHECK(ended IS NULL OR length(ended) IN (0,8)),
                PRIMARY KEY(write_id,table_name,key,audience)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_past_changes_ended ON _coven_past_changes(audience,ended) WHERE ended IS NOT NULL;
            CREATE INDEX _coven_past_changes_queue ON _coven_past_changes(audience,key) WHERE ended IS NULL;
        ");
        // A foreign key of a column that an accepted change set and the row
        // no longer shows as it was written: the column's value, the parent
        // that the change named, if any, and the generation of the row's
        // incarnation that it changed. A change can lose one and hold the
        // rest of the row, so each has an end of its own.
        $visit!(_coven_past_references, "
            CREATE TABLE _coven_past_references (
                write_id INTEGER NOT NULL REFERENCES _coven_writes(id),
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                audience TEXT NOT NULL,
                column_name TEXT NOT NULL,
                foreign_key BLOB NOT NULL,
                incarnation BLOB NOT NULL CHECK(length(incarnation)=8),
                reference BLOB NOT NULL,
                ended BLOB CHECK(ended IS NULL OR length(ended) IN (0,8)),
                PRIMARY KEY(write_id,table_name,key,audience,column_name,foreign_key)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_past_references_ended ON _coven_past_references(audience,ended) WHERE ended IS NOT NULL;
            CREATE INDEX _coven_past_references_queue ON _coven_past_references(audience,key) WHERE ended IS NULL;
        ");
    };
}
