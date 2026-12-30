//! The audiences whose replacement data has not committed.

macro_rules! coven_data_reloads_tables {
    ($visit:ident) => {
        $visit!(
            _coven_data_reloads,
            "
            CREATE TABLE _coven_data_reloads (
                audience TEXT PRIMARY KEY NOT NULL,
                subject BLOB NOT NULL,
                rebuild INTEGER NOT NULL CHECK(rebuild IN (0,1)),
                marker BLOB CHECK(marker IS NULL OR rebuild=1)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
