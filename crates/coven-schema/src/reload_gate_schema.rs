//! The audiences whose replacement data has not committed.
//!
//! `marker` is the first migration marker that an audience's rebuild runs
//! under, absent for a reload from a snapshot. `failed` is the marker of the
//! last step of a rebuild that can't run over the landed rows, and `waiting` the
//! pending record that the failure's replaced (coven.md §18.3).

macro_rules! coven_data_reloads_tables {
    ($visit:ident) => {
        $visit!(
            _coven_data_reloads,
            "
            CREATE TABLE _coven_data_reloads (
                audience TEXT PRIMARY KEY NOT NULL,
                subject BLOB NOT NULL,
                rebuild INTEGER NOT NULL CHECK(rebuild IN (0,1)),
                marker BLOB CHECK(marker IS NULL OR rebuild=1),
                failed BLOB CHECK(failed IS NULL OR marker IS NOT NULL),
                waiting BLOB CHECK((waiting IS NULL)=(failed IS NULL))
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
