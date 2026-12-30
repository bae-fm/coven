//! The audiences whose replacement data has not committed.
//!
//! `id` names one audience's wait to its retry deadline. `marker` is the first
//! migration marker that an audience's rebuild runs under, absent for a reload
//! from a snapshot. `failed` is the marker of the last step of a rebuild that
//! can't run over the landed rows, and `waiting` the pending record that the
//! failure's replaced. `attempted` is what the last failed load or rebuild of
//! the audience read, while a later change of it starts another (coven.md
//! §18.3).

macro_rules! coven_data_reloads_tables {
    ($visit:ident) => {
        $visit!(
            _coven_data_reloads,
            "
            CREATE TABLE _coven_data_reloads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                audience TEXT UNIQUE NOT NULL,
                subject BLOB NOT NULL,
                rebuild INTEGER NOT NULL CHECK(rebuild IN (0,1)),
                marker BLOB CHECK(marker IS NULL OR rebuild=1),
                failed BLOB CHECK(failed IS NULL OR marker IS NOT NULL),
                waiting BLOB CHECK((waiting IS NULL)=(failed IS NULL)),
                attempted BLOB CHECK(attempted IS NULL OR rebuild=1)
            ) STRICT;
        "
        );
    };
}
