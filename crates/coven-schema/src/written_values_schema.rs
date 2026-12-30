//! The written values an app table displays differently.

macro_rules! coven_written_values_tables {
    ($visit:ident) => {
        $visit!(
            _coven_written_values,
            "
            CREATE TABLE _coven_written_values (
                column_id INTEGER NOT NULL REFERENCES _coven_columns(id),
                row_id INTEGER NOT NULL REFERENCES _coven_rows(id),
                value ANY,
                PRIMARY KEY(row_id,column_id)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
