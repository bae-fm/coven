//! Whether this computer keeps the store (§20.3).

macro_rules! coven_keeping_tables {
    ($visit:ident) => {
        // One row on the computer that keeps the store, from the write that
        // stores its files as its setup ends. Staging, reads and the
        // refusals of what has no meaning there go by it, connected or not.
        $visit!(
            _coven_keeping,
            "
            CREATE TABLE _coven_keeping (
                keeping INTEGER PRIMARY KEY CHECK(keeping=1)
            ) STRICT;
        "
        );
    };
}
