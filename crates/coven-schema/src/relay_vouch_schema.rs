//! What this device keeps of its vouch at a relay for the computer that keeps the
//! store (§20.2).

macro_rules! coven_relay_vouch_tables {
    ($visit:ident) => {
        // One row from the phone's first try on. Times are milliseconds since the
        // Unix epoch. A new installation begins without it, and vouches again.
        $visit!(
            _coven_relay_vouch,
            "
            CREATE TABLE _coven_relay_vouch (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                phone BLOB CHECK(length(phone)=32),
                ends INTEGER,
                held TEXT CHECK(held IN ('requests','computers')),
                held_until INTEGER,
                CHECK((held IS NULL)=(held_until IS NULL))
            ) STRICT;
        "
        );
    };
}
