//! The retained-input database's schema: independently committed remote
//! input, owned by the same store lifetime.

macro_rules! coven_input_tables {
    ($visit:ident) => {
        $visit!(
            _coven_input_objects,
            "
    CREATE TABLE _coven_input_objects (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        path TEXT NOT NULL UNIQUE,
        slot INTEGER CHECK(slot IS NULL OR slot>0),
        identity BLOB NOT NULL,
        observation BLOB NOT NULL,
        released INTEGER NOT NULL DEFAULT 0 CHECK(released IN (0,1)),
        received INTEGER NOT NULL DEFAULT 0 CHECK(received IN (0,1)),
        files_complete INTEGER CHECK(files_complete IN (0,1))
    ) STRICT;
    CREATE INDEX _coven_input_objects_by_slot ON _coven_input_objects(slot) WHERE slot IS NOT NULL;
        "
        );
        $visit!(
            _coven_input_ranges,
            "
    CREATE TABLE _coven_input_ranges (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        object INTEGER NOT NULL REFERENCES _coven_input_objects(id) ON DELETE CASCADE,
        start INTEGER NOT NULL CHECK(start>=0),
        end INTEGER NOT NULL CHECK(end>start),
        bytes BLOB NOT NULL CHECK(length(bytes)=end-start),
        UNIQUE(object,start)
    ) STRICT;
        "
        );
        $visit!(
            _coven_input_files,
            "
    CREATE TABLE _coven_input_files (
        object INTEGER NOT NULL REFERENCES _coven_input_objects(id) ON DELETE CASCADE,
        device BLOB NOT NULL CHECK(length(device)=8),
        stored_object BLOB NOT NULL CHECK(length(stored_object)=16),
        PRIMARY KEY(object,device,stored_object)
    ) STRICT, WITHOUT ROWID;
        "
        );
        $visit!(
            _coven_input_unread,
            "
    CREATE TABLE _coven_input_unread (
        object INTEGER NOT NULL REFERENCES _coven_input_objects(id) ON DELETE CASCADE,
        audience TEXT NOT NULL,
        key BLOB NOT NULL CHECK(length(key)=16),
        PRIMARY KEY(object,audience,key)
    ) STRICT, WITHOUT ROWID;
        "
        );
        // The wait saved when storage last said an object whose evidence
        // holds a file back is still there, before which the device doesn't
        // ask again (§17.10). It goes with the object's record.
        $visit!(
            _coven_input_waits,
            "
    CREATE TABLE _coven_input_waits (
        object INTEGER PRIMARY KEY REFERENCES _coven_input_objects(id) ON DELETE CASCADE,
        failures INTEGER NOT NULL CHECK(failures>=0),
        not_before BLOB NOT NULL CHECK(length(not_before)=13),
        wait INTEGER NOT NULL CHECK(wait>=0)
    ) STRICT;
        "
        );
        $visit!(
            _coven_input_budget,
            "
    CREATE TABLE _coven_input_budget (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        maximum INTEGER NOT NULL CHECK(maximum>=0),
        retained INTEGER NOT NULL CHECK(retained>=0),
        evicted INTEGER NOT NULL CHECK(evicted>=0)
    ) STRICT;
    INSERT INTO _coven_input_budget VALUES(1,67108864,0,0);
    CREATE TRIGGER _coven_input_range_added AFTER INSERT ON _coven_input_ranges BEGIN
        UPDATE _coven_input_budget SET retained=retained+length(NEW.bytes) WHERE singleton=1;
    END;
    CREATE TRIGGER _coven_input_range_removed AFTER DELETE ON _coven_input_ranges BEGIN
        UPDATE _coven_input_budget SET retained=retained-length(OLD.bytes) WHERE singleton=1;
    END;
    PRAGMA application_id=2;
        "
        );
    };
}

/// The SQL that makes every table of the retained-input database.
pub fn initial_input_schema() -> String {
    let mut sql = String::new();
    macro_rules! append {
        ($table:ident, $sql:literal) => {
            sql.push_str($sql);
        };
    }
    coven_input_tables!(append);
    sql
}
