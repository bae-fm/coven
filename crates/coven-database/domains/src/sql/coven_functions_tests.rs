use crate::test_support::{coven_connection, coven_tables};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;

/// A connection with coven's functions, and the directory its file is in.
struct Database(
    StoreSql,
    #[expect(dead_code, reason = "keeps the database file")] tempfile::TempDir,
);

impl Database {
    fn read<T>(&self, run: impl FnOnce(&StoreSql) -> Result<T, DbError>) -> Result<T, DbError> {
        run(&self.0)
    }
}

/// A database with no tables, for a test of a function's answer.
fn without_tables() -> Database {
    let directory = tempfile::tempdir().unwrap();
    let connection = coven_connection(&directory.path().join("store.db"));
    Database(connection, directory)
}

/// A database whose planner reads an analyzed index of coven keys.
fn analyzed_keys() -> Database {
    let directory = tempfile::tempdir().unwrap();
    let connection = coven_tables(&directory.path().join("store.db"));
    connection
        .batch("CREATE TABLE keys(key BLOB NOT NULL PRIMARY KEY); CREATE INDEX keys_key ON keys(key); INSERT INTO keys VALUES (coven_key('a')),(coven_key('b')),(coven_key(7,'a')); ANALYZE keys")
        .unwrap();
    Database(connection, directory)
}

/// SQLite evaluates a deterministic function of no arguments while it plans a
/// statement against an analyzed index, with a null argument array that
/// rusqlite can't receive. `coven_key()` with no values reaches a varying
/// overload instead, which SQLite calls only as the statement runs, and which
/// refuses it rather than the process ending.
#[test]
fn coven_key_without_arguments_is_refused_where_the_planner_reads_statistics() {
    let db = analyzed_keys();
    let error = db
        .read(|sql| {
            Ok(sql.query("SELECT key FROM keys WHERE key = coven_key()", [], |r| {
                r.get::<_, Vec<u8>>(0)
            })?)
        })
        .unwrap_err();
    match error {
        DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(_, Some(msg))) => {
            assert_eq!(msg, "coven_key takes a row's key: one value or more")
        }
        error => panic!("expected coven_key's refusal, received {error:?}"),
    }
    // With its arguments, the same comparison reads the index.
    let found = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT count(*) FROM keys WHERE key = coven_key(7,'a')",
                [],
                |r| r.get::<_, i64>(0),
            )?)
        })
        .unwrap();
    assert_eq!(found, [1]);
}

/// A key as wide as an SQL call can pass encodes, and one wider fails as
/// SQLite's own limit does.
#[test]
fn coven_key_takes_every_width_an_sql_call_can_pass() {
    let db = without_tables();
    let widest = db.0.function_argument_limit().unwrap();
    for width in [1, 2, widest] {
        let arguments = vec!["1"; width].join(",");
        let statement = format!("SELECT coven_key({arguments})");
        let key: Vec<u8> = db
            .read(move |sql| Ok::<_, DbError>(sql.query_row(&statement, [], |r| r.get(0))?))
            .unwrap();
        let expected =
            coven_format::key::encode_key(&vec![coven_format::value::Value::Integer(1); width])
                .unwrap();
        assert_eq!(key, expected, "{width}");
    }
    let arguments = vec!["1"; widest + 1].join(",");
    let statement = format!("SELECT coven_key({arguments})");
    assert!(db
        .read(move |sql| Ok::<_, DbError>(
            sql.query_row(&statement, [], |r| r.get::<_, Vec<u8>>(0))?
        ))
        .is_err());
}

/// `coven_path_text` shows a recorded path as `path_text` shows the path,
/// so a name an app made at import matches what its SQL shows. NULL stays
/// NULL, and anything but a path's bytes is refused.
#[test]
fn coven_path_text_shows_what_path_text_shows() {
    use coven_foundation::files::{path_bytes, path_text};
    use std::path::PathBuf;
    let db = without_tables();
    let mut paths: Vec<PathBuf> = [
        "Album Title/01 First Track.flac",
        "Ärtist Name/Album Title/Sóng Title.flac",
        r"Caf\xE9.flac",
        "",
    ]
    .into_iter()
    .map(PathBuf::from)
    .collect();
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        for bytes in [&b"Caf\xE9.flac"[..], b"\xFF\xFE/Bj\xC3", b"\xED\xA0\x80"] {
            paths.push(std::ffi::OsStr::from_bytes(bytes).into());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStringExt;
        for units in [&[0x43, 0x61, 0x66, 0xD800][..], &[0xDC00, 0xD800]] {
            paths.push(std::ffi::OsString::from_wide(units).into());
        }
    }
    for path in paths {
        let bytes = path_bytes(&path);
        let shown: String = db
            .read(move |sql| {
                Ok::<_, DbError>(
                    sql.query_row("SELECT coven_path_text(?1)", [bytes], |r| r.get(0))?,
                )
            })
            .unwrap();
        assert_eq!(shown, path_text(&path), "{path:?}");
    }
    let null: Option<String> = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT coven_path_text(NULL)", [], |r| r.get(0))?)
        })
        .unwrap();
    assert_eq!(null, None);
    assert!(db
        .read(|sql| Ok::<_, DbError>(
            sql.query_row("SELECT coven_path_text('text')", [], |r| r.get::<_, String>(0))?
        ))
        .is_err());
}

/// `coven_user_files` reads a stored time through `_coven_unix_seconds` and
/// `_coven_unix_nanos`, and `unix_seconds_and_nanos` gives an app's own time
/// the same pair: whole seconds since the Unix epoch, rounded down, and the
/// nanoseconds past that second, for every time a platform gives, Windows's
/// 1601 included. A stored value that is no time is damage.
#[test]
fn a_time_reads_as_whole_seconds_and_nanoseconds_in_sql_and_rust() {
    use coven_database_base::unix_seconds_and_nanos;
    use coven_database_base::user_file::encode_time;
    use std::time::{Duration, UNIX_EPOCH};
    let db = without_tables();
    // Nanoseconds in hundreds, as Windows keeps them.
    let cases = vec![
        (UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_700), (1_700_000_000, 123_456_700)),
        (UNIX_EPOCH, (0, 0)),
        (UNIX_EPOCH - Duration::from_millis(500), (-1, 500_000_000)),
        (UNIX_EPOCH - Duration::from_secs(1), (-1, 0)),
        (UNIX_EPOCH - Duration::new(1, 123_456_700), (-2, 876_543_300)),
        // 1601-01-01, where Windows's file times start.
        (UNIX_EPOCH - Duration::from_secs(11_644_473_600), (-11_644_473_600, 0)),
    ];
    // A Unix time holds any 64-bit signed seconds; Windows's ends in 30828.
    #[cfg(unix)]
    let cases = [
        cases,
        vec![
            (UNIX_EPOCH + Duration::new(i64::MAX as u64, 999_999_999), (i64::MAX, 999_999_999)),
            (UNIX_EPOCH - Duration::from_secs(1 << 63), (i64::MIN, 0)),
        ],
    ]
    .concat();
    for (time, expected) in cases {
        assert_eq!(unix_seconds_and_nanos(time), expected, "{time:?}");
        let bytes = encode_time(time);
        let read = db
            .read(move |sql| {
                Ok::<_, DbError>(sql.query_row(
                    "SELECT _coven_unix_seconds(?1),_coven_unix_nanos(?1)",
                    [&bytes],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, u32>(1)?)),
                )?)
            })
            .unwrap();
        assert_eq!(read, expected, "{time:?}");
    }
    // The stored layout: 0 after the epoch or 1 before it, then the
    // distance's seconds and nanoseconds, big-endian.
    let stored = |sign: u8, seconds: u64, nanos: u32| {
        let mut bytes = vec![sign];
        bytes.extend(seconds.to_be_bytes());
        bytes.extend(nanos.to_be_bytes());
        bytes
    };
    for damaged in [
        stored(0, 1 << 63, 0),
        stored(1, 1 << 63, 1),
        stored(0, 0, 1_000_000_000),
        stored(2, 0, 0),
        vec![0; 12],
    ] {
        for function in ["_coven_unix_seconds", "_coven_unix_nanos"] {
            let bytes = damaged.clone();
            let statement = format!("SELECT {function}(?1)");
            let error = db
                .read(move |sql| Ok(sql.query_row(&statement, [&bytes], |r| r.get::<_, i64>(0))?))
                .unwrap_err();
            assert!(
                matches!(error, DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(..))),
                "{function}: {error:?}"
            );
        }
    }
}

/// `_coven_variant_kind` names the variant of a value serde wrote for an
/// enum, in snake case: a unit variant is a string, any other is an object
/// of one key. Any other value is damage.
#[test]
fn a_variant_kind_is_the_name_serde_wrote_in_snake_case() {
    let db = without_tables();
    for (json, kind) in [
        (r#""Missing""#, "missing"),
        (r#""NoStorage""#, "no_storage"),
        (r#"{"Move":{"id":3}}"#, "move"),
        (r#"{"KeyCopy":{"key":1}}"#, "key_copy"),
        (r#"{"Waits":"SequenceCatchUp"}"#, "waits"),
        (r#"{"Original":{"path":[1],"failure":"Missing"}}"#, "original"),
    ] {
        let read: String = db
            .read(move |sql| {
                Ok::<_, DbError>(
                    sql.query_row("SELECT _coven_variant_kind(?1)", [json], |r| r.get(0))?,
                )
            })
            .unwrap();
        assert_eq!(read, kind, "{json}");
    }
    for damaged in ["{}", r#"{"A":1,"B":2}"#, "7", "[1]", "null", "not json"] {
        let error = db
            .read(move |sql| {
                Ok(sql.query_row("SELECT _coven_variant_kind(?1)", [damaged], |r| {
                    r.get::<_, String>(0)
                })?)
            })
            .unwrap_err();
        assert!(
            matches!(error, DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(..))),
            "{damaged}: {error:?}"
        );
    }
    let null: Option<String> = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT _coven_variant_kind(NULL)", [], |r| r.get(0))?)
        })
        .unwrap();
    assert_eq!(null, None);
}

/// `_coven_json_bytes` turns a JSON array of byte numbers, as a record
/// writes a path's bytes, into those bytes as a blob; NULL stays NULL, and
/// anything but an array of 0 to 255 is damage.
#[test]
fn a_json_array_of_byte_numbers_becomes_a_blob() {
    let db = without_tables();
    for (json, bytes) in [
        ("[]", vec![]),
        ("[0,255,67]", vec![0, 255, 67]),
        (" [ 1 , 2 ] ", vec![1, 2]),
        (
            &format!("[{}]", (0..=255).map(|b| b.to_string()).collect::<Vec<_>>().join(",")),
            (0..=255).collect(),
        ),
    ] {
        let json = json.to_owned();
        let read: Vec<u8> = db
            .read(move |sql| {
                Ok::<_, DbError>(
                    sql.query_row("SELECT _coven_json_bytes(?1)", [json], |r| r.get(0))?,
                )
            })
            .unwrap();
        assert_eq!(read, bytes);
    }
    let null: Option<Vec<u8>> = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT _coven_json_bytes(NULL)", [], |r| r.get(0))?)
        })
        .unwrap();
    assert_eq!(null, None);
    for damaged in ["[256]", "[-1]", "[1.5]", r#"["a"]"#, "{}", "7", "not json", r#""text""#] {
        let error = db
            .read(move |sql| {
                Ok(sql.query_row("SELECT _coven_json_bytes(?1)", [damaged], |r| {
                    r.get::<_, Vec<u8>>(0)
                })?)
            })
            .unwrap_err();
        assert!(
            matches!(error, DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(..))),
            "{damaged}: {error:?}"
        );
    }
}

/// The pending records, whose table computes a column with coven's functions.
mod pending_records {
    use crate::test_support::coven_tables;
    use coven_database_base::pending::{self, BuildId, PendingValue};
    use coven_database_base::sqlite::StoreSql;
    use coven_database_base::store_call::{StoreCall, TestRecords};
    use coven_database_base::{DbError, OperationId};
    use coven_foundation::id_source::DeviceId;
    use serde::{Deserialize, Serialize};

    /// The least a pending record says: its subject.
    #[derive(Serialize, Deserialize)]
    struct Record(u64);

    impl PendingValue for Record {
        type Subject = u64;
        fn writes_refused(
            _: coven_merge::Slot,
            _: coven_merge::Slot,
            _: coven_database_base::WriteCutoff,
        ) -> Self {
            unreachable!("no write is refused here")
        }
        fn reload(_: coven_merge::Audience) -> Self {
            unreachable!("no audience reloads here")
        }
        fn provider_access(_: OperationId, _: String, _: bool) -> Self {
            unreachable!("no sharing change is reported here")
        }
        fn subject(&self) -> &u64 {
            &self.0
        }
        fn operation(&self) -> Option<OperationId> {
            None
        }
        fn object(&self) -> Option<(DeviceId, coven_foundation::id_source::ObjectId)> {
            None
        }
        fn download_of(&self) -> Option<coven_database_base::DownloadId> {
            None
        }
        fn move_of(&self) -> Option<coven_database_base::MoveId> {
            None
        }
        fn pin_of(&self) -> Option<coven_foundation::id_source::FileId> {
            None
        }
        fn slot(&self) -> Option<coven_merge::Slot> {
            None
        }
        fn ends_when_covered(&self) -> bool {
            false
        }
        fn can_retry(&self, _: BuildId, _: BuildId, _: u32) -> bool {
            false
        }
        fn cause(&self) -> Option<&str> {
            None
        }
        fn with_cause(self, _: Option<String>) -> Self {
            self
        }
    }

    /// What reading the pending records gives after `damage` to a stored one.
    fn read_damaged(damage: fn(&StoreSql)) -> Result<Vec<Record>, DbError> {
        let directory = tempfile::tempdir().unwrap();
        let db = coven_tables(&directory.path().join("store.db"));
        let tests = TestRecords::new();
        let call = StoreCall::new(None, Some(BuildId(1)), &tests);
        pending::save(&db, &call, &Record(1)).unwrap();
        damage(&db);
        pending::read::<Record>(&db)
    }

    /// §19.3: a stored record naming only part of a file is damage, not a query
    /// error.
    #[test]
    fn a_stored_record_with_part_of_a_file_is_damaged_database() {
        let read = read_damaged(pending::damage_record_object).map(|records| records.len());
        assert!(matches!(read, Err(DbError::DamagedDatabase)), "{read:?}");
    }

    /// A stored pending record that doesn't decode as the requested record type
    /// is a state encoding failure (E5).
    #[test]
    fn a_pending_record_read_as_another_type_fails_as_state_encoding() {
        let read = read_damaged(pending::damage_record_value).map(|records| records.len());
        assert!(matches!(read, Err(DbError::StateEncoding(_))), "{read:?}");
    }
}
