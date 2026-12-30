use crate::error::*;
use crate::OpenError;
use coven_foundation::files::FileError;
use coven_foundation::files::SettingsError;
use coven_foundation::files::StoreLockError;
use coven_foundation::task::{Bug, CarriesBug};

fn bug() -> Bug {
    Bug::new("read the bytes", "the read panicked")
}

/// A panic in file work a database call ran is the call's bug, not a disk
/// failure, and taking the lock to open or a file read's the same.
#[test]
fn a_bug_in_file_or_custody_work_is_each_errors_bug() {
    assert!(matches!(DbError::from(FileError::Bug(bug())), DbError::Bug(found) if found == bug()));
    let writer = coven_foundation::files::WriterError::File(FileError::Bug(bug()));
    assert!(matches!(DbError::from(writer), DbError::Bug(found) if found == bug()));
    let open = OpenError::from(StoreLockError::Bug(bug()));
    assert!(matches!(&open, OpenError::Bug(found) if *found == bug()), "{open:?}");
    assert_eq!(open.bug(), Some(&bug()));
}

/// A bug in reading the store's settings while opening is opening's own
/// bug, not a settings failure (api.md E15).
#[test]
fn a_bug_reading_settings_is_openings_bug() {
    let settings = SettingsError::from(FileError::Bug(bug()));
    assert!(matches!(&settings, SettingsError::Bug(found) if *found == bug()), "{settings:?}");
    let open = OpenError::from(settings);
    assert!(matches!(&open, OpenError::Bug(found) if *found == bug()), "{open:?}");
    assert_eq!(open.bug(), Some(&bug()));
    let file = OpenError::Settings(SettingsError::File(FileError::Bug(bug())));
    assert_eq!(file.bug(), Some(&bug()));
}

/// Whether the disk caused a failure is for the database to say, from the
/// SQLite code or the file error, so no caller matches SQLite's codes.
#[test]
fn a_database_failure_says_whether_the_disk_caused_it() {
    let sqlite = |code| {
        sqlive::rusqlite::Error::SqliteFailure(
            sqlive::rusqlite::ffi::Error { code, extended_code: 0 },
            None,
        )
    };
    let file = || FileError::Io {
        operation: "write",
        path: std::path::PathBuf::from("db"),
        source: Box::new(std::io::Error::from(std::io::ErrorKind::StorageFull)),
    };
    assert!(DbError::from(file()).is_disk());
    assert!(DbError::Sqlite(sqlite(sqlive::rusqlite::ErrorCode::DiskFull)).is_disk());
    assert!(DbError::Sqlite(sqlite(sqlive::rusqlite::ErrorCode::ReadOnly)).is_disk());
    assert!(!DbError::Sqlite(sqlite(sqlive::rusqlite::ErrorCode::ConstraintViolation)).is_disk());
    assert!(!DbError::StoreClosed.is_disk());
    let full = || DbError::Sqlite(sqlite(sqlive::rusqlite::ErrorCode::DiskFull));
    let wrapped = [
        DbError::Rollback {
            operation: Box::new(full()),
            rollback: sqlite(sqlive::rusqlite::ErrorCode::DiskFull),
        },
        DbError::FileCleanup { write: Err(Box::new(full())), failures: vec![] },
        DbError::StagingCleanup { operation: Box::new(full()), cleanup: Box::new(full()) },
        DbError::Snapshot(crate::SnapshotError::Body {
            snapshot: coven_format::admin::SnapshotFileId {
                audience: coven_merge::Audience::Store,
                device: coven_foundation::id_source::DeviceId(1),
                number: 1,
            },
            error: Box::new(full()),
            staged: None,
        }),
        DbError::CheckpointFailed(std::sync::Arc::new(full())),
        DbError::FillFailed { fill: "titles".into(), source: Box::new(full()) },
    ];
    for error in wrapped {
        assert!(error.is_disk() && error.is_disk_full(), "{error:?}");
    }
    assert!(!DbError::Sqlite(sqlite(sqlive::rusqlite::ErrorCode::ReadOnly)).is_disk_full());
}
