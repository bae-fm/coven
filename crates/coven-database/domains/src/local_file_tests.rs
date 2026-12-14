use super::LocalFileError;
use coven_database_base::DbError;
use coven_foundation::files::{FileError, StoreLockError};
use coven_foundation::task::{Bug, CarriesBug};

/// A panic in file work a local file read ran is the read's bug, not a disk
/// failure.
#[test]
fn a_bug_in_file_or_custody_work_is_the_local_file_errors_bug() {
    let bug = || Bug::new("read the bytes", "the read panicked");
    for local in [
        LocalFileError::from(FileError::Bug(bug())),
        LocalFileError::from(DbError::Bug(bug())),
        LocalFileError::from(StoreLockError::Bug(bug())),
    ] {
        assert!(matches!(&local, LocalFileError::Bug(found) if *found == bug()), "{local:?}");
        assert_eq!(local.bug(), Some(&bug()));
    }
}
