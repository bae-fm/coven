use super::*;
use coven_foundation::files::BootstrapDirectoryError;
use coven_foundation::task::{Bug, CarriesBug};

/// A bug in any error a bootstrap keeps is the bootstrap's bug.
#[test]
fn a_bug_in_what_a_bootstrap_keeps_is_the_bootstraps_bug() {
    let bug = Bug::new("create the store", "it panicked");
    let directory = || BootstrapDirectoryError::from(FileError::Bug(bug.clone()));
    for bootstrap in [
        BootstrapError::from(directory()),
        BootstrapError::from(CovenError::Bug(bug.clone())),
        BootstrapError::from(SyncError::Bug(bug.clone())),
        BootstrapError::from(KeyError::Bug(bug.clone())),
        BootstrapError::from(coven_storage::providers::OAuthError::Storage(StorageError::Bug(
            bug.clone(),
        ))),
    ] {
        assert!(matches!(&bootstrap, BootstrapError::Bug(found) if *found == bug), "{bootstrap:?}");
        assert_eq!(bootstrap.bug(), Some(&bug));
    }
}
