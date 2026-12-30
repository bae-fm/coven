//! How long a snapshot's announcement ages before retention may rely on it, and
//! the check of a stored object's age (§16.6, §20.5).

use coven_foundation::clock::Clock;
use coven_storage::StoredObject;
use std::time::{Duration, UNIX_EPOCH};

/// The grace a snapshot's announcement passes before retention deletes what
/// it replaces, and the margin an invite's expiry keeps past its end.
pub const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The age at which the next snapshot of an audience writes a whole file again
/// (§16.2). A device that adds a file reads no older one, so a new whole file
/// also ends the life of a wrong one.
pub const WHOLE_FILE_LIFE: Duration = Duration::from_secs(90 * 24 * 60 * 60);

/// Whether `object` was published `age` ago or earlier: `clock`'s time against
/// the provider's publication time, with that time's resolution (§20.5).
pub fn published_before(object: &StoredObject, age: Duration, clock: &dyn Clock) -> bool {
    let Ok(now) = clock.now().duration_since(UNIX_EPOCH) else {
        return false;
    };
    object
        .stored_at
        .elapsed_since_epoch()
        .checked_add(object.time_resolution)
        .and_then(|at| at.checked_add(age))
        .is_some_and(|reached| reached <= now)
}
