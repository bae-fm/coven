//! How long a snapshot's announcement ages before retention may rely on it
//! (§16.6, §20.5).

use std::time::Duration;

/// The grace a snapshot's announcement passes before retention deletes what
/// it replaces, and the margin an invite's expiry keeps past its end.
pub const GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
