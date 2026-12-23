use crate::{RetryState, RetrySync};
use sqlive::HostTables;
use std::time::{Duration, SystemTime};

/// A cooldown's end is stored rounded up to the millisecond, never before
/// the cooldown's own end, and the state the change returns is the one the
/// row holds (§6.7).
#[test]
fn the_committed_state_is_the_stored_one() {
    let tables = HostTables::new(&coven_schema::MEMORY_TABLES).unwrap();
    let facts = super::SyncRunFacts::new(tables);
    let syncing = |cooling_until| RetryState {
        sync: RetrySync::Started { cooling_until: Some(cooling_until) },
        held: false,
    };
    // A microsecond past the millisecond: Windows keeps SystemTime in 100ns
    // steps, so a nanosecond past it would be dropped before coven saw it.
    let until = SystemTime::UNIX_EPOCH + Duration::from_micros(1_700_000_000_000_001);
    let committed = facts.change(|run| run.change_retry(|_| syncing(until))).unwrap();
    let stored = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_001);
    assert_eq!(committed, syncing(stored));
    assert_eq!(facts.change(|run| run.change_retry(|state| state)).unwrap(), committed);
}
