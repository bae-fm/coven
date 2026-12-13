/// Record the last pass's end when no halt holds.
pub const SAVE_LAST_PASS: &str = "UPDATE _coven_sync_record SET last_pass=?1
         WHERE singleton=1 AND last_pass IS NOT ?1
             AND NOT (SELECT u.halted FROM _coven_sync_run AS u)";

/// Advance the last synced time.
pub const SAVE_FINISHED: &str = "UPDATE _coven_sync_record SET last_synced=?1
         WHERE singleton=1 AND (last_synced IS NULL OR last_synced<?1)";

/// Record how a store-wide worker's failure halted sync.
pub const SAVE_HALT: &str =
    "UPDATE _coven_sync_record SET last_pass=?1 WHERE singleton=1 AND last_pass IS NOT ?1";

/// Record a pass's end and advance the last synced time if it reached the end.
pub const SAVE_PASS_END: &str = "UPDATE _coven_sync_record SET last_pass=?1,
             last_synced=CASE WHEN ?2 IS NULL THEN last_synced
                 ELSE max(coalesce(last_synced,?2),?2) END
         WHERE singleton=1 AND NOT (SELECT u.halted FROM _coven_sync_run AS u)
             AND (last_pass IS NOT ?1
                 OR (?2 IS NOT NULL AND (last_synced IS NULL OR last_synced<?2)))";
