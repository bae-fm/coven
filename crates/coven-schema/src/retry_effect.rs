//! The SQL of the view "coven_retry_effect", over the facts of the sync this
//! process runs, which coven-database keeps (`internal_schema_retry_effect.rs`).

/// The retry effect view, which app SQL reads.
pub const RETRY_EFFECT: &str = "coven_retry_effect";

/// What the person's retry would do if made now (§6.7), in one row, from
/// the host table `_coven_sync_run` (`MEMORY_TABLES`): whether a started
/// connection will plan, whether a failure holds every pass, when the
/// provider cooldown holding every pass ends, and `effect`, computed from
/// them.
pub(crate) const VIEW: &str = "CREATE VIEW coven_retry_effect(syncing,held,cooling_until,effect) AS
        SELECT u.syncing,u.held,u.cooling_until,CASE
            WHEN u.syncing=0 THEN 'not_syncing'
            WHEN u.held=1 THEN 'failed'
            WHEN u.cooling_until IS NOT NULL THEN 'cooling_down'
            ELSE 'pass' END
        FROM _coven_sync_run AS u;";
