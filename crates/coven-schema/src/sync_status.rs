//! The SQL of the view "coven_sync_status" and of the table of its facts
//! that outlast the process, whose row coven-database writes
//! (`internal_schema_sync_status.rs`).

mod writes;
pub use writes::*;

/// The sync status view, which app SQL reads.
pub const SYNC_STATUS: &str = "coven_sync_status";

/// The host table each open store's process updates as its sync runs.
pub(crate) const RUN_TABLE: &str = "CREATE TABLE _coven_sync_run (
        id INTEGER PRIMARY KEY NOT NULL CHECK(id=1),
        storage TEXT NOT NULL CHECK(storage IN ('none','signed_out','connected')),
        provider TEXT,
        location TEXT,
        syncing INTEGER NOT NULL CHECK(syncing IN (0,1)),
        held INTEGER NOT NULL CHECK(held IN (0,1)),
        cooling_until INTEGER,
        moved TEXT CHECK(moved IN ('read','claimed')),
        halted INTEGER NOT NULL CHECK(halted IN (0,1)),
        route TEXT CHECK(route IN ('local','external','relay','none')),
        relay_serving TEXT CHECK(relay_serving IN ('off','connecting','open','no_vouch',
            'over_limit','unreachable','blocked','replaced','fault')),
        relay_limit TEXT CHECK(relay_limit IN ('day_bytes','too_many_devices')),
        relay_until INTEGER,
        relay_vouch TEXT CHECK(relay_vouch IN ('off','asking','valid','unanswered',
            'too_many_requests','too_many_computers','needs_connection','cannot_attest',
            'revoked','fault')),
        relay_vouch_until INTEGER,
        relay_vouch_next INTEGER,
        CHECK(relay_vouch IS NOT NULL OR (relay_vouch_until IS NULL AND relay_vouch_next IS NULL)),
        CHECK(relay_serving IS NULL OR relay_limit IS NULL),
        CHECK((relay_until IS NULL)=(relay_serving IS NOT 'over_limit'
            AND relay_limit IS NOT 'day_bytes')),
        CHECK((storage='none')=(provider IS NULL)),
        CHECK((storage='none')=(location IS NULL)),
        CHECK(syncing=1 OR cooling_until IS NULL)
    ) STRICT;";

/// The sync run's row outside any store, where no process keeps the tables:
/// no location recorded, sync not started, and nothing held, moved or
/// halted, no other computer that keeps the store, no relay, and no vouch, as a
/// store's row starts.
pub(crate) const SYNC_NOT_RUN: &str =
    "INSERT INTO _coven_sync_run(id,storage,provider,location,syncing,held,cooling_until,moved,
        halted,route,relay_serving,relay_limit,relay_until,relay_vouch,relay_vouch_until,
        relay_vouch_next)
        VALUES(1,'none',NULL,NULL,0,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL);";

macro_rules! coven_sync_record_tables {
    ($visit:ident) => {
        // How the last pass ended, as sync encodes it, and when sync last
        // finished, in milliseconds since the Unix epoch by the store's
        // clock: the sync status's facts that outlast the process (§19.1),
        // in one row from the store's creation on.
        $visit!(
            _coven_sync_record,
            "
            CREATE TABLE _coven_sync_record (
                singleton INTEGER PRIMARY KEY NOT NULL CHECK(singleton=1),
                last_pass BLOB,
                last_synced INTEGER CHECK(last_synced>=0)
            ) STRICT;
            INSERT INTO _coven_sync_record(singleton,last_pass,last_synced) VALUES(1,NULL,NULL);
        "
        );
    };
}

/// What this installation's sync state is computed from (§19.1), in one
/// row: the facts of the sync this process runs, from the host table
/// `_coven_sync_run` (`MEMORY_TABLES`), with how the last pass ended and
/// when sync last finished, from `_coven_sync_record`.
pub(crate) const VIEW: &str =
    "CREATE VIEW coven_sync_status(storage,provider,location,last_pass,moved,last_synced,halted,
            route,relay_serving,relay_limit,relay_until,relay_vouch,relay_vouch_until,
            relay_vouch_next) AS
        SELECT u.storage,u.provider,u.location,c.last_pass,u.moved,c.last_synced,u.halted,u.route,
            u.relay_serving,u.relay_limit,u.relay_until,u.relay_vouch,u.relay_vouch_until,
            u.relay_vouch_next
        FROM _coven_sync_record AS c JOIN _coven_sync_run AS u;";

/// The facts, as SQL expressions over `coven_sync_status AS s` and
/// `coven_retry_effect AS r`, in the order `SyncFacts::decode` reads them:
/// the status row's columns; whether sync runs and its cooldown; the send
/// queue's writes and the upload queue's uploads, counted; whether a bound
/// upload has bytes to send; the bound uploads the state can show, as a JSON
/// array; the pending records the state reads, as a JSON array; the sync
/// scope's backoff; each operation's backoff, as a JSON array; and each
/// audience's backoff, as a JSON array.
///
/// `facts!` reads each kind of bound upload the state can show from the
/// table where that kind has the fewest rows: the uploads with a record from
/// the pending records, the first one sending from the files in flight, the
/// first queued one with no record and no retry by walking the bound queue
/// in id order to the first match, and the first with no record that waits
/// out a retry from the retry rows.
/// The outer read then reads only those rows, and only bound ones. Each is
/// `[id, stored, sending, retry seconds, retry nanos, record position]`, the
/// retry time as `_coven_unix_seconds` and `_coven_unix_nanos` give it, since
/// JSON holds no bytes. A record is `[position, record, cause]`, in the order
/// the records arose, an operation's backoff `[operation, seconds, nanos]`,
/// and an audience's `[record position, seconds, nanos]`.
#[macro_export]
macro_rules! facts {
    () => {
        concat!(
            "s.storage,s.provider,s.last_pass,s.moved,s.last_synced,r.syncing,r.cooling_until,",
            $crate::unsent_counts!(),
            ",EXISTS(SELECT 1 FROM _coven_file_uploads AS b
                 WHERE b.holds IS NOT NULL AND NOT b.stored
                   AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=b.id)),
             (SELECT json_group_array(json_array(u.id,u.stored,
                     u.id IN (SELECT c.position FROM coven_sending AS c),
                     iif(t.upload IS NULL,NULL,_coven_unix_seconds(t.not_before)),
                     iif(t.upload IS NULL,NULL,_coven_unix_nanos(t.not_before)),e.id)
                     ORDER BY u.id)
                 FROM _coven_file_uploads AS u
                 LEFT JOIN _coven_retries AS t ON t.upload=u.id
                 LEFT JOIN _coven_pending AS e
                     ON e.work='upload' AND e.device=u.device AND e.object=u.object
                 WHERE u.id IN (
                     SELECT f.id FROM _coven_pending AS p
                     JOIN _coven_file_uploads AS f ON f.device=p.device AND f.object=p.object
                     WHERE p.work='upload'
                     UNION
                     SELECT MIN(g.position) FROM coven_sending AS g
                     JOIN _coven_file_uploads AS b ON b.id=g.position
                     WHERE b.holds IS NOT NULL
                     UNION
                     SELECT * FROM (
                         SELECT f.id FROM _coven_file_uploads AS f
                         WHERE NOT f.stored AND f.holds IS NOT NULL
                           AND f.id NOT IN (SELECT position FROM coven_sending)
                           AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=f.id)
                           AND NOT EXISTS(SELECT 1 FROM _coven_pending AS p
                                          WHERE p.work='upload' AND p.device=f.device
                                            AND p.object=f.object)
                           AND NOT EXISTS(SELECT 1 FROM _coven_retries AS t WHERE t.upload=f.id)
                         ORDER BY f.id LIMIT 1)
                     UNION
                     SELECT MIN(f.id) FROM _coven_retries AS t
                     CROSS JOIN _coven_file_uploads AS f ON f.id=t.upload
                     WHERE t.upload IS NOT NULL
                       AND NOT f.stored AND f.holds IS NOT NULL
                       AND f.id NOT IN (SELECT position FROM coven_sending)
                       AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=f.id)
                       AND NOT EXISTS(SELECT 1 FROM _coven_pending AS p
                                      WHERE p.work='upload' AND p.device=f.device
                                        AND p.object=f.object))
                   AND u.holds IS NOT NULL
                   AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)),
             (SELECT json_group_array(json_array(p.id,json(CAST(p.value AS TEXT)),p.cause)
                     ORDER BY p.id)
                 FROM _coven_pending AS p
                 WHERE (p.pin IS NOT NULL
                     OR p.work='download'
                     OR (p.work='upload' AND NOT EXISTS(
                         SELECT 1 FROM _coven_file_uploads AS f
                         WHERE f.device=p.device AND f.object=p.object AND f.holds IS NOT NULL))
                     OR (p.move IS NOT NULL AND NOT EXISTS(
                         SELECT 1 FROM _coven_file_uploads AS f
                         WHERE f.move=p.move AND f.holds IS NOT NULL))) IS NOT TRUE),
             (SELECT t.not_before FROM _coven_retries AS t WHERE t.scope='sync'),
             (SELECT json_group_array(json_array(t.operation,_coven_unix_seconds(t.not_before),
                     _coven_unix_nanos(t.not_before)))
                 FROM _coven_retries AS t WHERE t.operation>0),
             (SELECT json_group_array(json_array(p.id,_coven_unix_seconds(t.not_before),
                     _coven_unix_nanos(t.not_before)))
                 FROM _coven_retries AS t
                 JOIN _coven_data_reloads AS d ON d.id=t.audience
                 JOIN _coven_pending AS p ON p.subject=d.subject
                 WHERE t.audience>0)"
        )
    };
}

/// The sync state a status screen shows, in one row (§19.1): its kind,
/// when sync last finished, the pending record that names it, and the
/// whole state as sync encodes it. `_coven_sync_state` computes it from
/// the facts the subquery reads (`sync_facts.rs`), in sync's own Rust
/// code, so that an app's screen reads the state in its own live query
/// and the Rust code stays the one definition the Lean model checks
/// (`sync_functions.rs`). OFFSET 0 keeps SQLite from merging the
/// subquery into the outer SELECT, which would call the function once
/// for each column. The subquery reads the files being sent through
/// `coven_sending`, so a live query of this view runs again as a send
/// starts or ends, and reads the sync this process runs through
/// `coven_sync_status` and `coven_retry_effect`, so it runs again as that
/// changes too.
pub(crate) const STATE_VIEW: &str = concat!(
    "CREATE VIEW coven_sync_state(state,last_synced,pending,detail) AS
        SELECT x.state->>'$.state',x.last_synced,x.state->>'$.pending',
            x.state->'$.detail'
        FROM (SELECT _coven_sync_state(",
    crate::facts!(),
    ") AS state,s.last_synced AS last_synced
            FROM coven_sync_status AS s JOIN coven_retry_effect AS r
            LIMIT 1 OFFSET 0) AS x;",
);
