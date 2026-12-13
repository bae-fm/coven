//! The journal of durable operations, the app's operations among them, and
//! the keys a running operation holds, its snapshot reservation and the write
//! pause it sets (§11).

macro_rules! coven_operations_tables {
    ($visit:ident) => {
        $visit!(
            _coven_operations,
            "
            CREATE TABLE _coven_operations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                last_step INTEGER NOT NULL,
                data BLOB NOT NULL,
                started_by TEXT NOT NULL
            ) STRICT;
            CREATE INDEX _coven_operations_kind ON _coven_operations(kind);
        "
        );
        // Every member pair this installation holds or has held, its kept
        // candidate included, recorded before custody keeps it: a binding of
        // its member to a pair not here is one it can't sign with, which
        // stops it for good (§12.3, §14.1).
        $visit!(
            _coven_held_keys,
            "
            CREATE TABLE _coven_held_keys (
                signing BLOB NOT NULL CHECK(length(signing)=32),
                sealing BLOB NOT NULL CHECK(length(sealing)=32),
                PRIMARY KEY(signing,sealing)
            ) STRICT, WITHOUT ROWID;
        "
        );
        $visit!(
            _coven_snapshot_reservation,
            "
            CREATE TABLE _coven_snapshot_reservation (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                number INTEGER NOT NULL CHECK(number>=0)
            ) STRICT;
            INSERT INTO _coven_snapshot_reservation VALUES(1,0);
        "
        );
        // The one operation pausing app writes while it replaces this
        // member's keys (§12.3). Its row goes with the operation's.
        $visit!(
            _coven_write_pause,
            "
            CREATE TABLE _coven_write_pause (
                paused INTEGER PRIMARY KEY CHECK(paused=1),
                operation INTEGER NOT NULL UNIQUE
                    REFERENCES _coven_operations(id) ON DELETE CASCADE
            ) STRICT;
        "
        );
        // The operations the app's writes journaled, each with its kind as
        // coven-sync names it and, once it has finished, its outcome as
        // coven-sync encodes it, until the app acknowledges it
        // (`coven_operations`, §11.4). The journal row of an app operation
        // without its outcome can't be deleted: the outcome is written
        // first, in the same transaction.
        $visit!(
            _coven_app_operations,
            "
            CREATE TABLE _coven_app_operations (
                operation INTEGER PRIMARY KEY,
                kind TEXT NOT NULL,
                outcome BLOB
            ) STRICT;
            CREATE TRIGGER _coven_app_operation_ends BEFORE DELETE ON _coven_operations
            WHEN EXISTS(SELECT 1 FROM _coven_app_operations
                WHERE operation=OLD.id AND outcome IS NULL)
            BEGIN
                SELECT RAISE(ABORT,'an app operation ends with its outcome');
            END;
        "
        );
    };
}

/// An invite's kind, as schema SQL spells it.
#[macro_export]
macro_rules! invite_kind {
    () => {
        "invite"
    };
}

/// This device's invites that haven't ended, in the order they were made,
/// from the operations journal: each from the write that makes it, while
/// its share is recorded and its access granted, its request is awaited
/// or approved, until a write of its state ends it, approval, decline,
/// cancel or expiry alike.
/// `invite` is the journal entry, the invite's state as coven-sync encodes
/// it (`InviteWork`), which its `Invite` reads; `operation` names its
/// pending record in `coven_pending`. `stage` is `granting` until the
/// code is shown, then `waiting`, then `approving` once the admin
/// approved the request. `request_member` and `joiner_name` come from the
/// request a waiting or approving invite holds, which is encoded bytes:
/// the member it names, and the name a new person typed, NULL for a
/// recovery; both NULL while no request has arrived. `invite_id` is the
/// invite's id as canonical UUID text, the id its request path and
/// `Invite::id` carry.
pub(crate) const INVITE_VIEW: &str = concat!(
    "CREATE VIEW coven_invites(invite,operation,stage,request_member,joiner_name,invite_id) AS
        SELECT o.data,o.id,
            CASE WHEN json_type(CAST(o.data AS TEXT),'$.state.Waiting') IS NOT NULL THEN 'waiting'
                WHEN json_type(CAST(o.data AS TEXT),'$.state.Approving') IS NOT NULL THEN 'approving'
                ELSE 'granting' END,
            _coven_request_member(_coven_json_bytes(
                coalesce(json_extract(CAST(o.data AS TEXT),'$.state.Waiting.request'),
                    json_extract(CAST(o.data AS TEXT),'$.state.Approving.request')))),
            _coven_request_joiner(_coven_json_bytes(
                coalesce(json_extract(CAST(o.data AS TEXT),'$.state.Waiting.request'),
                    json_extract(CAST(o.data AS TEXT),'$.state.Approving.request')))),
            json_extract(CAST(o.data AS TEXT),'$.id')
        FROM _coven_operations AS o
        WHERE o.kind='",
    crate::invite_kind!(),
    "'
            AND (json_extract(CAST(o.data AS TEXT),'$.state') IN ('Requested','Grant')
                OR json_type(CAST(o.data AS TEXT),'$.state.Sharing') IS NOT NULL
                OR json_type(CAST(o.data AS TEXT),'$.state.Waiting') IS NOT NULL
                OR json_type(CAST(o.data AS TEXT),'$.state.Approving') IS NOT NULL);",
);
