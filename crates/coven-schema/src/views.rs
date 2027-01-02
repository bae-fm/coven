//! Coven's state as the app's SQL reads it (Appendix C.1, api.md E4): views
//! over coven's own tables, so they are true in every transaction that
//! changes those tables, and over the tables of what coven keeps in memory
//! (`MEMORY_TABLES`). App SQL reads them and nothing writes them.
//!
//! Each view reads each of its tables through a column, in a join or a
//! subquery: SQLite names the view to the authorizer for each column the
//! view reads, which is how coven's authorizer tells a read through a view
//! from a read of coven's tables themselves. A table whose columns a statement leaves
//! unused, as in `SELECT count(*) FROM coven_uploads`, SQLite reports with no
//! column and no view; that read is allowed only for a table the same
//! statement reached through a view, so a view never only counts a table's
//! rows.

/// The subquery that reads once, for a view of transfers, what holds each of
/// them, as its phase function takes it: the sync this device runs, the app's
/// pause in the table `$pause`, the network, and the write pause of a
/// self-replacement. `OFFSET 0` keeps SQLite from merging it into the SELECT
/// around it.
macro_rules! transfer_holds {
    ($pause:literal) => {
        concat!(
            "(SELECT r.syncing AS syncing,r.cooling_until AS cooling_until,
                    s.last_pass AS last_pass,z.paused IS NOT NULL AS paused,
                    n.unmetered_only AS unmetered_only,n.metered AS metered,
                    w.paused IS NOT NULL AS keys_changing,n.usable AS usable,
                    h.on_network AS on_network,
                    s.provider IS 'OwnComputer' AS own_computer
                FROM coven_sync_status AS s
                JOIN coven_retry_effect AS r
                JOIN coven_network AS n
                JOIN _coven_network AS h
                LEFT JOIN ",
            $pause,
            " AS z
                LEFT JOIN _coven_write_pause AS w ON w.paused=1
                LIMIT 1 OFFSET 0)"
        )
    };
}

/// What app SQL may read of coven's: these views, the views of the sync this
/// process runs (`sync_status.rs`, `retry_effect.rs`), the files table, the
/// tables coven keeps for the app's triggers to follow
/// (`pins.rs`, `pin_requests.rs`, `moves.rs`, `upload_queue.rs`, `pending.rs`),
/// and the sizes of the store's own files (`local_bytes_schema.rs`).
pub const READABLE: [&str; 33] = [
    crate::FILES,
    "coven_file_reads",
    "coven_user_files",
    "coven_uploads",
    "coven_upload_phases",
    "coven_upload_pause",
    "coven_download_phases",
    "coven_download_pause",
    "coven_transfers",
    "coven_network",
    "coven_sending",
    "coven_downloading",
    "coven_running_download",
    "coven_device_only_placed",
    "coven_pin_downloaded",
    "coven_cache_bytes",
    "coven_library_bytes",
    "coven_archive_bytes",
    crate::UPLOAD_QUEUE,
    crate::PINS,
    crate::PIN_REQUESTS,
    crate::DOWNLOADS,
    crate::MOVES,
    crate::SYNC_STATUS,
    crate::RETRY_EFFECT,
    "coven_sync_state",
    crate::PENDING,
    "coven_invites",
    "coven_operations",
    "coven_members",
    "coven_devices",
    "coven_circles",
    "coven_circle_members",
];

/// What coven keeps in memory for its views to read, each fact by its key
/// (§4): the stored objects this process is sending and those it is
/// downloading whole, each with its uploader; the download it runs; the
/// device's network as it last heard of it, one row
/// from the first it hears; and the sync this process runs, one row from
/// the store's open (`_coven_sync_run`). A store's connections read them as
/// host tables, whose rows this process keeps (`memory_facts.rs`). The text
/// for an app's build script, and a test outside any store, makes them as
/// ordinary tables, empty but for the network's row (`NETWORK_NOT_HEARD_OF`)
/// and the sync run's (`SYNC_NOT_RUN`).
///
/// `_coven_sync_run` says whether a storage location is recorded on this
/// device and this device holds its credentials (`storage`), with the
/// location's `provider` and the `location` itself, with its labels;
/// whether a started connection will plan (`syncing`), whether a failure
/// only new credentials, another start, an iCloud account change, an update or
/// a reset can clear holds
/// every pass (`held`), and when the provider cooldown holding every pass ends
/// (`cooling_until`, milliseconds since the Unix epoch by the store's
/// clock); what the running pass moved last (`moved`); and whether a
/// store-wide worker's panic halted sync until the store reopens (`halted`).
/// A host table checks none of its constraints: the ones here say what its
/// row always holds, and an ordinary table outside a store checks them.
pub const MEMORY_TABLES: [&str; 5] = [
    "CREATE TABLE _coven_sending (
        object BLOB NOT NULL PRIMARY KEY,
        device BLOB NOT NULL
    ) STRICT, WITHOUT ROWID;",
    "CREATE TABLE _coven_downloading (
        object BLOB NOT NULL PRIMARY KEY,
        device BLOB NOT NULL
    ) STRICT, WITHOUT ROWID;",
    "CREATE TABLE _coven_running_download (
        download INTEGER NOT NULL PRIMARY KEY
    ) STRICT;",
    "CREATE TABLE _coven_network (
        id INTEGER PRIMARY KEY NOT NULL,
        usable INTEGER,
        metered INTEGER NOT NULL,
        on_network INTEGER NOT NULL
    ) STRICT;",
    crate::sync_status::RUN_TABLE,
];

/// The network's row outside any store, where no process keeps the tables:
/// no usable network known, none metered, and nothing that says the device is
/// on no network, as a store's row starts.
pub(crate) const NETWORK_NOT_HEARD_OF: &str =
    "INSERT INTO _coven_network(id,usable,metered,on_network) VALUES(1,NULL,0,1);";

pub(crate) const SCHEMA: &str = concat!(
    // Where a read on this device takes each file's bytes from (§17.7), by
    // the file's record: a stored file from the cache or storage, or from the
    // store's own folder on the computer that keeps the store (§20.3), a file on
    // this device only from its bytes here, its original or coven's copy, and
    // a file on another device only from nowhere, since a read of it fails
    // with `DeviceOnly`.
    "CREATE VIEW coven_file_reads(file,source) AS
        SELECT f.id,CASE WHEN coven_file_device(f.coordinates) IS NULL
                THEN CASE WHEN EXISTS(SELECT 1 FROM _coven_keeping WHERE keeping=1)
                     THEN 'stored_here' ELSE 'stored' END
            WHEN coven_file_device(f.coordinates)=_coven_device() THEN 'here' END
        FROM coven_files AS f;",
    // The user's originals this device records, by file: the path, as the
    // operating system's bytes, which `coven_path_text` shows, and the size
    // and exact modification time recorded when each was staged, as whole
    // seconds since the Unix epoch rounded down and the nanoseconds past
    // that second (§17.3). An original kept only for a reset that may
    // bring its record back isn't listed: its file has no record here, or
    // one on another device only (§17.11).
    "CREATE VIEW coven_user_files(file,path,size,modified_seconds,modified_nanos) AS
        SELECT u.file,u.path,u.size,_coven_unix_seconds(u.modified_at),
            _coven_unix_nanos(u.modified_at)
        FROM _coven_user_files AS u
        WHERE NOT EXISTS(SELECT 1 FROM _coven_undoable_files AS k WHERE k.file=u.file)
            OR EXISTS(SELECT 1 FROM main.coven_files AS f WHERE f.id=u.file
                AND coalesce(coven_file_device(f.coordinates)=_coven_device(),1));",
    // The files waiting in this device's upload queue, as `uploads()` lists
    // them, with what each waits for and the bytes the provider confirmed.
    // Files sharing one upload share its place. The pause holds only
    // trailing uploads (§17.4), and so does the setting to move files only
    // on unmetered networks while the network is metered (§17.9). `sending`
    // and the network are this process's (`MEMORY_TABLES`). `move` is the
    // upload's move, for the app to cancel, but never a bound upload's,
    // which can't be cancelled.
    "CREATE VIEW coven_uploads(file,position,paused,metered,retry_at,pending,
            bytes_confirmed,bytes_total,sending,move) AS
        SELECT l.file,u.id,z.paused IS NOT NULL AND u.holds IS NULL,
            w.unmetered_only IS NOT NULL AND n.metered AND u.holds IS NULL,
            _coven_unix_ms(r.not_before),e.value,
            u.bytes_confirmed,u.bytes_total,
            EXISTS(SELECT 1 FROM _coven_sending AS s WHERE s.object=u.object),
            CASE WHEN u.holds IS NULL THEN u.move END
        FROM _coven_upload_files AS l
        JOIN _coven_file_uploads AS u ON u.id=l.upload
        LEFT JOIN _coven_upload_pause AS z
        LEFT JOIN _coven_unmetered_only AS w
        JOIN _coven_network AS n
        LEFT JOIN _coven_retries AS r ON r.upload=u.id
        LEFT JOIN _coven_pending AS e ON e.device=u.device AND e.object=u.object;",
    // What each file in this device's upload queue is doing, as `uploads()`
    // gives each one's phase (§17.9): `_coven_upload_phase` computes it from
    // the facts it reads (`sync_facts.rs`), in sync's own Rust code, as
    // `_coven_sync_state` computes the state. `transfer_holds` reads once
    // what holds every transfer and what holds trailing uploads; each upload
    // adds whether this process sends it, read through `coven_sending` so a
    // live query of this view runs again as a send starts or ends, whether
    // storage holds its bytes, whether it is bound, its retry wait, its own
    // record and its move's, and its original. Files sharing one upload
    // share its phase. `at` is when the wait ends, for a retry as
    // `coven_uploads.retry_at` holds it and for a cooldown as
    // `coven_retry_effect.cooling_until` does. OFFSET 0 keeps SQLite from
    // merging either subquery into the SELECT around it, which would call
    // the function once for each column.
    "CREATE VIEW coven_upload_phases(file,phase,wait,at,pending) AS
        SELECT y.file,y.phase->>'$.phase',y.phase->>'$.wait',
            CASE y.phase->>'$.wait' WHEN 'retrying' THEN y.retry_at
                WHEN 'cooling_down' THEN y.cooling_until END,
            y.phase->>'$.pending'
        FROM (SELECT l.file AS file,_coven_unix_ms(t.not_before) AS retry_at,
                x.cooling_until AS cooling_until,
                _coven_upload_phase(x.syncing,x.cooling_until,x.last_pass,x.paused,
                    x.unmetered_only,x.metered,x.keys_changing,
                    x.usable,x.on_network,x.own_computer,
                    u.id IN (SELECT c.position FROM coven_sending AS c),u.stored,
                    u.holds IS NOT NULL,t.not_before,o.id,o.value,m.id,m.value,
                    u.original) AS phase
            FROM ",
    transfer_holds!("_coven_upload_pause"),
    " AS x
            CROSS JOIN _coven_upload_files AS l
            JOIN _coven_file_uploads AS u ON u.id=l.upload
            LEFT JOIN _coven_retries AS t ON t.upload=u.id
            LEFT JOIN _coven_pending AS o
                ON o.device=u.device AND o.object=u.object
            LEFT JOIN _coven_pending AS m ON m.move=u.move
            LIMIT -1 OFFSET 0) AS y;",
    // What each download the app asked for is doing (§17.8):
    // `_coven_download_phase` computes it from the facts it reads, as
    // `_coven_upload_phase` computes an upload's, and takes what holds every
    // transfer from the same subquery (`transfer_holds`). Each download adds
    // whether this process runs it, its kind and state, its retry wait and its
    // record. `at` is when the wait ends, as in
    // `coven_upload_phases`; `file` is the file its last try failed on, and
    // `files` and `size` count its files and their bytes, whatever became of
    // their records since. `json_each` calls the function once for a
    // download and not once for each column, and a read of one download by
    // its name computes that one alone, whatever the queue's length.
    "CREATE VIEW coven_download_phases(name,kind,position,phase,wait,at,file,pending,
            files,size) AS
        SELECT d.name,d.kind,d.position,y.value->>'$.phase',y.value->>'$.wait',
            CASE y.value->>'$.wait' WHEN 'retrying' THEN _coven_unix_ms(t.not_before)
                WHEN 'cooling_down' THEN x.cooling_until END,
            d.file,y.value->>'$.pending',
            (SELECT count(f.file) FROM _coven_download_files AS f WHERE f.download=d.id),
            (SELECT coalesce(sum(f.size),0) FROM _coven_download_files AS f
                WHERE f.download=d.id)
        FROM ",
    transfer_holds!("_coven_download_pause"),
    " AS x
        CROSS JOIN coven_downloads AS d
        LEFT JOIN _coven_retries AS t ON t.download=d.id
        LEFT JOIN _coven_pending AS e ON e.download=d.id
        CROSS JOIN json_each(json_array(json(
            _coven_download_phase(x.syncing,x.cooling_until,x.last_pass,x.paused,
                x.unmetered_only,x.metered,x.keys_changing,
                x.usable,x.on_network,x.own_computer,
                d.id IN (SELECT c.download FROM _coven_running_download AS c),
                d.kind,d.state,t.not_before,e.id)))) AS y;",
    // Whether the app paused downloads, as `coven_upload_pause` says it of
    // uploads.
    "CREATE VIEW coven_download_pause(paused) AS
        SELECT z.paused IS NOT NULL FROM (SELECT 1) AS one
        LEFT JOIN _coven_download_pause AS z;",
    // Each transfer asked for since transfers of its kind were last idle
    // (§17.8), and whether it finished: `kind` is `upload`, `pin` or `move`,
    // and `name` the upload's file or the download's name.
    "CREATE VIEW coven_transfers(kind,name,finished) AS
        SELECT t.kind,t.name,t.finished FROM _coven_transfers AS t;",
    // Whether the app paused uploads, as one row whether or not anything is
    // queued. The pause table's one row, if any, joins a constant one.
    "CREATE VIEW coven_upload_pause(paused) AS
        SELECT z.paused IS NOT NULL FROM (SELECT 1) AS one
        LEFT JOIN _coven_upload_pause AS z;",
    // The device's network as this process last heard of it
    // (`MEMORY_TABLES`), and the setting that holds transfers on a metered
    // one, as one row (§17.9). The network's one row, which the process puts
    // before any connection reads it, joins the setting's row, if any.
    "CREATE VIEW coven_network(usable,metered,unmetered_only) AS
        SELECT n.usable,n.metered,w.unmetered_only IS NOT NULL
        FROM _coven_network AS n
        LEFT JOIN _coven_unmetered_only AS w;",
    // The queued files this process is sending now, by each upload in
    // flight, each found by its uploader and object: counting a window's or
    // an album's takes a lookup per file. CROSS JOIN keeps SQLite from
    // planning the few files innermost, behind a scan of the queue.
    "CREATE VIEW coven_sending(file,position) AS
        SELECT l.file,u.id
        FROM _coven_sending AS s
        CROSS JOIN _coven_file_uploads AS u ON u.device=s.device AND u.object=s.object
        CROSS JOIN _coven_upload_files AS l ON l.upload=u.id;",
    // The stored files this process is downloading whole now, for a pin or a
    // move to this device, by each download in flight, each found by its
    // stored bytes.
    "CREATE VIEW coven_downloading(file) AS
        SELECT f.file
        FROM _coven_downloading AS d
        CROSS JOIN _coven_stored_files AS f ON f.device=d.device AND f.object=d.object;",
    // The download the app asked for that this process runs now, by its name:
    // one row at most, which a read finds without working out what each other
    // download is doing, as `coven_download_phases` does.
    "CREATE VIEW coven_running_download(name) AS
        SELECT d.name
        FROM _coven_running_download AS c
        CROSS JOIN coven_downloads AS d ON d.id=c.download;",
    // The files of each pin on its way whose whole copy is on this device and
    // waits for the write that pins them all. It reads no count of a copy's
    // bytes, so a live query of it runs again as a file lands and not as its
    // bytes arrive.
    "CREATE VIEW coven_pin_downloaded(file) AS
        SELECT f.file
        FROM _coven_cache_partials AS p
        JOIN _coven_stored_files AS f
            ON f.namespace=p.namespace AND f.object_path=p.object_path
        WHERE p.whole;",
    // Each namespace's cache on this device, in bytes (§17.8): its budget,
    // its chunks and headers (`cached`), which the budget counts, its
    // pinned whole copies (`pinned`), which it doesn't, and the partial
    // downloads that pins left in it (`pinning`), which the cache neither
    // counts nor evicts. Each namespace the app has declared in this store
    // has a row, and a namespace keeps its row when a later version of the
    // app no longer declares it.
    "CREATE VIEW coven_cache_bytes(namespace,budget,cached,pinned,pinning) AS
        SELECT b.namespace,b.budget,b.cached,b.pinned,coalesce(sum(p.size),0)
        FROM _coven_cache_budgets AS b
        LEFT JOIN _coven_cache_partials AS p ON p.namespace=b.namespace
        GROUP BY b.namespace;",
    // The operations the app's writes journaled, in the order they were
    // journaled, each until the app acknowledges its outcome: `kind` as
    // coven-sync names it, and `outcome` NULL while it runs, then how it
    // ended, encoded in the outcome type of its kind (`ListedOutcome`).
    // `outcome_kind` names the outcome's variant in snake case, as that type
    // names it, and is NULL while the operation runs; `account` is the
    // address a sharing refusal names, NULL for every other outcome.
    "CREATE VIEW coven_operations(operation,kind,outcome,outcome_kind,account) AS
        SELECT a.operation,a.kind,a.outcome,
            _coven_variant_kind(CAST(a.outcome AS TEXT)),
            json_extract(CAST(a.outcome AS TEXT),'$.SharingRefused.account')
        FROM _coven_app_operations AS a;",
    // Every member this device's applied slots name, former ones included,
    // with their public keys and how they reach storage: the account or the
    // S3 key id the stored access names, whichever it is.
    "CREATE VIEW coven_members(member,role,removed,is_self,signing,sealing,account,
            access_key_id) AS
        SELECT m.member,m.role,m.removed,d.device IS NOT NULL,m.signing,m.sealing,
            json_extract(CAST(m.access AS TEXT),'$.ProviderAccount'),
            json_extract(CAST(m.access AS TEXT),'$.S3AccessKey.access_key_id')
        FROM _coven_members AS m
        LEFT JOIN _coven_devices AS d ON d.member=m.member AND d.device=_coven_device();",
    // Every device a member registered. `keeps_store` is 1 for the device on
    // the computer that keeps the store, which nobody can remove, nor its
    // member (§10.1).
    "CREATE VIEW coven_devices(device,member,name,state,is_self,keeps_store) AS
        SELECT d.device,d.member,d.name,d.state,d.device=_coven_device(),d.keeps_store
        FROM _coven_devices AS d;",
    // The circles this device's member is in, as `Circles::list()` lists
    // them: a deleted circle isn't listed.
    "CREATE VIEW coven_circles(circle,name) AS
        SELECT c.circle,c.name
        FROM _coven_devices AS me
        JOIN _coven_circle_members AS m ON m.member=me.member
        JOIN _coven_circles AS c ON c.circle=m.circle
        LEFT JOIN _coven_circle_deletions AS x ON x.circle=c.circle
        WHERE me.device=_coven_device() AND x.circle IS NULL;",
    // Each circle's members who remain in the store, as
    // `Circles::members()` lists them: none for a deleted circle.
    "CREATE VIEW coven_circle_members(circle,member,is_self) AS
        SELECT m.circle,m.member,me.device IS NOT NULL
        FROM _coven_circle_members AS m
        JOIN _coven_members AS s ON s.member=m.member
        LEFT JOIN _coven_circle_deletions AS x ON x.circle=m.circle
        LEFT JOIN _coven_devices AS me ON me.member=m.member AND me.device=_coven_device()
        WHERE s.removed=0 AND x.circle IS NULL;",
);
