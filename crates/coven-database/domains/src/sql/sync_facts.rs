//! What the sync state is computed from (§19.1, api.md E5), read in one
//! committed snapshot by one list of SQL expressions (`facts!`):
//! `coven_sync_status`'s row, whether sync runs and the cooldown
//! `coven_retry_effect` holds, the send queue, the bound uploads (the uploads
//! a write waits for, each with its retry wait and record), and the pending
//! records the state reads. The `coven_sync_state` view passes them to
//! `_coven_sync_state` as its arguments (`sync_functions.rs`), and coven
//! reads them as a row where sync computes the state in Rust: a closed
//! store's state, and each upload's phase (`QueueFacts`). Both decode them
//! with `SyncFacts::decode`. Sync computes the state; this module reads
//! what sync needs. The `coven_upload_phases` view passes each upload's own
//! facts to `_coven_upload_phase` in the same way (`UploadPhaseFacts`), and
//! `coven_download_phases` each download's to `_coven_download_phase`
//! (`DownloadPhaseFacts`).
//!
//! A trailing upload, a download and a pin coven keeps are not sync's: this
//! module reads no upload of theirs and no record about them, and the state
//! never sees them (§17.4, §19.1). Which upload is bound comes from the
//! queue's own column (`holds`), and the read leaves a record out when its
//! row names such an upload, a download or a pin, or a move none of whose
//! uploads is bound. Nor does the state read the pauses, the network or a
//! self-replacement's write pause: an upload's phase and a download's read
//! them beside the facts (`TransferHolds`).
//!
//! A live query over these facts runs again whenever one of them changes:
//! `facts!` reads the files in flight through `coven_sending`, the view
//! that a transfer's start and end change (`transfers_in_flight.rs`). `facts!` reads each
//! table through a column and never only counts its rows, so that SQLite
//! names the view to the authorizer for each read the view makes
//! (`internal_schema_views.rs`).

use coven_database_base::internal_schema::sync_status::FactValues;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_schema::facts;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How many expressions `facts!` lists: the arguments `_coven_sync_state`
/// takes.
pub const FACTS: i32 = 15;

/// The facts in one row.
pub const READ: &str =
    concat!("SELECT ", facts!(), " FROM coven_sync_status AS s JOIN coven_retry_effect AS r");

/// What the sync state is computed from, in one committed snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct SyncFacts<P> {
    /// What the sync loop knows: `coven_sync_status`'s row.
    pub row: coven_database_base::SyncStatusRow,
    /// Whether a started connection will plan, and the cooldown holding
    /// every request, as `coven_retry_effect` holds them.
    pub sync: coven_database_base::RetrySync,
    /// What the send queue and the upload queue hold (`UnsentWork`): a
    /// write waits when it counts one.
    pub unsent: crate::UnsentWork,
    /// The bound uploads the state can show, in queue order: the first one
    /// sending, the first queued one (neither sending nor stored) with no
    /// record and none waiting out a retry, the first with no record that
    /// does, and every one with a record. The state shows the first
    /// candidate of the highest rank, so no other upload changes it: later
    /// sending ones tie with the first, a later queued one ties with the
    /// first of its kind (syncing for its turn, waiting for its retry), and a
    /// stored one names none.
    pub uploads: Vec<UploadFacts<P>>,
    /// Whether the upload queue holds a bound upload with bytes to send,
    /// whether `uploads` lists it or not.
    pub queued: bool,
    /// The pending records the state reads, each with its position in
    /// `coven_pending`, in the order they arose: every one but those about a
    /// trailing upload, a download, a pin coven keeps or a move of trailing
    /// uploads alone.
    pub records: Vec<(i64, P)>,
    /// When the sync scope's backoff ends, if a failed pass armed one
    /// (§6.7): the next try of a pass or of a slot's application.
    pub pass_retry: Option<SystemTime>,
    /// When each journal operation's own backoff ends: the next try of
    /// coven's own operation a failed pass names.
    pub operation_retries: Vec<(coven_database_base::OperationId, SystemTime)>,
    /// When the backoff of each audience that waits for a missing object ends,
    /// by the position of its pending record (§18.3).
    pub audience_retries: Vec<(i64, SystemTime)>,
}

/// One bound upload in the queue, as the sync state reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct UploadFacts<P> {
    /// This process is sending it now.
    pub sending: bool,
    /// Storage holds its bytes; it waits for the rest of its move.
    pub stored: bool,
    /// Its last attempt failed, and it retries then (§6.7).
    pub retry_at: Option<SystemTime>,
    /// Its own pending record, if it has one.
    pub record: Option<P>,
}

/// What holds transfers and not the sync state: an upload's phase and a
/// download's read them beside the facts (§17.4, §17.8, §17.9, §12.3). The
/// device being offline holds every transfer. The rest hold trailing uploads,
/// and no bound one. Of the downloads, the pause holds each, a metered network
/// holds a pin, and a self-replacement holds a move to this device.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransferHolds {
    /// Whether the platform says that the device can't reach storage (§6.7).
    pub offline: bool,
    /// Whether the app paused trailing uploads, or downloads.
    pub paused: bool,
    /// Whether the app moves files only on unmetered networks.
    pub unmetered_only: bool,
    /// Whether the device's network is metered, as the store's watch last
    /// said.
    pub metered: bool,
    /// Whether a self-replacement of this member's keys pauses writes
    /// (§12.3).
    pub keys_changing: bool,
}

/// One listed upload as `facts!` gives it.
type ListedUpload = (i64, i64, i64, Option<i64>, Option<u32>, Option<i64>);

impl<P: coven_database_base::PendingValue + Clone> SyncFacts<P> {
    /// The facts from `facts!`'s values, as a row or a call's arguments hold
    /// them. A value that doesn't decode is `DamagedDatabase`, and an upload's
    /// record that isn't among the records an invariant failure.
    pub(crate) fn decode(values: &impl FactValues) -> Result<Self, DbError> {
        let row = coven_database_base::internal_schema::sync_status::decode(values, 0)?;
        let sync = coven_database_base::internal_schema::retry_effect::sync(
            values.get(5)?,
            values.get(6)?,
        )?;
        let count = |index| {
            u64::try_from(values.get::<i64>(index)?).map_err(|_negative| DbError::DamagedDatabase)
        };
        let unsent = crate::UnsentWork { writes: count(7)?, files: count(8)? };
        let records: Vec<(i64, P, Option<String>)> = json(&values.get::<String>(11)?)?;
        let records: Vec<(i64, P)> = records
            .into_iter()
            .map(|(position, record, cause)| (position, record.with_cause(cause)))
            .collect();
        let by_position: BTreeMap<i64, &P> =
            records.iter().map(|(position, record)| (*position, record)).collect();
        let uploads = json::<Vec<ListedUpload>>(&values.get::<String>(10)?)?
            .into_iter()
            .map(|(_id, stored, sending, seconds, nanos, position)| {
                let record = position
                    .map(|position| {
                        by_position.get(&position).map(|record| (*record).clone()).ok_or(
                            DbError::Invariant {
                                what: "an upload's record is among the pending records",
                            },
                        )
                    })
                    .transpose()?;
                let retry_at = match (seconds, nanos) {
                    (Some(seconds), Some(nanos)) => Some(unix_time(seconds, nanos)?),
                    (None, None) => None,
                    _ => return Err(DbError::DamagedDatabase),
                };
                Ok(UploadFacts { sending: sending != 0, stored: stored != 0, retry_at, record })
            })
            .collect::<Result<_, DbError>>()?;
        let operation_retries = json::<Vec<(i64, i64, u32)>>(&values.get::<String>(13)?)?
            .into_iter()
            .map(|(operation, seconds, nanos)| {
                Ok((coven_database_base::OperationId(operation), unix_time(seconds, nanos)?))
            })
            .collect::<Result<_, DbError>>()?;
        let audience_retries = json::<Vec<(i64, i64, u32)>>(&values.get::<String>(14)?)?
            .into_iter()
            .map(|(position, seconds, nanos)| Ok((position, unix_time(seconds, nanos)?)))
            .collect::<Result<_, DbError>>()?;
        Ok(Self {
            row,
            sync,
            unsent,
            uploads,
            queued: values.get(9)?,
            records,
            pass_retry: values
                .get::<Option<Vec<u8>>>(12)?
                .as_deref()
                .map(coven_database_base::user_file::decode_time)
                .transpose()?,
            operation_retries,
            audience_retries,
        })
    }
}

impl TransferHolds {
    /// The holds from the values at `first` and the six after it, as
    /// `coven_upload_phases` and `coven_download_phases` pass them: the pause,
    /// the setting to move files only on unmetered networks, whether the
    /// network is metered, whether a self-replacement pauses writes, whether
    /// the network is usable, whether the device is on one, and whether a
    /// computer of the person's keeps the store.
    fn decode(values: &impl FactValues, first: usize) -> Result<Self, DbError> {
        Ok(Self {
            paused: values.get(first)?,
            unmetered_only: values.get(first + 1)?,
            metered: values.get(first + 2)?,
            keys_changing: values.get(first + 3)?,
            offline: coven_foundation::network_watch::offline(
                values.get(first + 4)?,
                values.get(first + 5)?,
                values.get(first + 6)?,
            ),
        })
    }
}

/// The value a JSON array of `facts!` holds.
fn json<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, DbError> {
    serde_json::from_str(text).map_err(|_damaged| DbError::DamagedDatabase)
}

/// The time `seconds` and `nanos` name, as `unix_seconds_and_nanos` splits
/// it: whole seconds since the Unix epoch, rounded down, and the nanoseconds
/// past that second.
fn unix_time(seconds: i64, nanos: u32) -> Result<SystemTime, DbError> {
    let whole = Duration::from_secs(seconds.unsigned_abs());
    let second =
        if seconds >= 0 { UNIX_EPOCH.checked_add(whole) } else { UNIX_EPOCH.checked_sub(whole) };
    second
        .and_then(|second| second.checked_add(Duration::from_nanos(u64::from(nanos))))
        .filter(|_| nanos < 1_000_000_000)
        .ok_or(DbError::DamagedDatabase)
}

/// Read the facts in the caller's snapshot.
pub fn read<P: coven_database_base::PendingValue + Clone>(
    db: &StoreSql,
) -> Result<SyncFacts<P>, DbError> {
    db.query_row(READ, [], |row| Ok(SyncFacts::decode(row)))?
}

/// What the phase of each upload in the queue is computed from (§17.9, api.md
/// E7): the facts the sync state reads, what else holds transfers, the
/// whole queue, and what is recorded about each upload, in one committed
/// snapshot.
#[derive(Clone, Debug)]
pub struct QueueFacts<P> {
    /// What the sync state is computed from.
    pub sync: SyncFacts<P>,
    /// What holds transfers beside them.
    pub holds: TransferHolds,
    /// The queue as the app observes it, every file in it.
    pub queue: crate::UploadQueueState,
    /// What is recorded about each upload in the queue, by queue id.
    pub recorded: Vec<UploadRecords<P>>,
}

/// What is recorded about one queued upload.
#[derive(Clone, Debug)]
pub struct UploadRecords<P> {
    /// The upload's queue id.
    pub upload: i64,
    /// The path of the user's original it uploads, if it uploads one.
    pub original: Option<std::path::PathBuf>,
    /// The record about the upload's stored bytes, if it has one.
    pub own: Option<P>,
    /// The record about the move the upload belongs to, if it has one: it
    /// names an original, which may be this upload's or a sibling's.
    pub moving: Option<P>,
}

/// How many values `_coven_upload_phase` takes, in the order
/// `UploadPhaseFacts::decode` reads them: whether sync runs and its
/// cooldown, as `coven_retry_effect` holds them; how the last pass ended, as
/// `coven_sync_status` holds it; the pause, the setting to move files only
/// on unmetered networks, whether the network is metered, whether a
/// self-replacement pauses writes, whether the network is usable, whether the
/// device is on one and whether the person's own computer keeps the store;
/// whether this process sends the upload,
/// whether storage holds its bytes and whether it is bound; when its retry
/// wait ends, as `_coven_retries` stores it; the position and value of its
/// own pending record and of its move's; and the path of the original it
/// uploads, as `_coven_file_uploads` stores it.
pub const UPLOAD_PHASE_FACTS: i32 = 19;

/// What one upload's phase is computed from (§17.9, api.md E4), as
/// `coven_upload_phases` passes it to `_coven_upload_phase` for each upload
/// in this device's queue, in one committed snapshot: what holds every
/// transfer, what holds some, and the upload's own facts.
#[derive(Clone, Debug)]
pub struct UploadPhaseFacts<P> {
    /// Whether a started connection will plan, and the cooldown holding
    /// every request.
    pub sync: coven_database_base::RetrySync,
    /// How the last pass ended, as sync encodes it; none until a pass ends
    /// on this device.
    pub last_pass: Option<Vec<u8>>,
    /// What holds transfers beside them.
    pub holds: TransferHolds,
    /// This process is sending it now.
    pub sending: bool,
    /// Storage holds its bytes; it waits for the rest of its move.
    pub stored: bool,
    /// A bound reference's, which the pause, a metered network and a
    /// self-replacement don't hold (§17.4).
    pub bound: bool,
    /// Its last attempt failed, and it retries then (§6.7).
    pub retry_at: Option<SystemTime>,
    /// The record about its stored bytes, with its position in
    /// `coven_pending`, if it has one.
    pub own: Option<(i64, P)>,
    /// The record about its move, with its position, if it has one: it
    /// names an original, which may be this upload's or a sibling's.
    pub moving: Option<(i64, P)>,
    /// The path of the user's original it uploads, if it uploads one.
    pub original: Option<std::path::PathBuf>,
}

impl<P: coven_database_base::PendingValue> UploadPhaseFacts<P> {
    /// The facts from the values `coven_upload_phases` passes, in the order
    /// `UPLOAD_PHASE_FACTS` lists them. A value that doesn't decode is
    /// `DamagedDatabase`, and a record that doesn't decode `StateEncoding`.
    pub(crate) fn decode(values: &impl FactValues) -> Result<Self, DbError> {
        let record = |first: usize| -> Result<Option<(i64, P)>, DbError> {
            match (values.get::<Option<i64>>(first)?, values.get::<Option<Vec<u8>>>(first + 1)?) {
                (Some(position), Some(value)) => Ok(Some((
                    position,
                    serde_json::from_slice(&value).map_err(DbError::StateEncoding)?,
                ))),
                (None, None) => Ok(None),
                _ => Err(DbError::DamagedDatabase),
            }
        };
        Ok(Self {
            sync: coven_database_base::internal_schema::retry_effect::sync(
                values.get(0)?,
                values.get(1)?,
            )?,
            last_pass: values.get(2)?,
            holds: TransferHolds::decode(values, 3)?,
            sending: values.get(10)?,
            stored: values.get(11)?,
            bound: values.get(12)?,
            retry_at: values
                .get::<Option<Vec<u8>>>(13)?
                .as_deref()
                .map(coven_database_base::user_file::decode_time)
                .transpose()?,
            own: record(14)?,
            moving: record(16)?,
            original: values
                .get::<Option<Vec<u8>>>(18)?
                .map(coven_database_base::user_file::decode_path)
                .transpose()?,
        })
    }
}

/// How many values `_coven_download_phase` takes, in the order
/// `DownloadPhaseFacts::decode` reads them: the ten that every upload's phase
/// starts with, with the pause of downloads; whether this process runs the
/// download; its kind and state, as `coven_downloads` stores them; when its
/// retry wait ends; and the position of its pending record.
pub const DOWNLOAD_PHASE_FACTS: i32 = 15;

/// What one download's phase is computed from (§17.8, api.md E8), as
/// `coven_download_phases` passes it to `_coven_download_phase`, in one
/// committed snapshot.
#[derive(Clone, Debug)]
pub struct DownloadPhaseFacts {
    /// Whether a started connection will plan, and the cooldown holding
    /// every request.
    pub sync: coven_database_base::RetrySync,
    /// How the last pass ended, as sync encodes it; none until a pass ends
    /// on this device.
    pub last_pass: Option<Vec<u8>>,
    /// What holds downloads.
    pub holds: TransferHolds,
    /// This process runs it now.
    pub running: bool,
    /// What it does with its files.
    pub kind: crate::DownloadKind,
    /// What its last try left.
    pub state: crate::DownloadState,
    /// When its next try is due, if its last try armed a wait (§6.7).
    pub retry_at: Option<SystemTime>,
    /// The position in `coven_pending` of the record its last try left.
    pub pending: Option<i64>,
}

impl DownloadPhaseFacts {
    /// The facts from the values `coven_download_phases` passes, in the order
    /// `DOWNLOAD_PHASE_FACTS` lists them. A value that doesn't decode is
    /// `DamagedDatabase`.
    pub(crate) fn decode(values: &impl FactValues) -> Result<Self, DbError> {
        Ok(Self {
            sync: coven_database_base::internal_schema::retry_effect::sync(
                values.get(0)?,
                values.get(1)?,
            )?,
            last_pass: values.get(2)?,
            holds: TransferHolds::decode(values, 3)?,
            running: values.get(10)?,
            kind: values.get(11)?,
            state: values.get(12)?,
            retry_at: values
                .get::<Option<Vec<u8>>>(13)?
                .as_deref()
                .map(coven_database_base::user_file::decode_time)
                .transpose()?,
            pending: values.get(14)?,
        })
    }
}

/// Read the facts, what else holds transfers, and the queue with what is
/// recorded about each upload, in the caller's snapshot.
pub fn read_queue<P: coven_database_base::PendingValue + Clone>(
    db: &StoreSql,
) -> Result<QueueFacts<P>, DbError> {
    let records: BTreeMap<i64, P> =
        coven_database_base::pending::positioned::<P>(db)?.into_iter().collect();
    let recorded = db
        .query(
            "SELECT u.id,u.original,o.id,m.id FROM _coven_file_uploads AS u
             LEFT JOIN _coven_pending AS o
                 ON o.device=u.device AND o.object=u.object
             LEFT JOIN _coven_pending AS m ON m.move=u.move
             ORDER BY u.id",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<Vec<u8>>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            },
        )?
        .into_iter()
        .map(|(upload, original, own, moving)| {
            let find = |position: Option<i64>| {
                position
                    .map(|position| {
                        records.get(&position).cloned().ok_or(DbError::Invariant {
                            what: "an upload's record is among the pending records",
                        })
                    })
                    .transpose()
            };
            Ok(UploadRecords {
                upload,
                original: original.map(coven_database_base::user_file::decode_path).transpose()?,
                own: find(own)?,
                moving: find(moving)?,
            })
        })
        .collect::<Result<_, DbError>>()?;
    let holds = db.query_row(
        "SELECT p.paused,n.unmetered_only,n.metered,
             EXISTS(SELECT 1 FROM _coven_write_pause WHERE paused=1),
             n.usable,h.on_network,s.provider IS 'OwnComputer'
         FROM coven_upload_pause AS p JOIN coven_network AS n
         JOIN _coven_network AS h JOIN coven_sync_status AS s",
        [],
        |row| Ok(TransferHolds::decode(row, 0)),
    )??;
    Ok(QueueFacts { sync: read(db)?, holds, queue: crate::files::file_queue::state(db)?, recorded })
}

#[cfg(test)]
#[path = "sync_facts_tests.rs"]
mod tests;
