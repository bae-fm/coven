//! Write gates for audiences whose replacement data has not committed.
use crate::retry::{RetrySubject, RetryWait};
use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::{DbError, PendingValue};
use coven_merge::Audience;
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// Mark `audience` as needing a reload, and save `record` of it.
pub fn require_reload<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
) -> Result<(), DbError> {
    let record = P::reload(audience.clone());
    let subject = crate::pending::SubjectKey::of(record.subject())?;
    clear_retry(db, audience)?;
    db.execute(
        "INSERT INTO _coven_data_reloads(audience,subject,rebuild) VALUES(?1,?2,0)
         ON CONFLICT(audience) DO UPDATE SET subject=excluded.subject,rebuild=0,marker=NULL,failed=NULL,waiting=NULL,attempted=NULL",
        params![audience, subject],
    )?;
    crate::pending::save(db, call, &record)
}

/// `audience` waits for its rebuild, whose first step runs under the migration
/// write `marker`, or under none yet while this device isn't registered (§18.3):
/// the write gate and the waiting record are one row, so they are cleared
/// together.
pub fn require_rebuild<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    marker: Option<coven_merge::WriteId>,
) -> Result<(), DbError> {
    require_reload::<P>(db, call, audience)?;
    db.execute(
        "UPDATE _coven_data_reloads SET rebuild=1,marker=?2 WHERE audience=?1",
        params![
            audience,
            marker
                .map(|marker| coven_format::merge_fields::encode_write_id(&marker))
                .transpose()?
        ],
    )?;
    Ok(())
}

/// The rebuild of `audience` whose last step runs under the migration write
/// `last` can't run over the rows that landed: `record` says so in place of the
/// waiting record, until `retry_rebuilds` or another wait (§18.3).
pub fn fail_rebuild<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    last: coven_merge::WriteId,
    record: &P,
) -> Result<(), DbError> {
    clear_retry(db, audience)?;
    let waiting =
        serde_json::to_vec(&P::reload(audience.clone())).map_err(DbError::StateEncoding)?;
    let failed = db.execute(
        "UPDATE _coven_data_reloads SET failed=?2,waiting=?3,attempted=NULL
         WHERE audience=?1 AND marker IS NOT NULL AND failed IS NULL",
        params![audience, coven_format::merge_fields::encode_write_id(&last)?, waiting],
    )?;
    if failed != 1 {
        return Err(DbError::Invariant { what: "a rebuild that failed was waiting" });
    }
    crate::pending::save(db, call, record)
}

/// One audience's load or rebuild failed: `record` says why in place of the
/// record it had, `attempted` is what the attempt read, and `wait` the backoff
/// of a missing object, which other failures have none of (§18.3).
pub fn keep_back<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    attempted: &[u8],
    record: &P,
    wait: Option<&RetryWait>,
) -> Result<(), DbError> {
    let id = db
        .query(
            "UPDATE _coven_data_reloads SET attempted=?2 WHERE audience=?1 AND rebuild=1 RETURNING id",
            params![audience, attempted],
            |r| r.get::<_, i64>(0),
        )?
        .pop()
        .ok_or(DbError::Invariant { what: "an audience that failed was waiting" })?;
    crate::retry::save_failure(db, call, record, RetrySubject::Audience(id), wait)
}

/// An audience that waits for its data: the id its backoff is kept under, and
/// what its last failed attempt read, if one failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptAudience {
    /// The id of its wait.
    pub id: i64,
    /// What the failed attempt read.
    pub attempted: Option<Vec<u8>>,
}

/// Every audience waiting for its rebuild, with what is kept of a failed
/// attempt.
pub fn kept_audiences(
    db: &StoreSql,
) -> Result<std::collections::BTreeMap<Audience, KeptAudience>, DbError> {
    Ok(db
        .query("SELECT audience,id,attempted FROM _coven_data_reloads WHERE rebuild=1", [], |r| {
            let kept = KeptAudience { id: r.get(1)?, attempted: r.get(2)? };
            Ok((crate::write_encoding::audience(r, 0)?, kept))
        })
        .map(|rows| rows.into_iter().collect())?)
}

/// A reset cleared every pending record: forget what each failed attempt read,
/// with its backoff, so each audience that still waits is attempted again
/// (§19.4).
pub fn forget_failures(db: &StoreSql) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_retries WHERE audience IS NOT NULL", [])?;
    db.execute("UPDATE _coven_data_reloads SET attempted=NULL WHERE attempted IS NOT NULL", [])?;
    Ok(())
}

/// End the backoff of `audience`'s wait, if it has one.
fn clear_retry(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    let id = db
        .query("SELECT id FROM _coven_data_reloads WHERE audience=?1", [audience], |r| {
            r.get::<_, i64>(0)
        })?
        .pop();
    if let Some(id) = id {
        crate::retry::clear(db, RetrySubject::Audience(id))?;
    }
    Ok(())
}

/// The store opens: each rebuild that couldn't run can be tried again, since the
/// app may have other migrations now (§18.3).
pub fn retry_rebuilds(db: &StoreSql) -> Result<(), DbError> {
    crate::pending::restore_waiting_rebuilds(db)?;
    db.execute(
        "UPDATE _coven_data_reloads SET failed=NULL,waiting=NULL WHERE failed IS NOT NULL",
        [],
    )?;
    Ok(())
}

/// An audience's wait for its rebuild.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RebuildWait {
    /// The migration write its first step runs under: none while this device
    /// isn't registered.
    pub marker: Option<coven_merge::WriteId>,
    /// The migration write its last step ran under when it couldn't run.
    pub failed: Option<coven_merge::WriteId>,
}

/// Every audience waiting for its rebuild.
pub fn rebuilding(
    db: &StoreSql,
) -> Result<std::collections::BTreeMap<Audience, RebuildWait>, DbError> {
    let write = |bytes: Option<Vec<u8>>| {
        bytes
            .map(|bytes| {
                crate::write_encoding::decoded(coven_format::merge_fields::decode_write_id(&bytes))
            })
            .transpose()
    };
    Ok(db
        .query("SELECT audience,marker,failed FROM _coven_data_reloads WHERE rebuild=1", [], |r| {
            let wait = RebuildWait { marker: write(r.get(1)?)?, failed: write(r.get(2)?)? };
            Ok((crate::write_encoding::audience(r, 0)?, wait))
        })
        .map(|rows| rows.into_iter().collect())?)
}

/// The audience no longer waits for a reload, with its pending record: its
/// selected data has committed, so writes into it may proceed, or this device
/// no longer reads it.
pub fn clear_reload(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    crate::pending::pending_change(db, || {
        let subject = db
            .query("SELECT subject FROM _coven_data_reloads WHERE audience=?1", [audience], |r| {
                r.get::<_, crate::pending::SubjectKey>(0)
            })?
            .pop();
        if let Some(subject) = subject {
            crate::pending::clear_key(db, &subject)?;
        }
        clear_retry(db, audience)?;
        db.execute("DELETE FROM _coven_data_reloads WHERE audience=?1", [audience])?;
        Ok(())
    })
}

/// Whether any audience waits for a reload, and so refuses writes.
pub fn any_reloading(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_data_reloads)", [], |r| r.get(0))?)
}

/// Every audience waiting for a reload.
pub fn reloading_audiences(db: &StoreSql) -> Result<BTreeSet<Audience>, DbError> {
    Ok(db
        .query("SELECT audience FROM _coven_data_reloads", [], |r| {
            crate::write_encoding::audience(r, 0)
        })?
        .into_iter()
        .collect())
}

/// Whether `audience` is reloading.
pub fn reloading(db: &StoreSql, audience: &Audience) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_data_reloads WHERE audience=?1)",
        [audience],
        |r| r.get(0),
    )?)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_data_reloads(audience,subject,rebuild) SELECT 'audience_' || i,key,0 FROM fixture;")
        .unwrap();
}
