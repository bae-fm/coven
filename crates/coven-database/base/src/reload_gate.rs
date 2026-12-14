//! Write gates for audiences whose replacement data has not committed.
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
    db.execute(
        "INSERT INTO _coven_data_reloads(audience,subject) VALUES(?1,?2)
         ON CONFLICT(audience) DO UPDATE SET subject=excluded.subject,marker=NULL",
        params![audience, subject],
    )?;
    crate::pending::save(db, call, &record)
}

/// `audience` waits for its rebuild, which runs under the migration write
/// `marker` (§18.3): the write gate and the waiting record are one row, so
/// they are cleared together.
pub fn require_rebuild<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    marker: coven_merge::WriteId,
) -> Result<(), DbError> {
    require_reload::<P>(db, call, audience)?;
    db.execute(
        "UPDATE _coven_data_reloads SET marker=?2 WHERE audience=?1",
        params![audience, coven_format::merge_fields::encode_write_id(&marker)?],
    )?;
    Ok(())
}

/// A breaking migration made `marker`: every rebuild waiting runs under it
/// instead, since its run now reaches that migration's version, and the
/// marker has read through every slot applied before it (§18.4).
pub fn follow(db: &StoreSql, marker: coven_merge::WriteId) -> Result<(), DbError> {
    for audience in rebuilding(db)?.into_keys() {
        db.execute(
            "UPDATE _coven_data_reloads SET marker=?2 WHERE audience=?1",
            params![audience, coven_format::merge_fields::encode_write_id(&marker)?],
        )?;
    }
    Ok(())
}

/// Every audience waiting for its rebuild, with the migration write its
/// rebuild runs under.
pub fn rebuilding(
    db: &StoreSql,
) -> Result<std::collections::BTreeMap<Audience, coven_merge::WriteId>, DbError> {
    Ok(db
        .query(
            "SELECT audience,marker FROM _coven_data_reloads WHERE marker IS NOT NULL",
            [],
            |r| {
                Ok((
                    crate::write_encoding::audience(r, 0)?,
                    crate::write_encoding::decoded(coven_format::merge_fields::decode_write_id(
                        &r.get::<_, Vec<u8>>(1)?,
                    ))?,
                ))
            },
        )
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
        db.execute("DELETE FROM _coven_data_reloads WHERE audience=?1", [audience])?;
        Ok(())
    })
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
    db.execute_batch("INSERT INTO _coven_data_reloads(audience,subject) SELECT 'audience_' || i,key FROM fixture;")
        .unwrap();
}
