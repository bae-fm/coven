//! Snapshot projection of counted rows, independent of queued local originals.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::decoded;
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{
    authorship::Creation,
    loss::Loss,
    merge_fields,
    next_file::EarlierSnapshot,
    snapshot_rows::{ListedRow, MergeRow},
};
use coven_merge::{Audience, RowId};

/// Each counted row of `audience` that [`gather`] listed.
pub fn rows<E: From<DbError>>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    mut visit: impl FnMut(MergeRow) -> Result<(), E>,
) -> Result<(), E> {
    let store = crate::merge::merge_store::MergeStore::from_schema(db, call, &schema.schema)
        .without_row_cache();
    db.for_each("SELECT table_name,key FROM temp._coven_snapshot_listed l
         WHERE EXISTS(SELECT 1 FROM _coven_rows r WHERE r.audience=?1 AND r.table_name=l.table_name AND r.key=l.key)
            OR EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.audience=?1 AND p.table_name=l.table_name AND p.key=l.key)
         ORDER BY table_name,key",[audience],|r| hosted(|| {
        let id=RowId {table:r.get(0).map_err(DbError::from)?,key:r.get(1).map_err(DbError::from)?,audience:audience.clone()};
        let state=crate::history::published::counted_state(db,&store,&id)?;
        if state.generations().is_empty() {return Ok(());}
        visit(MergeRow {state})
    })).map_err(Hosted::into_inner)
}

/// Gather what the writer of a snapshot file works out before it writes a
/// record, in temporary tables that [`forget_gathered`] drops. Returns the slot
/// that the file starts after: 0 for a whole one, which is each file without an
/// `earlier` snapshot (§16.2).
///
/// The first has each counted loss of `audience` that a load can't work out:
/// the stored ones, but for the kept rows, whose losses are the kept ones, for
/// the queue's (`loss_record::queued`), under whatever name their tables had,
/// and for the rows that removal rules take out now, which a load judges
/// itself (coven.md §16.5). The second lists the file's rows: each one that has a
/// record in a whole file, or else each one that a slot after `after` could have
/// changed. The first has the losses of those rows alone.
pub fn gather(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    earlier: Option<&EarlierSnapshot>,
) -> Result<u64, DbError> {
    db.batch(
        "CREATE TEMP TABLE _coven_snapshot_listed (
        table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(table_name,key)) WITHOUT ROWID;",
    )?;
    gather_losses(db, call, audience)?;
    let after = match earlier {
        Some(earlier) => earlier.next_after(
            count_changed(db, audience, earlier.covers)?,
            count_made(db, audience, earlier.whole().through)?,
        ),
        None => 0,
    };
    if after == 0 {
        list_rows(db, audience)?;
        return Ok(0);
    }
    db.execute(
        "INSERT INTO temp._coven_snapshot_listed
             SELECT table_name,key FROM _coven_changed_rows WHERE audience=?1 AND slot>?2",
        sqlive::rusqlite::params![audience, after.to_be_bytes()],
    )?;
    db.execute(
        "DELETE FROM temp._coven_snapshot_losses AS lost WHERE NOT EXISTS(SELECT 1 FROM temp._coven_snapshot_listed l WHERE l.table_name=lost.table_name AND l.key=lost.key)",
        [],
    )?;
    Ok(after)
}

/// How many rows of `audience` a slot after `after` could have changed.
fn count_changed(db: &StoreSql, audience: &Audience, after: u64) -> Result<u64, DbError> {
    Ok(db.query_row(
        "SELECT count(*) FROM _coven_changed_rows WHERE audience=?1 AND slot>?2",
        sqlive::rusqlite::params![audience, after.to_be_bytes()],
        |r| r.get::<_, i64>(0),
    )? as u64)
}

/// How many rows of `audience` the slots after `after` made. It reads the rows
/// that those slots could have changed, and none of the others.
fn count_made(db: &StoreSql, audience: &Audience, after: u64) -> Result<u64, DbError> {
    Ok(db.query_row(
        "SELECT count(*) FROM _coven_changed_rows m WHERE m.audience=?1 AND m.slot>?2
             AND EXISTS(SELECT 1 FROM _coven_rows r WHERE r.audience=m.audience AND r.table_name=m.table_name AND r.key=m.key)
             AND NOT EXISTS(SELECT 1 FROM _coven_rows r CROSS JOIN _coven_writes w ON w.id=r.write_id
                 WHERE r.audience=m.audience AND r.table_name=m.table_name AND r.key=m.key AND w.slot<=?2)",
        sqlive::rusqlite::params![audience, after.to_be_bytes()],
        |r| r.get::<_, i64>(0),
    )? as u64)
}

/// Pass each loss that [`gather`] found to `visit`.
pub fn losses<E: From<DbError>>(
    db: &StoreSql,
    audience: &Audience,
    mut visit: impl FnMut(Loss) -> Result<(), E>,
) -> Result<(), E> {
    crate::merge::loss_record::visit_table(
        db,
        audience,
        crate::merge::loss_record::LossTable::SnapshotView,
        &mut visit,
    )
}

/// How many rows [`gather`] listed.
pub fn count_listed(db: &StoreSql) -> Result<u64, DbError> {
    Ok(db
        .query_row("SELECT count(*) FROM temp._coven_snapshot_listed", [], |r| r.get::<_, i64>(0))?
        as u64)
}

/// Pass each row that [`gather`] listed to `visit`, by table and key.
pub fn listed<E: From<DbError>>(
    db: &StoreSql,
    mut visit: impl FnMut(ListedRow) -> Result<(), E>,
) -> Result<(), E> {
    db.for_each(
        "SELECT table_name,key FROM temp._coven_snapshot_listed ORDER BY table_name,key",
        [],
        |r| {
            hosted(|| {
                visit(ListedRow {
                    table: r.get(0).map_err(DbError::from)?,
                    key: r.get(1).map_err(DbError::from)?,
                })
            })
        },
    )
    .map_err(Hosted::into_inner)
}

/// Drop what [`gather`] made.
pub fn forget_gathered(db: &StoreSql) -> Result<(), DbError> {
    db.batch("DROP TABLE temp._coven_snapshot_losses; DROP TABLE temp._coven_snapshot_listed")?;
    Ok(())
}

/// List each row of `audience` that has a counted record: a merge row, a
/// gathered loss, a past change or a creation. A row that only this device's
/// queue made has none, and it isn't listed: its key would tell the audience of
/// an edit that no slot has.
fn list_rows(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute(
        "INSERT OR IGNORE INTO temp._coven_snapshot_listed
             SELECT table_name,key FROM _coven_rows r WHERE r.audience=?1 AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=r.table_name AND p.key=r.key AND p.audience=r.audience)
             UNION ALL SELECT table_name,key FROM temp._coven_snapshot_losses
             UNION ALL SELECT table_name,key FROM _coven_past_changes WHERE audience=?1 AND ended IS NOT NULL
             UNION ALL SELECT table_name,key FROM _coven_past_references WHERE audience=?1 AND ended IS NOT NULL
             UNION ALL SELECT table_name,key FROM _coven_creations c WHERE c.audience=?1 AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=c.table_name AND p.key=c.key AND p.audience=c.audience)
             UNION ALL SELECT table_name,key FROM _coven_published_creations WHERE audience=?1",
        [audience],
    )?;
    let kept = db.query(
        "SELECT table_name,key FROM _coven_published_rows WHERE audience=?1",
        [audience],
        |r| Ok(RowId { table: r.get(0)?, key: r.get(1)?, audience: audience.clone() }),
    )?;
    for row in kept {
        let state = crate::history::published::kept_state(db, &row)?;
        if state.is_some_and(|state| !state.generations().is_empty()) {
            db.execute(
                "INSERT OR IGNORE INTO temp._coven_snapshot_listed VALUES(?1,?2)",
                sqlive::rusqlite::params![row.table, row.key],
            )?;
        }
    }
    Ok(())
}

fn gather_losses(db: &StoreSql, call: &StoreCall<'_>, audience: &Audience) -> Result<(), DbError> {
    db.batch(
        "CREATE TEMP TABLE _coven_snapshot_losses (
        id INTEGER PRIMARY KEY,table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,
        generation BLOB NOT NULL,column_id INTEGER,value BLOB NOT NULL,set_by BLOB NOT NULL,
        frozen INTEGER NOT NULL,replacement_kind TEXT NOT NULL,replaced_by BLOB NOT NULL);
        CREATE INDEX temp._coven_snapshot_losses_row ON _coven_snapshot_losses(table_name,key);",
    )?;
    db.execute("INSERT INTO temp._coven_snapshot_losses SELECT id,table_name,key,audience,generation,column_id,value,set_by,frozen,replacement_kind,replaced_by FROM _coven_lost l WHERE l.audience=?1 AND NOT (l.replacement_kind='rules' AND l.frozen=0) AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_losses p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_dropped p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience)",[audience])?;
    crate::merge::loss_record::forget_queued(
        db,
        crate::merge::loss_record::LossTable::SnapshotView,
        |_| false,
    )?;
    db.for_each(
        "SELECT record FROM _coven_published_losses WHERE audience=?1 ORDER BY id",
        [audience],
        |r| {
            let loss = decoded(merge_fields::decode_loss(&r.get::<_, Vec<u8>>(0)?))?;
            crate::merge::loss_record::put_table(
                db,
                call,
                &loss,
                None,
                crate::merge::loss_record::LossTable::SnapshotView,
            )
        },
    )?;
    Ok(())
}

/// Pass the creation of each row of `audience` that [`gather`] listed to
/// `visit`.
pub fn creations<E: From<DbError>>(
    db: &StoreSql,
    audience: &Audience,
    mut visit: impl FnMut(Creation) -> Result<(), E>,
) -> Result<(), E> {
    db.for_each("SELECT l.table_name,l.key,c.write_id,c.creator FROM temp._coven_snapshot_listed l CROSS JOIN _coven_creations c ON c.audience=?1 AND c.table_name=l.table_name AND c.key=l.key WHERE NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=c.table_name AND p.key=c.key AND p.audience=c.audience) UNION ALL SELECT l.table_name,l.key,p.write_id,p.creator FROM temp._coven_snapshot_listed l CROSS JOIN _coven_published_creations p ON p.audience=?1 AND p.table_name=l.table_name AND p.key=l.key ORDER BY 1,2", [audience], |r| {
        hosted(|| {
            let row = RowId {
                table: r.get(0).map_err(DbError::from)?,
                key: r.get(1).map_err(DbError::from)?,
                audience: audience.clone(),
            };
            let crate::store::ownership::Creation { write, creator } =
                crate::store::ownership::stored_creation(
                    &row,
                    &r.get::<_, Vec<u8>>(2).map_err(DbError::from)?,
                    r.get::<_, Option<Vec<u8>>>(3).map_err(DbError::from)?.as_deref(),
                )
                .map_err(DbError::from)?;
            visit(Creation { row, write, creator })
        })
    })
    .map_err(Hosted::into_inner)
}
