//! Snapshot projection of counted rows, independent of queued local originals.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::decoded;
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{authorship::Creation, loss::Loss, merge_fields, snapshot_rows::MergeRow};
use coven_merge::{Audience, RemovalResult, RowId};

/// Each counted row of `audience`.
pub fn rows<E: From<DbError>>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    mut visit: impl FnMut(MergeRow) -> Result<(), E>,
) -> Result<(), E> {
    let store = crate::merge::merge_store::MergeStore::from_schema(db, call, &schema.schema)
        .without_row_cache();
    db.for_each("SELECT table_name,key FROM _coven_rows WHERE audience=?1 UNION SELECT table_name,key FROM _coven_published_rows WHERE audience=?1 ORDER BY table_name,key",[audience],|r| hosted(|| {
        let id=RowId {table:r.get(0).map_err(DbError::from)?,key:r.get(1).map_err(DbError::from)?,audience:audience.clone()};
        let state=crate::history::published::counted_state(db,&store,&id)?;
        if state.generations().is_empty() {return Ok(());}
        visit(MergeRow {state})
    })).map_err(Hosted::into_inner)
}

/// Each counted loss of `audience`: the stored ones, but for the rows that
/// `removals` judges (`published::removals`), whose removal losses are its
/// own, for the kept rows, whose losses are the kept ones, and for the queue's
/// (`loss_record::queued`), under whatever name their tables had.
pub fn losses<E: From<DbError>>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    removals: &RemovalResult,
    audience: &Audience,
    mut visit: impl FnMut(Loss) -> Result<(), E>,
) -> Result<(), E> {
    db.batch(
        "CREATE TEMP TABLE _coven_snapshot_losses (
        id INTEGER PRIMARY KEY,table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,
        generation BLOB NOT NULL,column_id INTEGER,value BLOB NOT NULL,set_by BLOB NOT NULL,
        frozen INTEGER NOT NULL,replacement_kind TEXT NOT NULL,replaced_by BLOB NOT NULL);
        CREATE INDEX temp._coven_snapshot_losses_row ON _coven_snapshot_losses(table_name,key);",
    )
    .map_err(DbError::from)?;
    db.execute("INSERT INTO temp._coven_snapshot_losses SELECT id,table_name,key,audience,generation,column_id,value,set_by,frozen,replacement_kind,replaced_by FROM _coven_lost l WHERE l.audience=?1 AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_losses p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_dropped p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience)",[audience]).map_err(DbError::from)?;
    crate::merge::loss_record::forget_queued(
        db,
        crate::merge::loss_record::LossTable::SnapshotView,
        |_| false,
    )?;
    for row in removals.region.iter().filter(|row| row.audience == *audience) {
        db.execute(
            "DELETE FROM temp._coven_snapshot_losses WHERE table_name=?1 AND key=?2 AND replacement_kind='rules' AND frozen=0",
            sqlive::rusqlite::params![row.table, row.key],
        )
        .map_err(DbError::from)?;
    }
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
    let store = crate::merge::merge_store::MergeStore::from_schema(db, call, &schema.schema)
        .without_row_cache();
    for (row, rules) in removals.removed.iter().filter(|(row, _)| row.audience == *audience) {
        let state = crate::history::published::counted_state(db, &store, row)?;
        let loss = coven_format::loss::Loss::removed(&state, rules.clone());
        crate::merge::loss_record::put_table(
            db,
            call,
            &loss,
            None,
            crate::merge::loss_record::LossTable::SnapshotView,
        )?;
    }
    crate::merge::loss_record::visit_table(
        db,
        audience,
        crate::merge::loss_record::LossTable::SnapshotView,
        &mut visit,
    )?;
    db.batch("DROP TABLE temp._coven_snapshot_losses").map_err(DbError::from)?;
    Ok(())
}

/// Pass each row creation of `audience` to `visit`.
pub fn creations<E: From<DbError>>(
    db: &StoreSql,
    audience: &Audience,
    mut visit: impl FnMut(Creation) -> Result<(), E>,
) -> Result<(), E> {
    db.for_each("SELECT c.table_name,c.key,c.write_id,c.creator FROM _coven_creations c WHERE c.audience=?1 AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=c.table_name AND p.key=c.key AND p.audience=c.audience) UNION ALL SELECT table_name,key,write_id,creator FROM _coven_published_creations WHERE audience=?1 ORDER BY table_name,key",[audience],|r| hosted(|| {
        let row = RowId {table:r.get(0).map_err(DbError::from)?,key:r.get(1).map_err(DbError::from)?,audience:audience.clone()};
        let crate::store::ownership::Creation { write, creator } = crate::store::ownership::stored_creation(
            &row,
            &r.get::<_,Vec<u8>>(2).map_err(DbError::from)?,
            r.get::<_,Option<Vec<u8>>>(3).map_err(DbError::from)?.as_deref(),
        ).map_err(DbError::from)?;
        visit(Creation { row, write, creator })
    })).map_err(Hosted::into_inner)
}
