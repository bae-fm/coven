//! Snapshot projection of counted rows, independent of queued local originals.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::decoded;
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{authorship::Creation, loss::Loss, merge_fields, snapshot_rows::MergeRow};
use coven_merge::{Audience, RowId, Rule};
use std::collections::{BTreeMap, BTreeSet};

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
        let state=match crate::history::published::kept_state(db,&id)? {
            Some(state)=>state,
            None=>store.row_without_losses(&id)?.state,
        };
        if state.generations().is_empty() {return Ok(());}
        visit(MergeRow {state})
    })).map_err(Hosted::into_inner)
}

/// Each counted loss of `audience`: the stored ones, and the removal losses
/// of the kept rows `removed` takes out (`published::removals`).
pub fn losses<E: From<DbError>>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    removed: &BTreeMap<RowId, BTreeSet<Rule>>,
    audience: &Audience,
    mut visit: impl FnMut(Loss) -> Result<(), E>,
) -> Result<(), E> {
    db.batch(
        "CREATE TEMP TABLE _coven_snapshot_losses (
        id INTEGER PRIMARY KEY,table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,
        generation BLOB NOT NULL,column_id INTEGER,value BLOB NOT NULL,set_by BLOB NOT NULL,
        frozen INTEGER NOT NULL,replacement_kind TEXT NOT NULL,replaced_by BLOB NOT NULL);",
    )
    .map_err(DbError::from)?;
    db.execute("INSERT INTO temp._coven_snapshot_losses SELECT * FROM _coven_lost l WHERE l.audience=?1 AND NOT EXISTS(SELECT 1 FROM _coven_published_rows p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_losses p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience) AND NOT EXISTS(SELECT 1 FROM _coven_published_dropped p WHERE p.table_name=l.table_name AND p.key=l.key AND p.audience=l.audience)",[audience]).map_err(DbError::from)?;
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
    for (row, rules) in removed.iter().filter(|(row, _)| row.audience == *audience) {
        let state = crate::history::published::kept_state(db, row)?
            .ok_or(DbError::Invariant { what: "a kept row's removal names a kept record" })?;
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
        visit(Creation {
            row:RowId {table:r.get(0).map_err(DbError::from)?,key:r.get(1).map_err(DbError::from)?,audience:audience.clone()},
            write:decoded(merge_fields::decode_write_id(&r.get::<_,Vec<u8>>(2).map_err(DbError::from)?)).map_err(DbError::from)?,
            creator:decoded(merge_fields::decode_change_id(&r.get::<_,Vec<u8>>(3).map_err(DbError::from)?)).map_err(DbError::from)?,
        })
    })).map_err(Hosted::into_inner)
}
