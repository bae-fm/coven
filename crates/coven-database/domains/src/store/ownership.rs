//! Each row's selected original creation, and the owner it names (§9.6).
//!
//! A row's owner is the authenticated member whose write originally created
//! it. Of several generation-zero inserts of one row, the one with the
//! lowest slot, then write number, is its creation before permission checks. Updates, deletes,
//! reinserts and audience copies keep that creation; a copy names the creation
//! it copied. The record lives apart from merge generations and dismissible
//! losses, so none of them can change it.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{decoded, encoded};
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::DbError;
use coven_format::merge_fields;
use coven_format::write_sources::ChangeId;
use coven_merge::{Audience, RowId, WriteId};
use sqlive::rusqlite::params;

/// A row's selected generation-zero insert and the creation it names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Creation {
    /// The selected insert's write.
    pub write: WriteId,
    /// The original creation: the insert itself, or the creation it copied.
    pub creator: ChangeId,
}

/// The selected creation of a row, if any write has created it.
pub fn creation(db: &StoreSql, row: &RowId) -> Result<Option<Creation>, DbError> {
    Ok(db.query(
        "SELECT write_id,creator FROM _coven_creations WHERE table_name=?1 AND key=?2 AND audience=?3",
        params![row.table, row.key, &row.audience],
        |r| {
            Ok(Creation {
                write: decoded(merge_fields::decode_write_id(&r.get::<_, Vec<u8>>(0)?))?,
                creator: decoded(merge_fields::decode_change_id(&r.get::<_, Vec<u8>>(1)?))?,
            })
        },
    )
    .map(|mut rows| rows.pop())?)
}

/// Whether the write of `header`'s change of `row`, named as it names it, is the
/// row's selected creation.
pub fn lists(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &coven_format::write::WriteHeader,
    row: &RowId,
) -> Result<bool, DbError> {
    let current = coven_database_base::transaction_constants::schema_version(db, call)?;
    let table =
        coven_database_base::source_names::table(db, header.schema_version, &row.table, current)?;
    let Some(table) = table else {
        return Ok(false);
    };
    Ok(creation(db, &RowId { table, ..row.clone() })?
        .is_some_and(|creation| creation.write == header.position))
}

/// Offer a part's generation-zero inserts as creations, before any check
/// decides about them (§9.6).
pub fn offer_part(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &coven_format::write::WriteHeader,
    part: &coven_format::write::WritePart,
) -> Result<(), DbError> {
    for change in &part.rows {
        offer_change(db, call, header, change)?;
    }
    Ok(())
}

/// Offer one original change as its row's creation if it is a
/// generation-zero insert. Rows are keyed by their current table names; the
/// creation keeps the original change's own names.
pub fn offer_change(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &coven_format::write::WriteHeader,
    change: &coven_format::write::RowChange,
) -> Result<(), DbError> {
    if change.change.generation != 0
        || !matches!(change.change.operation, coven_merge::Operation::Insert(_))
    {
        return Ok(());
    }
    let Some(table) = coven_database_base::source_names::table(
        db,
        header.schema_version,
        &change.row.table,
        coven_database_base::transaction_constants::schema_version(db, call)?,
    )?
    else {
        return Ok(());
    };
    let row = RowId { table, ..change.row.clone() };
    let creator = change
        .creator
        .clone()
        .unwrap_or(ChangeId { write: header.position, row: change.row.clone() });
    // Counted state is installed before the queue. An established creation
    // therefore stays selected when later slots or local originals arrive.
    let creation = Creation { write: header.position, creator };
    db.execute(
        "INSERT INTO _coven_creations(table_name,key,audience,write_id,creator) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(table_name,key,audience) DO NOTHING",
        params![
            row.table,
            row.key,
            &row.audience,
            encoded(merge_fields::encode_write_id(&creation.write))?,
            encoded(merge_fields::encode_change_id(&creation.creator))?
        ],
    )?;
    Ok(())
}

/// A loaded snapshot's creation, as `snapshot_install` copies each from the
/// staged snapshot after `clear_audience` removed the audience's earlier ones.
pub const LOADED: &str =
    "INSERT INTO _coven_creations(table_name,key,audience,write_id,creator) VALUES(?1,?2,?3,?4,?5)";

/// Keep `row`'s creation in the counted projection too, where the write
/// `write` made it.
pub fn keep_published(db: &StoreSql, row: &RowId, write: WriteId) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_published_creations SELECT * FROM _coven_creations WHERE table_name=?1 AND key=?2 AND audience=?3 AND write_id=?4 ON CONFLICT DO NOTHING",
        params![row.table, row.key, &row.audience, encoded(merge_fields::encode_write_id(&write))?],
    )?;
    Ok(())
}

/// Put back the creation the counted projection kept of `row`, if it kept
/// one (`published`).
pub fn restore_published(db: &StoreSql, row: &RowId) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_creations SELECT * FROM _coven_published_creations WHERE table_name=?1 AND key=?2 AND audience=?3",
        params![row.table, row.key, &row.audience],
    )?;
    Ok(())
}

/// Forget `row`'s creation, which a restoration puts back from what the
/// counted projection kept.
pub fn forget_row(db: &StoreSql, row: &RowId) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_creations WHERE table_name=?1 AND key=?2 AND audience=?3",
        params![row.table, row.key, &row.audience],
    )?;
    Ok(())
}

/// Forget an audience's creations before a loaded snapshot supplies them.
pub fn clear_audience(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_creations WHERE audience=?1", [audience])?;
    Ok(())
}

/// Visit an audience's creations in row order.
pub fn visit<E: From<DbError>>(
    db: &StoreSql,
    audience: &Audience,
    mut visit: impl FnMut(RowId, Creation) -> Result<(), E>,
) -> Result<(), E> {
    db.for_each(
        "SELECT table_name,key,write_id,creator FROM _coven_creations WHERE audience=?1 ORDER BY table_name,key",
        [audience],
        |r| hosted(|| {
            let row = RowId {
                table: r.get(0).map_err(DbError::from)?,
                key: r.get(1).map_err(DbError::from)?,
                audience: audience.clone(),
            };
            let creation = Creation {
                write: decoded(merge_fields::decode_write_id(
                    &r.get::<_, Vec<u8>>(2).map_err(DbError::from)?,
                ))
                .map_err(DbError::from)?,
                creator: decoded(merge_fields::decode_change_id(
                    &r.get::<_, Vec<u8>>(3).map_err(DbError::from)?,
                ))
                .map_err(DbError::from)?,
            };
            visit(row, creation)
        }),
    ).map_err(Hosted::into_inner)
}

/// Whether a synced table restricts direct writes to each row's owner, so
/// that its rows' creations decide who may change them.
pub fn owner_table(schema: &coven_database_base::write_schema::WriteSchema, table: &str) -> bool {
    schema.permission(table) == coven_database_base::WritePermission::Owner
}

/// Carry an audience's creations across a table rename (§18.4).
pub fn rename(db: &StoreSql, from: &str, to: &str) -> Result<(), DbError> {
    db.execute("UPDATE _coven_creations SET table_name=?2 WHERE table_name=?1", params![from, to])?;
    Ok(())
}

/// Forget a dropped table's creations.
pub fn forget_table(db: &StoreSql, table: &str) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_creations WHERE table_name=?1", [table])?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_creations SELECT tab,key,audience,CAST(device || n AS BLOB),x'00' FROM fixture;",
    )
    .unwrap();
}
