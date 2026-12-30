//! What a breaking migration captures of this device's queue in each audience
//! it holds, and those writes read as the migration read them (§18.5).
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::own_states::{self, QueueRead};
use coven_format::write::{WriteDisposition, WriteHeader, WritePart};
use coven_merge::{Audience, Operation};
use std::collections::{BTreeMap, BTreeSet};

/// The migration write `marker` changed the rows of every audience this
/// device holds, whether it has joined a store yet or not: each is in its own
/// state now. `read` is what the migration read of the queue, absent for a
/// rebuild. An audience waiting for its rebuild has no rows here.
pub fn capture(
    db: &StoreSql,
    marker: coven_merge::WriteId,
    read: Option<QueueRead>,
) -> Result<(), DbError> {
    let rebuilding = coven_database_base::reload_gate::rebuilding(db)?;
    let mut held = BTreeSet::from([Audience::Store]);
    // Each step seeks the next audience, so the rows of one are read once.
    let mut hold = |next: &str| -> Result<(), DbError> {
        let mut after = String::new();
        while let Some((text, audience)) = db
            .query(next, [&after], |r| {
                Ok((r.get(0)?, coven_database_base::write_encoding::audience(r, 0)?))
            })?
            .pop()
        {
            after = text;
            held.insert(audience);
        }
        Ok(())
    };
    for table in ["_coven_rows", "_coven_published_rows"] {
        hold(&format!("SELECT audience FROM {table} WHERE audience>?1 ORDER BY audience LIMIT 1"))?;
    }
    // An audience whose tables were dropped can have entries alone.
    for table in ["_coven_past_changes", "_coven_past_references"] {
        hold(&format!("SELECT audience FROM {table} WHERE ended IS NOT NULL AND audience>?1 ORDER BY audience LIMIT 1"))?;
    }
    for audience in held.iter().filter(|audience| !rebuilding.contains_key(audience)) {
        own_states::migrated(db, audience, marker, read)?;
    }
    Ok(())
}

/// The audiences whose own state here is made of what the write `header`
/// heads changed, when it is this device's migration write: its parts there
/// come from its own records, not from its slot (§18.4).
pub fn audiences(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
) -> Result<Vec<Audience>, DbError> {
    let mut captured = Vec::new();
    if header.disposition != WriteDisposition::Migration {
        return Ok(captured);
    }
    for audience in db.query(
        "SELECT DISTINCT audience FROM _coven_migration_records WHERE write_id=?1 ORDER BY audience",
        [coven_format::merge_fields::encode_write_id(&header.position)?],
        |r| coven_database_base::write_encoding::audience(r, 0),
    )? {
        if own_states::captured(db, call, &audience, header)?.is_some() {
            captured.push(audience);
        }
    }
    Ok(captured)
}

/// Rewrite `part`, whose columns are those of version `from`, in the current
/// columns.
pub fn project(
    db: &StoreSql,
    schema: &WriteSchema,
    from: u32,
    part: &mut WritePart,
) -> Result<(), DbError> {
    let current = *schema.versions.end();
    let mut rows = Vec::new();
    for mut row in std::mem::take(&mut part.rows) {
        let old = row.row.table.clone();
        let Some(new) = coven_database_base::source_names::table(db, from, &old, current)? else {
            continue;
        };
        if let Operation::Insert(values) | Operation::Update(values) = &mut row.change.operation {
            let mut mapped = BTreeMap::new();
            for (name, value) in std::mem::take(values) {
                if let Some((name, value)) = coven_database_base::source_names::value(
                    db,
                    &schema.schema,
                    from,
                    current,
                    &old,
                    &new,
                    name,
                    value,
                )? {
                    mapped.insert(name, value);
                }
            }
            *values = mapped;
        }
        row.row.table = new.clone();
        row.old = row
            .old
            .into_iter()
            .map(|(name, value)| {
                Ok(coven_database_base::source_names::column(db, from, &old, &name, current, &new)?
                    .map(|name| (name, value)))
            })
            .collect::<Result<Vec<_>, DbError>>()?
            .into_iter()
            .flatten()
            .collect();
        row.sources.setters = row
            .sources
            .setters
            .into_iter()
            .map(|(name, value)| {
                Ok(coven_database_base::source_names::column(db, from, &old, &name, current, &new)?
                    .map(|name| (name, value)))
            })
            .collect::<Result<Vec<_>, DbError>>()?
            .into_iter()
            .flatten()
            .collect();
        rows.push(row);
    }
    part.rows = rows;
    Ok(())
}

/// The rows whose losses `losses` changes for the write `header` names: those
/// it removes, the migration's freezes of the kept state, and those it puts.
/// The two differ where only the kept state or only the app's state had a
/// loss to freeze, so the write changes the rows of both.
pub fn loss_rows(db: &StoreSql, header: &WriteHeader) -> Result<Vec<coven_merge::RowId>, DbError> {
    if header.disposition != WriteDisposition::Migration {
        return Ok(Vec::new());
    }
    let write = coven_format::merge_fields::encode_write_id(&header.position)?;
    let row = |r: &sqlive::rusqlite::Row<'_>| {
        Ok(coven_database_base::write_encoding::decoded(coven_format::merge_fields::decode_loss(
            &r.get::<_, Vec<u8>>(0)?,
        ))?
        .row)
    };
    let mut rows = db.query(
        "SELECT record FROM _coven_migration_counted_losses WHERE write_id=?1",
        [&write],
        row,
    )?;
    rows.extend(db.query(
        "SELECT record FROM _coven_migration_losses WHERE write_id=?1",
        [&write],
        row,
    )?);
    Ok(rows)
}

/// Record the losses that the write of `header` makes against the captured
/// rows of the audiences that `within` admits.
pub fn losses(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    within: impl Fn(&Audience) -> bool,
) -> Result<(), DbError> {
    if header.disposition != WriteDisposition::Migration {
        return Ok(());
    }
    // The freezes the migration made of the kept state covered the counted
    // prefix alone; this write's own cover the whole prefix and replace them
    // (§18.5). Those go first: one equal to its replacement is the same
    // stored loss.
    let mut released = BTreeSet::new();
    db.for_each(
        "SELECT record FROM _coven_migration_counted_losses WHERE write_id=?1",
        [coven_format::merge_fields::encode_write_id(&header.position)?],
        |r| {
            let loss = coven_format::merge_fields::decode_loss(&r.get::<_, Vec<u8>>(0)?)?;
            if within(&loss.row.audience)
                && coven_database_domains::merge::loss_record::remove(db, &loss)?
            {
                released.insert((loss.row.table, loss.row.key));
            }
            Ok::<_, DbError>(())
        },
    )?;
    db.for_each(
        "SELECT record FROM _coven_migration_losses WHERE write_id=?1",
        [coven_format::merge_fields::encode_write_id(&header.position)?],
        |r| {
            let loss = coven_format::merge_fields::decode_loss(&r.get::<_, Vec<u8>>(0)?)?;
            if !within(&loss.row.audience) {
                return Ok(());
            }
            coven_database_domains::merge::file_protection::keep_loss(db, call, schema, &loss)
        },
    )?;
    for key in &released {
        coven_database_domains::merge::file_protection::refresh_received(db, call, schema, key)?;
    }
    Ok(())
}
