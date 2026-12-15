//! The local captured prefix follows schema identities before its raise publishes.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::write::{WriteHeader, WritePart};
use coven_merge::{Audience, ColumnValue, ConstraintColumns, ForeignKey, Operation};
use std::collections::{BTreeMap, BTreeSet};

/// All local originals through the migration marker follow the migrated schema,
/// whether this installation has joined a store yet or not.
pub fn capture(db: &StoreSql, marker: coven_merge::WriteId, version: u32) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_migration_prefix(singleton,device,through,version) VALUES(1,?1,?2,?3) ON CONFLICT(singleton) DO UPDATE SET device=excluded.device,through=excluded.through,version=excluded.version",sqlive::rusqlite::params![marker.device,marker.number.to_be_bytes(),version])?;
    Ok(())
}

/// Whether what this device captured for a reload includes the write of
/// `header`.
pub fn includes(db: &StoreSql, header: &WriteHeader) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_migration_prefix WHERE singleton=1 AND device=?1 AND through>=?2 AND version>=?3)",sqlive::rusqlite::params![header.position.device,header.position.number.to_be_bytes(),header.schema_version],|r|r.get(0))?)
}

/// The captured audiences that the write of `header` reaches.
pub fn audiences(db: &StoreSql, header: &WriteHeader) -> Result<Vec<Audience>, DbError> {
    if !includes(db, header)? {
        return Ok(vec![]);
    }
    Ok(db.query(
        "SELECT audience FROM _coven_authored_parts WHERE write_id=?1 ORDER BY audience",
        [coven_format::merge_fields::encode_write_id(&header.position)?],
        |r| coven_database_base::write_encoding::audience(r, 0),
    )?)
}

/// The value of column `old` at version `from` as column `new` at version `to`
/// holds it.
pub fn column(
    db: &StoreSql,
    from: u32,
    to: u32,
    old: &str,
    new: &str,
    name: String,
    mut value: ColumnValue<coven_format::value::Value>,
) -> Result<Option<(String, ColumnValue<coven_format::value::Value>)>, DbError> {
    let Some(name) = coven_database_base::source_names::column(db, from, old, &name, to, new)?
    else {
        return Ok(None);
    };
    let mut parents = BTreeMap::new();
    for (key, mut parent) in value.parents {
        let Some(target) = coven_database_base::source_names::table(db, from, &key.parent, to)?
        else {
            continue;
        };
        let own = key
            .columns
            .0
            .iter()
            .map(|name| coven_database_base::source_names::column(db, from, old, name, to, new))
            .collect::<Result<Option<Vec<_>>, DbError>>()?;
        let other = key
            .parent_columns
            .0
            .iter()
            .map(|name| {
                coven_database_base::source_names::column(db, from, &key.parent, name, to, &target)
            })
            .collect::<Result<Option<Vec<_>>, DbError>>()?;
        let (Some(own), Some(other)) = (own, other) else {
            continue;
        };
        parent.row.table = target.clone();
        parents.insert(
            ForeignKey::new(ConstraintColumns(own), target, ConstraintColumns(other)),
            parent,
        );
    }
    value.parents = parents;
    Ok(Some((name, value)))
}

/// Rewrite `part` in the columns of the captured rows.
pub fn project(
    db: &StoreSql,
    schema: &WriteSchema,
    header: &WriteHeader,
    part: &mut WritePart,
) -> Result<(), DbError> {
    let current = *schema.versions.end();
    let from = header.schema_version;
    let mut rows = Vec::new();
    for mut row in std::mem::take(&mut part.rows) {
        let old = row.row.table.clone();
        let Some(new) = coven_database_base::source_names::table(db, from, &old, current)? else {
            continue;
        };
        if let Operation::Insert(values) | Operation::Update(values) = &mut row.change.operation {
            let mut mapped = BTreeMap::new();
            for (name, value) in std::mem::take(values) {
                if let Some((name, mut value)) = column(db, from, current, &old, &new, name, value)?
                {
                    let table = schema.table(&new);
                    value.parents.retain(|key, _| {
                        table.foreign_keys.iter().any(|fk| schema.foreign_key(table, fk) == *key)
                    });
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
    if header.disposition != coven_format::write::WriteDisposition::Migration
        || !includes(db, header)?
    {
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
/// rows.
pub fn losses(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
) -> Result<(), DbError> {
    if header.disposition != coven_format::write::WriteDisposition::Migration {
        return Ok(());
    }
    if !includes(db, header)? {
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
            if coven_database_domains::merge::loss_record::remove(db, &loss)? {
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
            coven_database_domains::merge::file_protection::keep_loss(db, call, schema, &loss)
        },
    )?;
    for key in &released {
        coven_database_domains::merge::file_protection::refresh_received(db, call, schema, key)?;
    }
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_migration_prefix VALUES(1,counter(1),counter(4096),2);")
        .unwrap();
}
