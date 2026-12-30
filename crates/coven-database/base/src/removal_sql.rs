//! SQLite judges and evaluates rows with the app's affinities and SQL: one
//! region row at a time, or a batch of the rows a load installs.
use crate::removal_schema::TableRules;
use crate::schema::{SchemaForeignKey, TableSchema};
use crate::sqlite::StoreSql;
use crate::write_encoding::{sql_value, value};
use crate::write_rows::{column_list, equality_key, read_row, AppValues};
use crate::write_schema::{evaluation_name, ordinal, part_name};
use crate::DbError;
use coven_format::value::Value;
use coven_merge::{Constraints, RowState, SchemaPart, UniqueClaim};
use sqlive::rusqlite::{ffi, params_from_iter};
use sqlive::sql::identifier;
use std::collections::BTreeSet;

/// Whether `values` are already the row SQLite would store: no column left to
/// a default or to compute, and each value of the storage class its declared
/// type keeps. Only the plainest declared types are judged; any other, or a
/// value SQLite would convert, isn't.
pub fn stored_form(table: &TableSchema, values: &AppValues) -> bool {
    table.columns.iter().all(|column| {
        !column.generated
            && values.get(&column.name).is_some_and(|value| kept_as_is(&column.kind, value))
    }) && values.len() == table.columns.len()
}

/// Whether a column of the declared type `kind` keeps `value` as it is: of
/// the storage class that type keeps, judged for the plainest types only.
pub fn kept_as_is(kind: &str, value: &Value) -> bool {
    matches!(
        (kind.to_ascii_uppercase().as_str(), value),
        (_, Value::Null)
            | ("TEXT", Value::Text(_))
            | ("INTEGER", Value::Integer(_))
            | ("REAL", Value::Real(_))
            | ("BLOB" | "", _)
    )
}

/// The row SQLite would store for `values`, without staging it when it is
/// that row already (§9.3).
pub fn stored_values(
    db: &StoreSql,
    table: &TableSchema,
    values: &AppValues,
) -> Result<AppValues, DbError> {
    if stored_form(table, values) {
        return Ok(values.clone());
    }
    evaluate_values(db, table, values)
}

/// The row SQLite would store for `values`, staged in the table's evaluation
/// row, where its unique expressions read it.
pub fn evaluate_values(
    db: &StoreSql,
    table: &TableSchema,
    values: &AppValues,
) -> Result<AppValues, DbError> {
    let target = evaluation_name(table);
    stage(db, &target, table, values)?;
    Ok(db.query_row(
        &format!(
            "SELECT {} FROM temp.{} WHERE {}=1",
            column_list(table),
            identifier(&target),
            identifier(&ordinal(table))
        ),
        [],
        |r| read_row(table, r),
    )?)
}

/// Put `values` in the row of `table`'s temporary table `target` that judges
/// or evaluates one row, its row 1.
fn stage(
    db: &StoreSql,
    target: &str,
    table: &TableSchema,
    values: &AppValues,
) -> Result<(), DbError> {
    db.execute(
        &format!("DELETE FROM temp.{} WHERE {}=1", identifier(target), identifier(&ordinal(table))),
        [],
    )?;
    let (statement, parameters) = staging(target, table, values);
    db.execute(&statement, params_from_iter(parameters))?;
    Ok(())
}

/// The statement that puts `values` in `table`'s temporary table `target`,
/// and what it binds.
fn staging(
    target: &str,
    table: &TableSchema,
    values: &AppValues,
) -> (String, Vec<sqlive::rusqlite::types::Value>) {
    let columns: Vec<_> = table.synced_columns().collect();
    let statement = format!(
        "INSERT INTO temp.{} ({}) VALUES (1,{})",
        identifier(target),
        staged_columns(table),
        columns
            .iter()
            .map(|c| if values.contains_key(&c.name) {
                "?"
            } else {
                c.default.as_deref().unwrap_or("NULL")
            })
            .collect::<Vec<_>>()
            .join(",")
    );
    let parameters = columns.iter().filter_map(|c| values.get(&c.name).map(sql_value)).collect();
    (statement, parameters)
}

/// The columns a row is put in one of `table`'s temporary tables by: its
/// ordinal, then each synced column.
fn staged_columns(table: &TableSchema) -> String {
    std::iter::once(identifier(&ordinal(table)))
        .chain(table.synced_columns().map(|c| identifier(&c.name)))
        .collect::<Vec<_>>()
        .join(",")
}

/// The statement that puts each row `source` selects in `table`'s temporary
/// table `target`: `source` selects a row's ordinal, then the value of each
/// synced column in the table's order.
pub fn staging_rows(target: &str, table: &TableSchema, source: &str) -> String {
    format!("INSERT INTO temp.{} ({}) {source}", identifier(target), staged_columns(table))
}

/// Whether SQLite takes the rows `source` selects, as [`staging_rows`] reads
/// it, in the table of each part of `table`'s schema, one statement for each
/// part: then each of the rows passes (§9.3). `false` when SQLite refuses a
/// row for its values, or a part's statement doesn't prepare: [`failures`]
/// then judges each row. A failure of the device, or of preparing this
/// statement, is the error.
pub fn all_pass(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
    source: &str,
    parameters: &[sqlive::rusqlite::types::Value],
) -> Result<bool, DbError> {
    for (number, part) in rules.parts.iter().enumerate() {
        if part.unprepared.is_some() {
            return Ok(false);
        }
        let statement = staging_rows(&part_name(table, number), table, source);
        let Err(error) = db.execute(&statement, params_from_iter(parameters)) else {
            continue;
        };
        let error = DbError::from(error);
        if !refuses_the_row(&error) {
            return Err(error);
        }
        db.prepare_host(&statement)?;
        return Ok(false);
    }
    Ok(true)
}

/// Delete each row of the temporary tables that judge the parts of `table`'s
/// schema, and of the one that evaluates its rows.
pub fn clear(db: &StoreSql, table: &TableSchema, rules: &TableRules) -> Result<(), DbError> {
    let parts = rules
        .parts
        .iter()
        .enumerate()
        .filter(|(_, part)| part.unprepared.is_none())
        .map(|(number, _)| part_name(table, number));
    for target in parts.chain([evaluation_name(table)]) {
        db.execute(&format!("DELETE FROM temp.{}", identifier(&target)), [])?;
    }
    Ok(())
}

/// The parts of `table`'s schema that `values` fail: each that SQLite refuses
/// the row for, in that part's own table (§9.3). A failure of the device, or
/// of preparing the statement, is the error.
pub fn failures(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
    values: &AppValues,
) -> Result<BTreeSet<SchemaPart>, DbError> {
    let mut failed = BTreeSet::new();
    for (number, part) in rules.parts.iter().enumerate() {
        if let Some(statement) = &part.unprepared {
            // Preparing it fails as preparing it did when the rules were read.
            db.reads(statement)?;
            return Err(DbError::Invariant {
                what: "a statement that didn't prepare still doesn't",
            });
        }
        let target = part_name(table, number);
        let Err(error) = stage(db, &target, table, values) else {
            continue;
        };
        if !refuses_the_row(&error) {
            return Err(error);
        }
        // SQLite gives an error of preparing the statement the codes it gives
        // a row's.
        db.prepare_host(&staging(&target, table, values).0)?;
        failed.insert(part.part.clone());
    }
    Ok(failed)
}

/// Whether SQLite, running a statement that stores a row, refused it for its
/// values: an SQL error, a broken constraint, a value too large to build, or
/// one of the wrong type. Every other code is the device's failure.
fn refuses_the_row(error: &DbError) -> bool {
    matches!(
        error,
        DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(failure, _))
            if matches!(
                failure.extended_code & 0xff,
                ffi::SQLITE_ERROR
                    | ffi::SQLITE_TOOBIG
                    | ffi::SQLITE_CONSTRAINT
                    | ffi::SQLITE_MISMATCH
            )
    )
}

/// Bind reference values into the target's declared types. SQLite, rather than
/// Rust casts, applies its exact affinity rules (including numeric text), to
/// values those types don't keep as they are.
pub fn reference_values(
    db: &StoreSql,
    table: &TableSchema,
    columns: &[String],
    values: &[Value],
) -> Result<Vec<Value>, DbError> {
    let kept = columns.iter().zip(values).all(|(name, value)| {
        table
            .columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .is_some_and(|column| kept_as_is(&column.kind, value))
    });
    if kept {
        return Ok(values.to_vec());
    }
    let target = identifier(&crate::write_schema::affinity_name(table));
    let ordinal = identifier(&ordinal(table));
    db.execute(&format!("DELETE FROM temp.{target} WHERE {ordinal}=1"), [])?;
    let names = columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
    db.execute(
        &format!(
            "INSERT INTO temp.{target} ({ordinal},{names}) VALUES (1,{})",
            vec!["?"; columns.len()].join(",")
        ),
        params_from_iter(values.iter().map(sql_value)),
    )?;
    Ok(db.query_row(&format!("SELECT {names} FROM temp.{target} WHERE {ordinal}=1"), [], |r| {
        (0..columns.len()).map(|i| value(r.get_ref(i)?)).collect()
    })?)
}

/// What `table`'s schema and unique constraints say of the merged `values` of
/// the row in `state`, and the values SQLite would store of them. A row that
/// fails its schema claims no unique value and keeps `values` as they are.
pub fn constraints(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
    values: AppValues,
    state: &RowState<Value>,
    order: impl Fn(coven_merge::WriteId) -> Result<coven_merge::ClaimOrder, DbError>,
) -> Result<(AppValues, Constraints), DbError> {
    let failed = failures(db, table, rules, &values)?;
    if !failed.is_empty() {
        return Ok((values, Constraints { failed, unique: Default::default() }));
    }
    // A table with unique values reads them from the staged row; any other
    // needs the stored row only, which evaluating changes nothing in when the
    // values are in that form already.
    let values = if rules.unique.is_empty() {
        stored_values(db, table, &values)?
    } else {
        evaluate_values(db, table, &values)?
    };
    let claimed = staged_unique_values(db, table, rules)?;
    let mut unique = std::collections::BTreeMap::new();
    for claim in &rules.unique {
        let Some(value) = claimed.get(&claim.identity) else {
            continue;
        };
        let order = claim
            .dependencies
            .iter()
            .filter_map(|c| state.cells().get(c).map(|cell| cell.write))
            .map(&order)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .map(Ok)
            .unwrap_or_else(|| order(state.generations()[&state.generation()]))?;
        unique.insert(claim.identity.clone(), UniqueClaim { value: value.clone(), order });
    }
    Ok((values, Constraints { failed, unique }))
}

/// Materialization needs the prior SQL values' occupied unique slots, even when
/// a snapshot has removed that row's merge state. No write stamp participates.
pub fn unique_values(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
    values: &AppValues,
) -> Result<std::collections::BTreeMap<coven_merge::UniqueConstraint, Vec<u8>>, DbError> {
    if rules.unique.is_empty() {
        return Ok(std::collections::BTreeMap::new());
    }
    evaluate_values(db, table, values)?;
    staged_unique_values(db, table, rules)
}

/// The unique values of the row staged in the table's evaluation row.
pub fn staged_unique_values(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
) -> Result<std::collections::BTreeMap<coven_merge::UniqueConstraint, Vec<u8>>, DbError> {
    let mut unique = std::collections::BTreeMap::new();
    for claim in &rules.unique {
        let values = db.query(
            &format!(
                "SELECT {} FROM temp.{} AS {} WHERE {}=1 AND ({})",
                claim.expressions.join(","),
                identifier(&evaluation_name(table)),
                identifier(&table.name),
                identifier(&ordinal(table)),
                claim.predicate
            ),
            [],
            |r| {
                (0..claim.expressions.len())
                    .map(|i| value(r.get_ref(i)?))
                    .collect::<sqlive::rusqlite::Result<Vec<_>>>()
            },
        )?;
        let Some(values) = values.into_iter().next() else {
            continue;
        };
        if values.iter().any(|v| matches!(v, Value::Null)) {
            continue;
        }
        unique.insert(claim.identity.clone(), equality_key(&values)?);
    }
    Ok(unique)
}

/// Whether the row of `values` with `replacement` in it passes `table`'s
/// schema.
pub fn permits(
    db: &StoreSql,
    table: &TableSchema,
    rules: &TableRules,
    values: &AppValues,
    replacement: &AppValues,
) -> Result<bool, DbError> {
    if replacement.iter().any(|(n, v)| {
        matches!(v, Value::Null) && table.columns.iter().any(|c| c.name == *n && c.not_null)
    }) {
        return Ok(false);
    }
    let mut replaced = values.clone();
    replaced.extend(replacement.clone());
    Ok(failures(db, table, rules, &replaced)?.is_empty())
}

/// `key`'s columns of `table`, each NULL.
pub fn null_reference(table: &TableSchema, key: &SchemaForeignKey) -> AppValues {
    key.columns
        .iter()
        .map(|name| (crate::write_rows::column_name(table, name).to_owned(), Value::Null))
        .collect()
}
