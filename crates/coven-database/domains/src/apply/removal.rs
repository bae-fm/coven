//! Materialize the affected removal region in the same writer transaction.
use crate::history::removal_view::DatabaseRemovalView;
use crate::merge::write_commit::StoredGeneration;
use coven_database_base::schema::TableSchema;
use coven_database_base::sqlite::changed_once;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::sql_value;
use coven_database_base::write_rows::{key_columns, AppValues, AppView};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_merge::{RemovalResult, RowId};
use sqlive::rusqlite::params_from_iter;
use sqlive::sql::identifier;
use std::collections::{BTreeMap, BTreeSet};

/// `stored` names the current generation's id of each present row the
/// transaction just stored.
pub fn materialize(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    visible: &AppView<'_>,
    view: &DatabaseRemovalView<'_>,
    result: &RemovalResult,
    stored: &BTreeMap<RowId, StoredGeneration>,
) -> Result<(), DbError> {
    let mut removed_visible = BTreeSet::new();
    for id in &result.region {
        if !result.removed.contains_key(id) && view.state(id)?.present() {
            continue;
        }
        if visible
            .row(&(id.table.clone(), id.key.clone()))?
            .is_some_and(|app| app.audience == id.audience)
        {
            removed_visible.insert(id.clone());
        }
    }
    let returning: BTreeSet<_> =
        result.references.keys().filter(|id| !result.removed.contains_key(*id)).cloned().collect();
    let actions: BTreeSet<_> = removed_visible.iter().chain(returning.iter()).cloned().collect();
    // The leaving rows by table and key, which more than one audience can
    // share, so each returning row looks up those it follows.
    let mut leaving = BTreeMap::<(&str, &[u8]), Vec<&RowId>>::new();
    for old in &removed_visible {
        leaving.entry((&old.table, &old.key)).or_default().push(old);
    }
    let mut dependencies = BTreeMap::<RowId, BTreeSet<RowId>>::new();
    // A returning child's parent is put first when it can be. A foreign key
    // that fails can defer to the commit, so this order yields to unique
    // claims, which SQLite checks at once (§9.2).
    let mut parents = BTreeMap::<RowId, BTreeSet<RowId>>::new();
    let mut old_claims = BTreeMap::new();
    for id in &actions {
        if let Some(app) = visible
            .row(&(id.table.clone(), id.key.clone()))?
            .filter(|app| app.audience == id.audience)
        {
            // A surviving child must be repointed before SQLite can cascade its
            // old parent's delete. New parents are dependencies of that update.
            for parent in app.parents.values() {
                if let Some(row) = visible.row(parent)? {
                    let parent = coven_database_base::write_rows::row_id(parent, &row);
                    if removed_visible.contains(&parent) {
                        dependencies.entry(parent).or_default().insert(id.clone());
                    }
                }
            }
            for (constraint, value) in view.unique_values(id, &app.values)? {
                old_claims
                    .insert((id.table.clone(), id.audience.clone(), constraint, value), id.clone());
            }
        }
    }
    for id in &returning {
        for reference in result.references[id].values() {
            let parent = match reference {
                coven_merge::ReferenceValue::Original { parent, .. } => Some(&parent.row),
                _ => None,
            };
            if let Some(parent) = parent {
                parents.entry(id.clone()).or_default().insert(parent.clone());
                // SQLite matches a reference by key alone: a row leaving under
                // the parent's key would cascade its delete into this one.
                for &old in leaving
                    .get(&(parent.table.as_str(), parent.key.as_slice()))
                    .into_iter()
                    .flatten()
                {
                    dependencies.entry(id.clone()).or_default().insert(old.clone());
                }
            }
        }
        for &old in leaving.get(&(id.table.as_str(), id.key.as_slice())).into_iter().flatten() {
            dependencies.entry(id.clone()).or_default().insert(old.clone());
        }
        for (constraint, claim) in view.evaluated(id)?.constraints.unique {
            if let Some(old) =
                old_claims.get(&(id.table.clone(), id.audience.clone(), constraint, claim.value))
            {
                if old != id {
                    dependencies.entry(id.clone()).or_default().insert(old.clone());
                }
            }
        }
    }
    let ordered = dependency_order(actions, &dependencies, &parents);
    applying(database, |database| {
        for id in ordered {
            let table = schema.table(&id.table);
            if removed_visible.contains(&id) {
                // A native CASCADE may have already deleted another member of
                // a removal cycle. No surviving synced child remains attached.
                if let Some(values) =
                    coven_database_base::write_rows::read_values(database, table, &id.key)?
                {
                    let statement = format!(
                        "DELETE FROM main.{} WHERE {}",
                        identifier(&table.name),
                        coven_database_base::write_rows::key_predicate(table)
                    );
                    let key: Vec<_> =
                        key_columns(table).iter().map(|c| sql_value(&values[&c.name])).collect();
                    changed_once(change_app_rows(database, || {
                        Ok(database.app_execute(&statement, params_from_iter(&key))?)
                    })?)?;
                }
            } else {
                let values = view.evaluated(&id)?.values;
                put(database, table, &id, &values, visible)?;
            }
        }
        record(database, call, view, result, stored)
    })
}

/// Mark the SQL in `run` as applying merged rows: `coven_applying()`
/// returns true, so the shared triggers skip their work. SQLite still
/// enforces foreign keys, runs their actions and makes the deferred checks.
pub fn applying<T>(
    sql: &StoreSql,
    run: impl FnOnce(&StoreSql) -> Result<T, DbError>,
) -> Result<T, DbError> {
    sql.within(coven_database_base::app_policy::CovenScope::Applying, || run(sql))
}

/// Run `change`, one statement that changes app rows, with foreign keys
/// checked as it ends. The rows put back and taken out can pass through states
/// their keys reject: a unique value given up before another row takes it can
/// bring a child before its parent, and an app's trigger can write a
/// device-local row whose key names a row a later statement adds. A statement
/// that fails a key changed nothing, so it runs again with every key deferred
/// to the commit, for the rest of the transaction.
///
/// Only such a statement pays for deferring: setting a flag PRAGMA expires
/// every statement prepared on the connection, the app's included, so each is
/// compiled again, with its triggers. SQLite clears the flag at COMMIT and
/// ROLLBACK.
///
/// Setting it also aborts a statement of the connection that is still running,
/// at the next cursor it opens. A caller therefore changes rows between its
/// reads, never inside one that opens a cursor for each row, as a correlated
/// subquery does.
pub fn change_app_rows<T>(
    database: &StoreSql,
    change: impl Fn() -> Result<T, DbError>,
) -> Result<T, DbError> {
    match change() {
        Err(error) if fails_a_key(&error) => {
            database.batch("PRAGMA defer_foreign_keys=ON")?;
            change()
        }
        changed => changed,
    }
}

/// Whether `error` is a foreign key failing: the check as a statement ends,
/// or a RESTRICT action, which SQLite raises from a trigger of its own.
fn fails_a_key(error: &DbError) -> bool {
    use sqlive::rusqlite::{ffi, Error};
    matches!(error, DbError::Sqlite(Error::SqliteFailure(failure, message))
        if failure.extended_code == ffi::SQLITE_CONSTRAINT_FOREIGNKEY
            || (failure.extended_code == ffi::SQLITE_CONSTRAINT_TRIGGER
                && message.as_deref() == Some("FOREIGN KEY constraint failed")))
}

/// Store removal losses and reverse unique indexes without changing app rows.
/// A row's current generation has the id `stored` names when the transaction
/// stored that generation, and the id its prior record holds otherwise.
pub fn record(
    database: &StoreSql,
    call: &StoreCall<'_>,
    view: &DatabaseRemovalView<'_>,
    result: &RemovalResult,
    stored: &BTreeMap<RowId, StoredGeneration>,
) -> Result<(), DbError> {
    for id in &result.region {
        let row = view.evaluated(id)?;
        if !row.facts.present() {
            continue;
        }
        let state = view.state(id)?;
        let old = view.prior(id)?;
        let loss = old.loss.filter(|_| old.state.generation() == state.generation());
        let columns: BTreeMap<_, _> =
            state.cells().iter().map(|(name, cell)| (name.clone(), cell.value.clone())).collect();
        let (row_ordinal, fresh) = match stored.get(id) {
            Some(stored) => (stored.ordinal, stored.fresh),
            None if old.state.generation() == state.generation() => {
                (old.ordinal.ok_or(DbError::DamagedDatabase)?, false)
            }
            None => {
                return Err(DbError::Invariant {
                    what: "a row whose generation the transaction advanced was stored by it",
                })
            }
        };
        crate::merge::written_values::store(
            database,
            call,
            row_ordinal,
            fresh,
            &state,
            (!result.removed.contains_key(id)).then_some(&row.values),
        )?;
        let mut claims = BTreeMap::new();
        if result.removed.contains_key(id) {
            for (constraint, claim) in &row.constraints.unique {
                let constraint =
                    coven_database_base::row_queries::constraint(database, &id.table, constraint)?;
                claims.insert(constraint, claim.value.clone());
            }
        }
        crate::merge::write_commit::store_claims(
            database,
            row_ordinal,
            fresh,
            &id.audience,
            &claims,
        )?;
        if let Some(rules) = result.removed.get(id) {
            let setters = state.cells().iter().map(|(n, c)| (n.clone(), c.write)).collect();
            crate::merge::loss_record::put_rules_loss(
                database,
                id,
                state.generation(),
                &columns,
                &setters,
                rules,
                loss,
            )?;
        } else if let Some(loss) = loss {
            crate::merge::loss_record::delete(database, loss)?;
        }
    }
    Ok(())
}

/// Visit dependencies first. `dependencies` are immediate: a surviving child
/// repointed before its old parent's native cascade, and a key or unique
/// claim vacated before another row takes it. `deferrable` orders a returning
/// child after its parent only where no immediate dependency runs the other
/// way: there the foreign key fails and defers to the commit
/// (`change_app_rows`). Any remaining back edge is a deferred cycle; native
/// actions still execute, and any constraint failure rolls back the write.
pub fn dependency_order(
    rows: BTreeSet<RowId>,
    dependencies: &BTreeMap<RowId, BTreeSet<RowId>>,
    deferrable: &BTreeMap<RowId, BTreeSet<RowId>>,
) -> Vec<RowId> {
    let mut dependencies = dependencies.clone();
    for (child, parents) in deferrable {
        for parent in parents {
            if !reaches(&dependencies, parent, child) {
                dependencies.entry(child.clone()).or_default().insert(parent.clone());
            }
        }
    }
    let mut visited = BTreeSet::new();
    let mut ordered = Vec::new();
    for root in &rows {
        let mut stack = vec![(root, false)];
        while let Some((row, finish)) = stack.pop() {
            if finish {
                ordered.push(row.clone());
                continue;
            }
            if !visited.insert(row) {
                continue;
            }
            stack.push((row, true));
            if let Some(next) = dependencies.get(row) {
                stack.extend(next.iter().filter(|r| rows.contains(*r)).map(|r| (r, false)));
            }
        }
    }
    ordered
}

/// Whether `from` depends on `to`, directly or through other dependencies.
pub fn reaches(dependencies: &BTreeMap<RowId, BTreeSet<RowId>>, from: &RowId, to: &RowId) -> bool {
    let mut seen = BTreeSet::new();
    let mut pending = vec![from];
    while let Some(row) = pending.pop() {
        if row == to {
            return true;
        }
        if seen.insert(row) {
            pending.extend(dependencies.get(row).into_iter().flatten());
        }
    }
    false
}

/// Put the row `id` with `values` in the app's table.
pub fn put(
    database: &StoreSql,
    table: &TableSchema,
    id: &RowId,
    values: &AppValues,
    visible: &AppView<'_>,
) -> Result<bool, DbError> {
    let before =
        visible.row(&(id.table.clone(), id.key.clone()))?.filter(|app| app.audience == id.audience);
    match before {
        Some(before) => {
            let changed: Vec<_> = table
                .columns
                .iter()
                .filter(|c| !c.generated && before.values[&c.name] != values[&c.name])
                .collect();
            if !changed.is_empty() {
                let parameters = changed
                    .iter()
                    .map(|c| sql_value(&values[&c.name]))
                    .chain(key_columns(table).iter().map(|c| sql_value(&before.values[&c.name])))
                    .collect::<Vec<_>>();
                let statement = format!(
                    "UPDATE main.{} SET {} WHERE {}",
                    identifier(&table.name),
                    changed
                        .iter()
                        .map(|c| format!("{}=?", identifier(&c.name)))
                        .collect::<Vec<_>>()
                        .join(","),
                    coven_database_base::write_rows::key_predicate(table)
                );
                changed_once(change_app_rows(database, || {
                    Ok(database.app_execute(&statement, params_from_iter(&parameters))?)
                })?)?;
            }
        }
        None => {
            let columns: Vec<_> = table.columns.iter().filter(|c| !c.generated).collect();
            let statement = format!(
                "INSERT INTO main.{} ({}) VALUES ({})",
                identifier(&table.name),
                columns.iter().map(|c| identifier(&c.name)).collect::<Vec<_>>().join(","),
                vec!["?"; columns.len()].join(",")
            );
            let parameters: Vec<_> = columns.iter().map(|c| sql_value(&values[&c.name])).collect();
            changed_once(change_app_rows(database, || {
                Ok(database.app_execute(&statement, params_from_iter(&parameters))?)
            })?)?;
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "removal_tests.rs"]
mod tests;
