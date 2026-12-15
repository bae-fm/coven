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
    let mut dependencies = BTreeMap::<RowId, BTreeSet<RowId>>::new();
    // A returning child's parent is put first when it can be; foreign keys are
    // deferred, so this order yields to unique claims, which SQLite checks at
    // once (§9.2).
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
                for old in removed_visible
                    .iter()
                    .filter(|old| old.table == parent.table && old.key == parent.key)
                {
                    dependencies.entry(id.clone()).or_default().insert(old.clone());
                }
            }
        }
        for old in removed_visible.iter().filter(|old| old.table == id.table && old.key == id.key) {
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
        let mut deferred = Deferral::new(database);
        for id in ordered {
            let table = schema.table(&id.table);
            if removed_visible.contains(&id) {
                // A native CASCADE may have already deleted another member of
                // a removal cycle. No surviving synced child remains attached.
                if let Some(values) =
                    coven_database_base::write_rows::read_values(database, table, &id.key)?
                {
                    deferred.before_change()?;
                    changed_once(database.app_execute(
                        &format!(
                            "DELETE FROM main.{} WHERE {}",
                            identifier(&table.name),
                            coven_database_base::write_rows::key_predicate(table)
                        ),
                        params_from_iter(
                            key_columns(table).iter().map(|c| sql_value(&values[&c.name])),
                        ),
                    )?)?;
                }
            } else {
                let values = view.evaluated(&id)?.values;
                put(database, table, &id, &values, visible, &mut deferred)?;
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

/// Whether foreign keys are deferred for the rest of the transaction, so the
/// rows put back and taken out may pass through states their keys reject.
/// Setting a flag PRAGMA expires every statement prepared on the connection,
/// the app's included, so it is set only before materialization changes an
/// app row, and once per transaction: SQLite clears it at COMMIT and ROLLBACK.
/// One transaction's materialization holds it, on that transaction's
/// connection.
pub struct Deferral<'a> {
    database: &'a StoreSql,
    deferred: bool,
}

impl<'a> Deferral<'a> {
    /// A deferral of changes to `database`.
    pub fn new(database: &'a StoreSql) -> Self {
        Self { database, deferred: false }
    }

    /// Run what must happen before the next change.
    pub fn before_change(&mut self) -> Result<(), DbError> {
        if !self.deferred
            && !self.database.query_row("PRAGMA defer_foreign_keys", [], |r| r.get::<_, bool>(0))?
        {
            self.database.batch("PRAGMA defer_foreign_keys=ON")?;
        }
        self.deferred = true;
        Ok(())
    }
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
/// way: SQLite defers that foreign-key check to commit. Any remaining back edge
/// is a deferred cycle; native actions still execute, and any constraint
/// failure rolls back the write.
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
    deferred: &mut Deferral<'_>,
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
                deferred.before_change()?;
                let parameters = changed
                    .iter()
                    .map(|c| sql_value(&values[&c.name]))
                    .chain(key_columns(table).iter().map(|c| sql_value(&before.values[&c.name])))
                    .collect::<Vec<_>>();
                changed_once(database.app_execute(
                    &format!(
                        "UPDATE main.{} SET {} WHERE {}",
                        identifier(&table.name),
                        changed
                            .iter()
                            .map(|c| format!("{}=?", identifier(&c.name)))
                            .collect::<Vec<_>>()
                            .join(","),
                        coven_database_base::write_rows::key_predicate(table)
                    ),
                    params_from_iter(parameters),
                )?)?;
            }
        }
        None => {
            deferred.before_change()?;
            let columns: Vec<_> = table.columns.iter().filter(|c| !c.generated).collect();
            changed_once(database.app_execute(
                &format!(
                    "INSERT INTO main.{} ({}) VALUES ({})",
                    identifier(&table.name),
                    columns.iter().map(|c| identifier(&c.name)).collect::<Vec<_>>().join(","),
                    vec!["?"; columns.len()].join(",")
                ),
                params_from_iter(columns.iter().map(|c| sql_value(&values[&c.name]))),
            )?)?;
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "removal_tests.rs"]
mod tests;
