//! Materialize the affected removal region in the same writer transaction.
use crate::apply::app_rows::{AppRows, Change, Plan};
use crate::history::removal_view::DatabaseRemovalView;
use crate::merge::write_commit::StoredGeneration;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::{AppKey, AppView};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_merge::{RemovalResult, RowId};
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
    let mut changes = BTreeMap::<AppKey, Change>::new();
    // Keys that another audience's row shows from now on (§15.4).
    let mut replaced = BTreeSet::<AppKey>::new();
    let mut leaving = Vec::new();
    for id in &result.region {
        if result.removed.contains_key(id) || !view.state(id)?.present() {
            leaving.push(id);
            continue;
        }
        let key = (id.table.clone(), id.key.clone());
        let app = visible.row(&key)?;
        if app.as_ref().is_some_and(|app| app.audience != id.audience) {
            replaced.insert(key.clone());
        }
        let values = view.evaluated(id)?.values;
        let table = schema.table(&id.table);
        if app.as_ref().is_some_and(|app| {
            table.synced_columns().all(|c| app.values[&c.name] == values[&c.name])
        }) {
            continue;
        }
        changes.insert(key, Change::Put(id.clone()));
    }
    for id in leaving {
        let key = (id.table.clone(), id.key.clone());
        let app = visible.row(&key)?;
        if app.is_some_and(|app| app.audience == id.audience) && !replaced.contains(&key) {
            changes.insert(key, Change::Delete);
        }
    }
    let plan = plan(changes, visible, view, result)?;
    applying(database, |database| {
        AppRows::new(database, schema, visible, view).change(plan)?;
        record(database, call, view, result, stored)
    })
}

/// The rows each of `changes` waits for, where the app's tables show `visible`:
/// - a row that goes waits for each child to leave it, or its cascade would
///   take a child that stays;
/// - a row that takes a unique value waits for the row that shows it, since
///   SQLite checks unique values at once (§9.2);
/// - a row follows its new parent, where that parent doesn't wait for it. A
///   foreign key that fails can wait for the commit (`change_app_rows`).
fn plan(
    changes: BTreeMap<AppKey, Change>,
    visible: &AppView<'_>,
    view: &DatabaseRemovalView<'_>,
    result: &RemovalResult,
) -> Result<Plan, DbError> {
    let mut plan = Plan::new(changes);
    let mut holders = BTreeMap::new();
    let mut waits = Vec::new();
    let mut follows = Vec::new();
    for (row, (key, _)) in plan.rows().iter().enumerate() {
        let Some(app) = visible.row(key)? else { continue };
        waits.extend(
            app.parents
                .values()
                .filter_map(|parent| plan.deletes(parent))
                .map(|parent| (parent, row)),
        );
        for (constraint, value) in
            view.unique_values(&coven_database_base::write_rows::row_id(key, &app), &app.values)?
        {
            holders.insert((&key.0, constraint, value), row);
        }
    }
    for (row, (key, change)) in plan.rows().iter().enumerate() {
        let Change::Put(id) = change else { continue };
        for reference in result.references[id].values() {
            if let coven_merge::ReferenceValue::Original { parent, .. } = reference {
                let parent = (parent.row.table.clone(), parent.row.key.clone());
                follows.extend(plan.position(&parent).map(|parent| (row, parent)));
            }
        }
        for (constraint, claim) in view.evaluated(id)?.constraints.unique {
            if let Some(holder) = holders.get(&(&key.0, constraint, claim.value)) {
                waits.push((row, *holder));
            }
        }
    }
    for (row, other) in waits {
        plan.wait(row, other);
    }
    for (row, parent) in follows {
        plan.follow(row, parent);
    }
    Ok(plan)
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
            #[cfg(any(test, feature = "test-utils"))]
            database.test_point("keys deferred");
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
