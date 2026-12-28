//! Runs an app's compiled reads on a store and counts their steps and rows, for the
//! app's test that no read's work grows faster than what it reads (api.md
//! E4).

use crate::types::Value;
use crate::{CovenError, CovenHandle, CovenResult, ToSql, WorkCounter};
use coven_database::sqlite_error_is_interrupted;
use sqlive_compose::growth::{DeclaredParameter, DeclaredRead, Ran, StatementName};
use std::collections::BTreeMap;

/// The SQLite steps and the rows of each statement of `reads` on this store, or
/// why the statement did not run to its end. `value` gives what a read's parameter binds, or none
/// where the app has no value for it, which the statement's entry says. A
/// statement that runs past `stop_after` steps stops there, and its entry says
/// so: a statement whose work grows with the square of its rows would run for
/// minutes on the largest store. The store's later reads run to their ends.
///
/// `run_reads` first replaces the planner's statistics with those of the
/// store's rows, so two stores with the same rows count the same steps. coven
/// gathers them in the background as a store fills, at moments that differ
/// from run to run, and SQLite picks a read's plan by them.
///
/// # Errors
///
/// Fails when the store can't be read.
pub async fn run_reads(
    handle: &CovenHandle,
    reads: &[DeclaredRead],
    stop_after: usize,
    value: impl Fn(&DeclaredRead, &DeclaredParameter) -> Option<Value>,
) -> CovenResult<BTreeMap<StatementName, Result<Ran, String>>> {
    let mut ran = BTreeMap::new();
    let mut runs = Vec::new();
    for read in reads {
        let bound: Result<Vec<(String, Value)>, String> = read
            .parameters
            .iter()
            .map(|parameter| match value(read, parameter) {
                Some(value) => Ok((format!(":{}", parameter.name), value)),
                None => Err(format!("no value for {}: {}", parameter.name, parameter.ty)),
            })
            .collect();
        for (name, statement) in read.statement_names().zip(&read.statements) {
            match &bound {
                Ok(bound) => runs.push((name, statement.sql.clone(), bound.clone())),
                Err(missing) => {
                    ran.insert(name, Err(missing.clone()));
                }
            }
        }
    }
    handle.test_replace_statistics().await?;
    let counter = WorkCounter::new();
    handle.test_track_work(counter.clone()).await?;
    handle.test_limit_read_steps(Some(stop_after)).await?;
    let read = handle
        .read(move |sql| {
            let results = runs.into_iter().map(|(name, text, bound)| {
                let bound: Vec<(&str, &dyn ToSql)> =
                    bound.iter().map(|(name, value)| (name.as_str(), value as _)).collect();
                counter.take();
                let result = sql.query(&text, bound.as_slice(), |_| Ok(()));
                let steps = counter.take().app_read_steps;
                let ran = result.map(|rows| Ran { steps, rows: rows.len() });
                let ran = ran.map_err(|error| match sqlite_error_is_interrupted(&error) {
                    true => format!("stopped after {steps} steps"),
                    false => error.to_string(),
                });
                (name, ran)
            });
            Ok::<_, CovenError>(results.collect::<Vec<_>>())
        })
        .await;
    let unlimited = handle.test_limit_read_steps(None).await;
    ran.extend(read?);
    unlimited?;
    Ok(ran)
}
