//! Runs an app's compiled reads on a store and counts their steps and rows, for the
//! app's test that no read's work grows faster than what it reads (api.md
//! E4).

use crate::types::Value;
use crate::{CovenError, CovenHandle, CovenResult, ToSql, WorkCounter};
use sqlive_compose::growth::{DeclaredParameter, DeclaredRead, Ran, StatementName};
use std::collections::BTreeMap;

/// The SQLite steps and the rows of each statement of `reads` on this store, or
/// why the statement did not run. `value` gives what a read's parameter binds, or none
/// where the app has no value for it, which the statement's entry says.
///
/// # Errors
///
/// Fails when the store can't be read.
pub async fn run_reads(
    handle: &CovenHandle,
    reads: &[DeclaredRead],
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
    let counter = WorkCounter::new();
    handle.test_track_work(counter.clone()).await?;
    ran.extend(
        handle
            .read(move |sql| {
                let results = runs.into_iter().map(|(name, text, bound)| {
                    let bound: Vec<(&str, &dyn ToSql)> =
                        bound.iter().map(|(name, value)| (name.as_str(), value as _)).collect();
                    counter.take();
                    let result = sql.query(&text, bound.as_slice(), |_| Ok(()));
                    let steps = counter.take().app_read_steps;
                    let ran = result.map(|rows| Ran { steps, rows: rows.len() });
                    (name, ran.map_err(|error| error.to_string()))
                });
                Ok::<_, CovenError>(results.collect::<Vec<_>>())
            })
            .await?,
    );
    Ok(ran)
}
