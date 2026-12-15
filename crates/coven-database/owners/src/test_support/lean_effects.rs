//! The runner input of a write's foreign-key actions, against the Lean model's
//! `ForeignKey.consequence` and `evaluate` (B18).

use coven_database_base::write_rows::{column_name, key_columns, target_columns};
use coven_database_base::write_schema::WriteSchema;
use coven_database_domains::test_support::Classified;
use coven_format::value::Value;
use coven_format::write::{Half, Step};
use coven_merge::{Operation, RowId};
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub struct Ids {
    pub rows: BTreeMap<RowId, usize>,
    pub columns: BTreeMap<(String, String), usize>,
    pub values: Vec<Value>,
}

impl Ids {
    fn row(&mut self, row: &RowId) -> usize {
        let next = self.rows.len();
        *self.rows.entry(row.clone()).or_insert(next)
    }
    fn column(&mut self, table: &str, column: &str) -> usize {
        let next = self.columns.len();
        *self.columns.entry((table.to_owned(), column.to_owned())).or_insert(next)
    }
    fn value(&mut self, value: &Value) -> Option<usize> {
        if *value == Value::Null {
            return None;
        }
        Some(match self.values.iter().position(|v| v == value) {
            Some(index) => index,
            None => {
                self.values.push(value.clone());
                self.values.len() - 1
            }
        })
    }
}

pub fn action(rule: &str) -> &'static str {
    match rule.to_ascii_uppercase().as_str() {
        "CASCADE" => "cascade",
        "SET NULL" => "setNull",
        "RESTRICT" => "restrict",
        _ => "noAction",
    }
}

pub fn step_of(operations: &Classified, (row, sequence): &(RowId, u32)) -> Step {
    operations.steps[row].iter().find(|step| step.sequence == *sequence).unwrap().clone()
}

pub fn key_values(schema: &WriteSchema, row: &RowId) -> BTreeMap<String, Value> {
    let table = schema.table(&row.table);
    key_columns(table)
        .into_iter()
        .map(|c| c.name.clone())
        .zip(coven_format::key::decode_key(&row.key).unwrap())
        .collect()
}

pub fn effect(
    ids: &mut Ids,
    schema: &WriteSchema,
    operations: &Classified,
    row: &RowId,
    step: &Step,
    order: Option<&[String]>,
) -> Json {
    let id = ids.row(row);
    let (kind, cells) = match &step.change.operation {
        Operation::Delete if step.half == Half::OldKey => {
            let (new_row, _) = operations
                .steps
                .iter()
                .flat_map(|(r, steps)| steps.iter().map(move |s| (r, s)))
                .find(|(r, s)| s.sequence == step.sequence && r.table == row.table && *r != row)
                .expect("the key update's insert half");
            let old = key_values(schema, row);
            let cells: Vec<_> = key_values(schema, new_row)
                .into_iter()
                .filter(|(c, v)| old.get(c) != Some(v))
                .map(|(c, v)| json!({"column": ids.column(&row.table, &c), "value": ids.value(&v)}))
                .collect();
            (1, cells)
        }
        Operation::Delete => (2, Vec::new()),
        Operation::Insert(columns) | Operation::Update(columns) => {
            let names: Vec<String> = match order {
                Some(order) => order.to_vec(),
                None => columns.keys().cloned().collect(),
            };
            let cells = names
                .iter()
                .map(|c| {
                    json!({"column": ids.column(&row.table, c), "value": ids.value(&columns[c].value)})
                })
                .collect();
            (if matches!(step.change.operation, Operation::Insert(_)) { 0 } else { 1 }, cells)
        }
    };
    json!({"row": id, "generation": step.change.generation, "kind": kind, "cells": cells})
}

pub fn effects(schema: &WriteSchema, operations: &Classified, every_direct: bool) -> (Json, Ids) {
    let mut ids = Ids::default();
    let mut references = Vec::new();
    let mut direct = Vec::new();
    let mut derived = Vec::new();
    let mut roots = BTreeSet::new();
    for ((row, sequence), cause) in &operations.causes {
        let step = step_of(operations, &(row.clone(), *sequence));
        let parent_step = step_of(operations, cause);
        let (parent, _) = cause;
        let child_table = schema.table(&row.table);
        let parent_table = schema.table(&parent.table);
        let key = child_table
            .foreign_keys
            .iter()
            .find(|key| key.target.eq_ignore_ascii_case(&parent.table))
            .expect("the action's foreign key");
        let columns: Vec<String> =
            key.columns.iter().map(|c| column_name(child_table, c).to_owned()).collect();
        let targets = target_columns(parent_table, key);
        let old = key_values(schema, parent);
        references.push(json!({
            "parent": ids.row(parent), "parentGeneration": parent_step.change.generation,
            "child": ids.row(row), "childGeneration": step.change.generation,
            "columns": columns.iter().map(|c| ids.column(&row.table, c)).collect::<Vec<_>>(),
            "oldKey": targets.iter().map(|t| ids.value(&old[t])).collect::<Vec<_>>(),
            "onDelete": action(&key.on_delete), "onUpdate": action(&key.on_update),
            "childValues": [],
            "parentColumns": targets.iter().map(|t| ids.column(&parent.table, t)).collect::<Vec<_>>(),
        }));
        // The chain of causes back to the direct root.
        let mut path = vec![row.clone()];
        let mut at = cause.clone();
        loop {
            path.push(at.0.clone());
            match operations.causes.get(&at) {
                Some(cause) => at = cause.clone(),
                None => break,
            }
        }
        if roots.insert(at.clone()) {
            let root = step_of(operations, &at);
            direct.push(effect(&mut ids, schema, operations, &at.0, &root, None));
        }
        path.reverse();
        let proposed = effect(&mut ids, schema, operations, row, &step, Some(&columns));
        derived.push(json!({
            "path": path.iter().map(|r| ids.row(r)).collect::<Vec<_>>(),
            "effect": proposed,
        }));
    }
    if every_direct {
        let mut present: BTreeSet<RowId> = roots.iter().map(|(row, _)| row.clone()).collect();
        for (row, steps) in &operations.steps {
            // One effect per row: its first direct step.
            let first = steps
                .iter()
                .find(|step| !operations.causes.contains_key(&(row.clone(), step.sequence)));
            if let Some(step) = first {
                if present.insert(row.clone()) {
                    direct.push(effect(&mut ids, schema, operations, row, step, None));
                }
            }
        }
    }
    (
        json!({"mode": "effects", "references": references, "direct": direct, "derived": derived}),
        ids,
    )
}
