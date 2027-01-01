//! Judging the rows of a snapshot by their tables' schemas (§9.3): a staging
//! judges those that it writes to a staging file, and a load those that it
//! copies to the writer (§16.2).

use coven_database_base::removal_sql;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::sql_value;
use coven_database_base::write_schema::{evaluation_name, ordinal, WriteSchema};
use coven_database_base::DbError;
use coven_database_domains::staging::snapshot_layout::TableLayout;
use coven_database_domains::staging::staged_rows::merged_values;
use sqlive::rusqlite::params_from_iter;
use sqlive::rusqlite::types::Value;
use sqlive::sql::identifier;

/// How many rows one statement for each part of their table's schema judges.
/// The temporary tables that judge them have no more, whatever the table's size.
pub const JUDGED_AT_ONCE: u16 = 500;

/// The rows of one synced table that wait for their verdicts, in a table that
/// has the columns of `layout`.
pub struct Unjudged<'a> {
    layout: &'a TableLayout,
    /// The table that has the rows.
    rows: String,
    /// The condition on the rows to judge, beside that they have no verdict.
    of: String,
    /// The columns that order the rows, which together name one.
    order: Vec<String>,
    /// The values of `order` in the last row before those to judge.
    after: Vec<Value>,
}

impl<'a> Unjudged<'a> {
    /// The rows that a load copied to the writer's table.
    pub fn installed(layout: &'a TableLayout) -> Self {
        Self {
            rows: layout.installed(),
            of: "1".to_owned(),
            order: vec![layout.column("key"), layout.column("audience")],
            // Every key is above the empty one.
            after: vec![Value::Blob(Vec::new()), Value::Text(String::new())],
            layout,
        }
    }

    /// The rows of the staging `staging`, in the staging file whose connection
    /// judges them, with a key above `after`.
    pub fn filed(layout: &'a TableLayout, staging: i64, after: &[u8]) -> Self {
        Self {
            rows: layout.filed("main"),
            of: format!("{}={staging}", layout.staging()),
            order: vec![layout.column("key")],
            after: vec![Value::Blob(after.to_vec())],
            layout,
        }
    }

    /// The condition that a row comes after (`>`), or not after (`<=`), the
    /// row whose values are the parameters from `first`.
    fn compared(&self, comparison: &str, first: usize) -> String {
        let parameters: Vec<_> =
            (first..first + self.order.len()).map(|number| format!("?{number}")).collect();
        format!("({}){comparison}({})", self.order.join(","), parameters.join(","))
    }
}

/// Judge each present row (§9.3), a batch at a time: a batch passes when
/// SQLite takes it in the table of each part, and the rows of a batch SQLite
/// refuses are judged one at a time, so that an error on a row's values
/// fails that row alone. A row that passes takes the generated values
/// SQLite computes from its merged values.
pub fn judge(
    db: &StoreSql,
    schema: &WriteSchema,
    mut unjudged: Unjudged<'_>,
) -> Result<(), DbError> {
    let table = unjudged.layout;
    let rules = &schema.rules[&table.table];
    if rules.parts.is_empty() {
        return Ok(());
    }
    let schema_table = schema.table(&table.table);
    let generated: Vec<_> = schema_table
        .columns
        .iter()
        .filter(|column| column.generated)
        .map(|column| identifier(&column.name))
        .collect();
    let rows = &unjudged.rows;
    let order = unjudged.order.join(",");
    let present = table.column("present");
    let passes = table.passes();
    let waiting = format!("{} AND {present}=1 AND {passes} IS NULL", unjudged.of);
    let next = format!(
        "SELECT {order} FROM {rows} WHERE {waiting} AND {} ORDER BY {order} LIMIT {JUDGED_AT_ONCE}",
        unjudged.compared(">", 1)
    );
    // The rows of one batch: those `next` gave, from after the last batch's
    // last row through this one's.
    let batch = format!(
        "{waiting} AND {} AND {}",
        unjudged.compared(">", 1),
        unjudged.compared("<=", 1 + unjudged.order.len())
    );
    let merged: Vec<_> = (0..table.columns.len())
        .map(|j| table.set_or_default(j, &table.setter_device(j), &table.value(j)))
        .collect();
    let evaluation = evaluation_name(schema_table);
    let ordinal = identifier(&ordinal(schema_table));
    // A row's ordinal in the temporary tables is one more than its number
    // here: ordinal 1 is the row that is judged or evaluated alone.
    let source = format!("SELECT {}+1,{} FROM {rows} WHERE {batch}", table.row(), merged.join(","));
    let passed = format!("UPDATE {rows} SET {passes}=1 WHERE {batch}");
    let assignments: Vec<_> = std::iter::once(format!("{passes}=1"))
        .chain(generated.iter().map(|column| format!("{column}=e.{column}")))
        .collect();
    let filled = format!(
        "UPDATE {rows} AS i SET {} FROM temp.{} AS e WHERE {batch} AND e.{ordinal}=i.{}+1",
        assignments.join(","),
        identifier(&evaluation),
        table.row()
    );
    loop {
        let named = db.query(&next, params_from_iter(&unjudged.after), |r| {
            (0..unjudged.order.len()).map(|column| r.get(column)).collect::<Result<Vec<Value>, _>>()
        })?;
        let Some(end) = named.last().cloned() else { break };
        let bounds: Vec<_> = unjudged.after.iter().chain(&end).cloned().collect();
        removal_sql::clear(db, schema_table, rules)?;
        if !removal_sql::all_pass(db, schema_table, rules, &source, &bounds)? {
            removal_sql::clear(db, schema_table, rules)?;
            for row in named {
                judge_row(db, schema, &unjudged, row)?;
            }
        } else if generated.is_empty() {
            db.execute(&passed, params_from_iter(&bounds))?;
        } else {
            db.execute(
                &removal_sql::staging_rows(&evaluation, schema_table, &source),
                params_from_iter(&bounds),
            )?;
            db.execute(&filled, params_from_iter(&bounds))?;
        }
        unjudged.after = end;
    }
    removal_sql::clear(db, schema_table, rules)
}

/// Judge the one row that the values `row` of the order name, finding each
/// part of its table's schema that fails on it.
fn judge_row(
    db: &StoreSql,
    schema: &WriteSchema,
    unjudged: &Unjudged<'_>,
    row: Vec<Value>,
) -> Result<(), DbError> {
    let table = unjudged.layout;
    let rules = &schema.rules[&table.table];
    let schema_table = schema.table(&table.table);
    let generated: Vec<_> = schema_table.columns.iter().filter(|column| column.generated).collect();
    let of_row = format!("{} AND {}", unjudged.of, unjudged.compared("=", 1));
    let values = merged_values(db, table, &unjudged.rows, &of_row, params_from_iter(&row))?;
    let passing = removal_sql::failures(db, schema_table, rules, &values)?.is_empty();
    let computed = if passing && !generated.is_empty() {
        Some(removal_sql::evaluate_values(db, schema_table, &values)?)
    } else {
        None
    };
    let first = 1 + row.len();
    let assignments: Vec<_> = std::iter::once(table.passes())
        .chain(generated.iter().map(|column| identifier(&column.name)))
        .enumerate()
        .map(|(at, column)| format!("{column}=?{}", first + at))
        .collect();
    let mut parameters = row;
    parameters.push(Value::Integer(passing.into()));
    parameters.extend(generated.iter().map(|column| match &computed {
        Some(computed) => sql_value(&computed[&column.name]),
        None => Value::Null,
    }));
    db.execute(
        &format!("UPDATE {} SET {} WHERE {of_row}", unjudged.rows, assignments.join(",")),
        params_from_iter(parameters),
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "snapshot_judging_tests.rs"]
mod tests;
