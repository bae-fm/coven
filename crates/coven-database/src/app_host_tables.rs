//! The app's own host tables (E1): tables whose rows the app's process keeps
//! in memory beside coven's (`coven_schema::MEMORY_TABLES`), which app SQL
//! reads and joins and live queries follow, and which only the app's calls
//! to change their rows write.

use sqlive::rusqlite::{self, types::Value};
use sqlive::SqlValue;

/// The app's host table declarations, each one checked to make one table of
/// the main schema with a primary key and a name of the app's own.
#[derive(Clone, Debug, Default)]
pub(crate) struct AppHostTables {
    /// Each declaration, as the app gave it.
    declarations: Vec<&'static str>,
    /// Each declared table's name, as declared.
    names: Vec<String>,
}

impl AppHostTables {
    /// Check `declarations`: each makes, run after the ones before it, one
    /// table of the main schema and nothing else, with a primary key and a
    /// name without coven's prefix.
    pub(crate) fn check(declarations: &[&'static str]) -> Result<Self, crate::SchemaError> {
        let unusable = |declaration: &str, why: String| crate::SchemaError::HostTableDeclaration {
            declaration: declaration.to_owned(),
            why,
        };
        let connection = rusqlite::Connection::open_in_memory()
            .map_err(|error| unusable("", format!("SQLite opened no scratch database: {error}")))?;
        let mut names = Vec::new();
        for &declaration in declarations {
            let made =
                |connection: &rusqlite::Connection| -> rusqlite::Result<Vec<(String, String)>> {
                    connection
                        .prepare("SELECT type, name FROM sqlite_schema WHERE sql IS NOT NULL")?
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect()
                };
            let before =
                made(&connection).map_err(|error| unusable(declaration, error.to_string()))?;
            connection
                .execute_batch(declaration)
                .map_err(|error| unusable(declaration, error.to_string()))?;
            let after =
                made(&connection).map_err(|error| unusable(declaration, error.to_string()))?;
            let new: Vec<_> = after.into_iter().filter(|object| !before.contains(object)).collect();
            let [(kind, name)] = new.as_slice() else {
                return Err(unusable(
                    declaration,
                    format!("it makes {} objects of the main schema, not one table", new.len()),
                ));
            };
            if kind != "table" {
                return Err(unusable(declaration, format!("it makes a {kind}, not a table")));
            }
            if crate::internal_schema::reserved_name(name) {
                return Err(unusable(
                    declaration,
                    format!("{name} starts with coven's prefix coven_ or _coven_"),
                ));
            }
            let keyed: bool = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE pk > 0)",
                    [name],
                    |row| row.get(0),
                )
                .map_err(|error| unusable(declaration, error.to_string()))?;
            if !keyed {
                return Err(unusable(declaration, format!("{name} declares no primary key")));
            }
            names.push(name.clone());
        }
        Ok(Self { declarations: declarations.to_vec(), names })
    }

    /// Each declaration, as the app gave it.
    pub(crate) fn declarations(&self) -> &[&'static str] {
        &self.declarations
    }

    /// Each declared table's name, as declared.
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }
}

/// The rows of the app's host tables, as one change edits them
/// (`StoreDatabase::change_host_tables`). It reaches the app's tables alone,
/// never coven's.
pub struct HostTableRows<'a, 'rows> {
    rows: &'a mut sqlive::HostRows<'rows>,
    tables: &'a AppHostTables,
}

impl<'a, 'rows> HostTableRows<'a, 'rows> {
    pub(crate) fn new(rows: &'a mut sqlive::HostRows<'rows>, tables: &'a AppHostTables) -> Self {
        Self { rows, tables }
    }

    /// Put `row`, the values of `table`'s columns in the order its
    /// declaration gives them, in place of the row with its key if there is
    /// one, and say whether there was one. coven checks none of the
    /// declaration's types or constraints: the row holds the values as given.
    ///
    /// Panics when the app declares no host table named `table`, when `row`
    /// holds another number of values than the table has columns, or when
    /// its key holds a NULL.
    pub fn put(&mut self, table: &str, row: Vec<Value>) -> bool {
        self.declared(table);
        self.rows.put(table, row.into_iter().map(sql_value).collect())
    }

    /// Delete the row of `table` whose key is `key`, the values of its
    /// primary key's columns in the order the table declares those columns,
    /// if there is one.
    ///
    /// Panics when the app declares no host table named `table`.
    pub fn delete(&mut self, table: &str, key: &[Value]) {
        self.declared(table);
        let key: Vec<SqlValue> = key.iter().cloned().map(sql_value).collect();
        self.rows.delete(table, &key);
    }

    fn declared(&self, table: &str) {
        assert!(
            self.tables.names().any(|name| name.eq_ignore_ascii_case(table)),
            "the app declares no host table named {table}"
        );
    }
}

fn sql_value(value: Value) -> SqlValue {
    match value {
        Value::Null => SqlValue::Null,
        Value::Integer(value) => SqlValue::Integer(value),
        Value::Real(value) => SqlValue::Real(value),
        Value::Text(value) => SqlValue::Text(value.into_bytes()),
        Value::Blob(value) => SqlValue::Blob(value),
    }
}

#[cfg(test)]
#[path = "app_host_tables_tests.rs"]
mod tests;
