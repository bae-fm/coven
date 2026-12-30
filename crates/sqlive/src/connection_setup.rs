//! What the host registers on a connection as it opens, before any statement
//! runs: SQL functions and collations.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BTreeSet;

use rusqlite::functions::{Context, FunctionFlags};
use rusqlite::types::ToSql;

use crate::authorization::{FunctionCall, HostFunctions, Policy, SqlAuthorization};
use crate::snapshot_rows::SnapshotRows;

/// What a connection's setup may register.
pub struct Setup<'a, P: Policy> {
    connection: &'a rusqlite::Connection,
    functions: HostFunctions<P>,
    /// Where the setup keeps the tables whose rows the host keeps in memory,
    /// once registered, for its connection to read, and the rows for the
    /// connection's transactions to take.
    host_tables: &'a RefCell<Option<(crate::HostTables, SnapshotRows)>>,
}

impl<'a, P: Policy> Setup<'a, P> {
    pub(crate) fn new(
        connection: &'a rusqlite::Connection,
        authorization: &SqlAuthorization<P>,
        host_tables: &'a RefCell<Option<(crate::HostTables, SnapshotRows)>>,
    ) -> Self {
        Self { connection, functions: authorization.functions(), host_tables }
    }

    /// Read `tables`, whose rows the host keeps in memory, on this
    /// connection, each as a virtual table of its name (`host_tables.rs`).
    /// Every connection to one database registers the same tables, once.
    pub fn host_tables(&self, tables: &crate::HostTables) -> rusqlite::Result<()> {
        let rows = tables.snapshot_rows();
        crate::host_tables::register(tables, self.connection, &rows)?;
        let previous = self.host_tables.replace(Some((tables.clone(), rows)));
        assert!(previous.is_none(), "a connection registers its host tables once");
        Ok(())
    }

    /// Run `register` on `connection`, a connection a test opened itself,
    /// as the setup of a connection judged by `policy` would run it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_test_connection(
        connection: &rusqlite::Connection,
        policy: P,
        register: impl FnOnce(&Setup<'_, P>) -> rusqlite::Result<()>,
    ) -> rusqlite::Result<()> {
        let authorization = SqlAuthorization::new(
            std::sync::Arc::new(policy),
            crate::connection::KeptStatements::new().checked(),
        );
        register(&Setup::new(connection, &authorization, &RefCell::new(None)))
    }

    /// Register `function` as `name`. rusqlite turns a function's panic into
    /// an error that names no bug, so the authorizer catches the panic and
    /// records it as a bug: the statement fails with the bug's text, and the
    /// app's call fails with `Error::Bug` (E15).
    pub fn scalar_function<T: ToSql>(
        &self,
        name: &'static str,
        arguments: i32,
        flags: FunctionFlags,
        function: impl Fn(&FunctionCall<'_, P>) -> rusqlite::Result<T> + Send + 'static,
    ) -> rusqlite::Result<()> {
        self.connection.create_scalar_function(
            name,
            arguments,
            flags,
            self.functions.function(name, function),
        )
    }

    /// Register `function` as `name`, a name only known as the connection
    /// opens. Nothing catches a panic in it: the function ends the process
    /// itself, or doesn't panic.
    pub fn named_function<T: ToSql>(
        &self,
        name: &str,
        arguments: i32,
        flags: FunctionFlags,
        function: impl Fn(&Context<'_>) -> rusqlite::Result<T> + Send + 'static,
    ) -> rusqlite::Result<()> {
        self.connection
            .create_scalar_function(name, arguments, flags, move |context| function(context))
    }

    /// Register `compare` as the order the collation `name` gives text. SQLite
    /// calls it from several threads at once when helper threads sort the
    /// entries of an index.
    pub fn collation(
        &self,
        name: &str,
        compare: impl Fn(&str, &str) -> Ordering + Send + Sync + 'static,
    ) -> rusqlite::Result<()> {
        self.connection.create_collation(name, compare)
    }

    /// The names of the functions registered so far, SQLite's own included,
    /// in lowercase.
    pub fn function_names(&self) -> rusqlite::Result<BTreeSet<String>> {
        self.connection
            .prepare("SELECT DISTINCT lower(name) FROM pragma_function_list")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect()
    }
}
