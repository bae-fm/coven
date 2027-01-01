//! Another database file that the host attaches to a connection
//! (SPEC.md section 1).

use super::HostSql;
use crate::authorization::{Policy, PolicyError};
use rusqlite::types::{ToSqlOutput, ValueRef};
use std::path::Path;

impl<P: Policy> HostSql<P> {
    /// Attach the database at `path` under the name `schema`, by which the
    /// host's SQL names its tables. SQLite refuses it in a transaction, and a
    /// write transaction that begins later begins on this database too.
    pub fn attach(&self, path: &Path, schema: &str) -> Result<(), PolicyError<P>> {
        let path = crate::sqlite_path::sqlite_path(path)?;
        let path = ToSqlOutput::Borrowed(ValueRef::Text(path.as_os_str().as_encoded_bytes()));
        self.execute_once(&format!("ATTACH ?1 AS {}", crate::sql::identifier(schema)), [path])
    }

    /// Detach the database that [`Self::attach`] gave the name `schema`.
    /// SQLite refuses it in a transaction that has read the database.
    pub fn detach(&self, schema: &str) -> Result<(), PolicyError<P>> {
        self.execute_once(&format!("DETACH {}", crate::sql::identifier(schema)), [])
    }

    /// Run a statement whose text no later call has, so the cache keeps none of
    /// it.
    fn execute_once<Q: rusqlite::Params>(
        &self,
        sql: &str,
        params: Q,
    ) -> Result<(), PolicyError<P>> {
        let ran = {
            let _scope = self.authorization.internal();
            self.connection.execute(sql, params).map(drop)
        };
        self.judged(ran)
    }
}

#[cfg(test)]
#[path = "attached_database_tests.rs"]
mod tests;
