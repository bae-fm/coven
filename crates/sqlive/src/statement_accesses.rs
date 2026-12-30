//! What the statements a host prepares read and write, as SQLite reports it,
//! so a host can check a trigger or a statement before anything runs it.

use super::HostSql;
use crate::authorization::{Access, Policy, PolicyError};
use rusqlite::config::DbConfig;

impl<P: Policy> HostSql<P> {
    /// Run `run`, and give each table of the main schema that SQLite reported
    /// a statement it prepared reads or writes, with the triggers and views
    /// compiled into it and its foreign keys' actions and checks. A statement
    /// kept from an earlier run isn't prepared again, so it adds nothing:
    /// `run` prepares through `prepare_host` or `app_batch_each`.
    pub fn accesses<T, E>(
        &self,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<(T, Vec<Access>), E> {
        let observed = self.authorization.observe_accesses();
        let ran = run(self)?;
        Ok((ran, observed.accesses()))
    }

    /// Prepare `change` as the host's own statement, without running it, and
    /// give what the triggers it would fire, and the views they read, do to
    /// the tables of the main schema. SQLite compiles it with foreign keys
    /// off: a foreign key's check reads the other table under the name of the
    /// trigger whose statement causes it, which would pass for the trigger's
    /// own read.
    pub fn trigger_accesses(&self, change: &str) -> Result<Vec<Access>, PolicyError<P>> {
        self.connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, false)?;
        let prepared = self.accesses(|db| db.prepare_host(change));
        // Every connection of sqlive's keeps foreign keys on (SPEC.md
        // section 10).
        self.connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
        let ((), accesses) = prepared?;
        Ok(accesses.into_iter().filter(|access| access.accessor.is_some()).collect())
    }
}

#[cfg(test)]
#[path = "statement_accesses_tests.rs"]
mod tests;
