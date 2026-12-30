//! Filling tables before what follows their rows: a write that brings most of
//! a table's rows drops the table's indexes, or the triggers that run for each
//! of its rows, puts the rows in, and makes them again, in the transaction
//! that it is.
//!
//! SQLite brings each index up to date for each row that goes in. Rows that
//! come in one index's order come in no order for the others, so each of them
//! reads and writes a page somewhere in it for each row, and the time for one
//! row grows with the table. An index made from the rows that are there sorts
//! its entries first and writes each page once. A trigger runs for each row in
//! the same way, and a host that can make what the trigger keeps from the rows
//! that are there, in one statement, drops it for the fill.

use super::HostSql;
use crate::authorization::{Policy, PolicyError};
use crate::sql::identifier;
use std::collections::BTreeSet;

/// The fewest rows that a fill brings for it to go without an index or a
/// trigger. Each one dropped and made again changes the schema, so after the
/// commit every connection prepares its statements again, and sqlive reads
/// each footprint again. Below this many rows a fill without an index saves
/// under 20 ms (SPEC.md section 2).
const FEWEST_ROWS: u64 = 50_000;

/// The helper threads that sort the entries of an index, where the app's
/// settings leave `threads` unset.
const SORTING_THREADS: i64 = 4;

/// An index or a trigger that a fill goes without.
struct Dropped {
    /// The statement that drops it.
    drop: String,
    /// The statement that makes it again.
    make: String,
    /// Whether it stays while the rows go in, and is dropped only to be made
    /// again after one that was dropped before it.
    stays: bool,
}

/// The change that fires a trigger.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TriggerEvent {
    /// An inserted row.
    Insert,
    /// An updated row.
    Update,
    /// A deleted row.
    Delete,
}

/// The change that fires the trigger whose `CREATE TRIGGER` is `sql`.
pub fn trigger_event(sql: &str) -> rusqlite::Result<Option<TriggerEvent>> {
    // The first ON of a CREATE TRIGGER follows its event, or the columns of an
    // UPDATE, and the event is the last of these words before it.
    let tokens = crate::sql::tokens(sql)?;
    Ok(tokens.iter().take_while(|token| !token.word("on")).fold(None, |found, token| {
        [
            ("insert", TriggerEvent::Insert),
            ("update", TriggerEvent::Update),
            ("delete", TriggerEvent::Delete),
        ]
        .into_iter()
        .find_map(|(word, event)| token.word(word).then_some(event))
        .or(found)
    }))
}

impl<P: Policy> HostSql<P> {
    /// Run `fill`, which inserts rows into `tables`, in the open transaction.
    /// `rows` is the size of the fill, one number for all of its tables. When
    /// it is 50,000 or more, run `fill` without the indexes of each table that
    /// has fewer than `rows` rows, and make those indexes again (SPEC.md
    /// section 2). When `fill` or an index fails with an index missing, the
    /// transaction rolls back, so none commits without its indexes.
    pub fn fill_then_index<T, E: From<PolicyError<P>>>(
        &self,
        tables: &[&str],
        rows: u64,
        fill: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.require_transaction()?;
        let mut dropped = Vec::new();
        for table in tables {
            if self.brings_most_rows(&[table], rows)? && !self.watches_inserts(table)? {
                dropped.extend(self.indexes_of(table, tables)?.into_iter().map(|(name, sql)| {
                    Dropped {
                        drop: format!("DROP INDEX main.{}", identifier(&name)),
                        make: sql,
                        stays: false,
                    }
                }));
            }
        }
        if dropped.is_empty() {
            return fill(self);
        }
        let filled = self.without::<T, E>(&dropped, || {
            #[cfg(any(test, feature = "test-utils"))]
            self.test_point(&format!("indexes dropped from {}", tables.join(",")));
            let filled = fill(self)?;
            #[cfg(any(test, feature = "test-utils"))]
            self.test_point(&format!("filled {}", tables.join(",")));
            Ok(filled)
        })?;
        #[cfg(any(test, feature = "test-utils"))]
        self.test_point(&format!("indexes made on {}", tables.join(",")));
        Ok(filled)
    }

    /// Run `run` in the open transaction without the triggers of the main
    /// schema named in `triggers`, and make them again, so that the triggers
    /// of each table stay in the order in which they were made (SPEC.md
    /// section 2). When `run` or a trigger fails with one missing, the
    /// transaction rolls back, so none commits without its triggers.
    pub fn without_triggers<T, E: From<PolicyError<P>>>(
        &self,
        triggers: &[&str],
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.require_transaction()?;
        if triggers.is_empty() {
            return run(self);
        }
        let listed = self.query(
            "SELECT name,tbl_name,sql FROM main.sqlite_schema WHERE type='trigger' ORDER BY rowid",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )?;
        // The tables, lowercase, with a trigger dropped so far in the order.
        let mut disturbed = BTreeSet::new();
        let mut dropped = Vec::new();
        for (name, table, sql) in listed {
            let named = triggers.iter().any(|wanted| wanted.eq_ignore_ascii_case(&name));
            let table = table.to_ascii_lowercase();
            if named {
                disturbed.insert(table);
            } else if !disturbed.contains(&table) {
                continue;
            }
            // SQLite keeps a trigger's SQL from its name on, after these
            // words. Naming the schema keeps the trigger off a temporary
            // table that hides its own.
            let body = sql
                .strip_prefix("CREATE TRIGGER ")
                .expect("SQLite keeps a trigger's SQL after CREATE TRIGGER");
            dropped.push(Dropped {
                drop: format!("DROP TRIGGER main.{}", identifier(&name)),
                make: format!("CREATE TRIGGER main.{body}"),
                stays: !named,
            });
        }
        self.without(&dropped, || run(self))
    }

    /// Whether `rows` new rows are most of the rows of `tables`: [`FEWEST_ROWS`]
    /// or more, and more than `tables` have together. It counts no more of
    /// their rows than `rows`.
    pub fn brings_most_rows(&self, tables: &[&str], rows: u64) -> Result<bool, PolicyError<P>> {
        if rows == 0 || rows < self.fewest_filled_rows() {
            return Ok(false);
        }
        // The rows that `tables` may have, past those counted, and more.
        let mut left = rows;
        for table in tables {
            let limit = i64::try_from(left)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let found: i64 = self.query_row(
                &format!(
                    "SELECT count(*) FROM (SELECT 1 FROM main.{} LIMIT ?1)",
                    identifier(table)
                ),
                [limit],
                |r| r.get(0),
            )?;
            left -= found.unsigned_abs();
            if left == 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Run `run` without what `dropped` names, but what stays during it, and
    /// make each again, in the order of `dropped`.
    fn without<T, E: From<PolicyError<P>>>(
        &self,
        dropped: &[Dropped],
        run: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        if dropped.is_empty() {
            return run();
        }
        self.rolled_back_unless_done(|| {
            for object in dropped.iter().filter(|object| !object.stays) {
                self.remake(&object.drop)?;
            }
            let ran = run()?;
            self.require_transaction()?;
            for object in dropped.iter().filter(|object| object.stays) {
                self.remake(&object.drop)?;
            }
            self.with_sorting_threads(|| {
                dropped.iter().try_for_each(|object| self.remake(&object.make))
            })?;
            Ok(ran)
        })
    }

    /// [`FEWEST_ROWS`], or what a test chose in its place.
    fn fewest_filled_rows(&self) -> u64 {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(rows) = self.fewest_filled_rows.get() {
            return rows;
        }
        FEWEST_ROWS
    }

    /// Fill without indexes from `rows` rows on, from now on, so that a test
    /// needs no more of them than it checks.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_fill_without_indexes_from(&self, rows: u64) {
        self.fewest_filled_rows.set(Some(rows));
    }

    /// Whether a trigger runs for each row that goes into `table`. It may read
    /// the table by any of its indexes.
    fn watches_inserts(&self, table: &str) -> Result<bool, PolicyError<P>> {
        let triggers = self.query(
            "SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND tbl_name=?1 COLLATE NOCASE
             UNION ALL
             SELECT sql FROM temp.sqlite_schema WHERE type='trigger' AND tbl_name=?1 COLLATE NOCASE",
            [table],
            |r| r.get::<_, String>(0),
        )?;
        for trigger in triggers {
            if trigger_event(&trigger)? == Some(TriggerEvent::Insert) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The name and SQL of each index of `table` that a fill can go without,
    /// in the schema's order. These stay:
    ///
    /// - An index that SQLite made for a PRIMARY KEY or UNIQUE constraint. It
    ///   has no SQL, and nothing can drop it.
    /// - An index of the columns that a foreign key refers to: SQLite refuses
    ///   to insert into the parent without a unique one.
    /// - An index whose first column a foreign key of `table` takes from, when
    ///   the key refers to one of the `filled` tables, `table` itself among
    ///   them. While such a key is unsatisfied, SQLite searches `table` by that
    ///   column for each row that goes into the parent.
    /// - Those of a table that a temporary one hides: the index's SQL names
    ///   its table without a schema, so SQLite would make it on the other.
    fn indexes_of(
        &self,
        table: &str,
        filled: &[&str],
    ) -> Result<Vec<(String, String)>, PolicyError<P>> {
        let places = (0..filled.len()).map(|n| format!("?{}", n + 2)).collect::<Vec<_>>().join(",");
        self.query(
            &format!(
                "SELECT i.name,i.sql FROM main.sqlite_schema AS i
             WHERE i.type='index' AND i.tbl_name=?1 COLLATE NOCASE AND i.sql IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM temp.sqlite_schema AS h
               WHERE h.type IN ('table','view') AND h.name=?1 COLLATE NOCASE)
             AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema AS c
               JOIN pragma_foreign_key_list(c.name,'main') AS f
               WHERE c.type='table' AND f.\"table\"=?1 COLLATE NOCASE
               AND NOT EXISTS(SELECT 1 FROM pragma_index_info(i.name,'main') AS k
                 WHERE NOT EXISTS(SELECT 1 FROM pragma_foreign_key_list(c.name,'main') AS g
                   WHERE g.id=f.id AND g.\"to\"=k.name COLLATE NOCASE)))
             AND NOT EXISTS(SELECT 1 FROM pragma_index_info(i.name,'main') AS k
               JOIN pragma_foreign_key_list(?1,'main') AS f ON f.\"from\"=k.name COLLATE NOCASE
               WHERE k.seqno=0 AND f.\"table\" COLLATE NOCASE IN ({places}))
             ORDER BY i.rowid"
            ),
            rusqlite::params_from_iter(std::iter::once(&table).chain(filled)),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    }

    /// Drop an index or trigger of the main schema, or make it again. Any
    /// other change of that schema stays refused once the open checked it.
    fn remake(&self, sql: &str) -> Result<(), PolicyError<P>> {
        let _remaking = self.authorization.remaking();
        // A write may hold the cookie it read before this change.
        self.forget_schema_cookie();
        self.batch(sql)
    }

    /// Run `sort` with [`SORTING_THREADS`] helper threads where the app's
    /// settings leave `threads` unset, and with the app's number where they set
    /// it, 0 included. A rollback restores no setting, so the earlier number
    /// comes back when `sort` fails too.
    fn with_sorting_threads(
        &self,
        sort: impl FnOnce() -> Result<(), PolicyError<P>>,
    ) -> Result<(), PolicyError<P>> {
        if self.app_chose_threads {
            return sort();
        }
        let before: i64 = self.query_row("PRAGMA threads", [], |r| r.get(0))?;
        self.batch(&format!("PRAGMA threads={SORTING_THREADS}"))?;
        let sorted = sort();
        self.batch(&format!("PRAGMA threads={before}"))?;
        sorted
    }
}

#[cfg(test)]
#[path = "fill_then_index_tests.rs"]
mod tests;
