//! Filling tables before their indexes: a write that brings most of a table's
//! rows drops the table's indexes, puts the rows in, and makes the indexes
//! again, in the transaction that it is.
//!
//! SQLite brings each index up to date for each row that goes in. Rows that
//! come in one index's order come in no order for the others, so each of them
//! reads and writes a page somewhere in it for each row, and the time for one
//! row grows with the table. An index made from the rows that are there sorts
//! its entries first and writes each page once.

use super::HostSql;
use crate::authorization::{Policy, PolicyError};
use crate::sql::identifier;

/// The fewest rows that a fill brings for it to go without an index. Each index
/// dropped and made again changes the schema, so after the commit every
/// connection prepares its statements again, and sqlive reads each footprint
/// again. Below this many rows the fill saves under 20 ms (SPEC.md section 2).
const FEWEST_ROWS: u64 = 50_000;

/// The helper threads that sort the entries of an index, where the app's
/// settings leave `threads` unset.
const SORTING_THREADS: i64 = 4;

impl<P: Policy> HostSql<P> {
    /// Run `fill`, which inserts rows into `tables`, in the open transaction.
    /// `rows` is the size of the fill, one number for all of its tables. When
    /// it is [`FEWEST_ROWS`] or more, run `fill` without the indexes of each
    /// table that has fewer rows than that, and make those indexes again (SPEC.md section 2). When `fill` or an index fails with an
    /// index missing, the transaction rolls back, so none commits without its
    /// indexes.
    pub fn fill_then_index<T, E: From<PolicyError<P>>>(
        &self,
        tables: &[&str],
        rows: u64,
        fill: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.require_transaction()?;
        let mut dropped = Vec::new();
        if rows >= self.fewest_filled_rows() {
            for table in tables {
                if self.fewer_than(table, rows)? && !self.watches_inserts(table)? {
                    dropped.extend(self.indexes_of(table, tables)?);
                }
            }
        }
        if dropped.is_empty() {
            return fill(self);
        }
        self.rolled_back_unless_done(|| {
            for (name, _) in &dropped {
                self.change_indexes(&format!("DROP INDEX main.{}", identifier(name)))?;
            }
            let filled = fill(self)?;
            self.require_transaction()?;
            self.with_sorting_threads(|| {
                dropped.iter().try_for_each(|(_, sql)| self.change_indexes(sql))
            })?;
            Ok(filled)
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

    /// Whether `table` has fewer rows than `rows`. It counts no more of them.
    fn fewer_than(&self, table: &str, rows: u64) -> Result<bool, PolicyError<P>> {
        let rows = i64::try_from(rows)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        self.query_row(
            &format!("SELECT count(*)<?1 FROM (SELECT 1 FROM main.{} LIMIT ?1)", identifier(table)),
            [rows],
            |r| r.get(0),
        )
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
            // The first ON of a CREATE TRIGGER follows its event, or the
            // columns of an UPDATE.
            let tokens = crate::sql::tokens(&trigger)?;
            let event = tokens.windows(2).find(|pair| pair[1].word("on")).map(|pair| &pair[0]);
            if event.is_some_and(|event| event.word("insert")) {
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

    /// Drop an index of the main schema or make it again. Any other change of
    /// that schema stays refused once the open checked it.
    fn change_indexes(&self, sql: &str) -> Result<(), PolicyError<P>> {
        let _changing = self.authorization.changing_indexes();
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
