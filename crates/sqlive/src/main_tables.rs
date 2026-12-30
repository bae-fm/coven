//! The main schema's tables as SQLite lists them at one moment. A connection
//! shapes them for its captures and live reads (`table_shapes.rs`), and a
//! host reads its own facts about the schema from them.

use super::HostSql;
use crate::authorization::Policy;
use crate::authorization::PolicyError;

/// The tables of the main schema but SQLite's own, as SQLite listed them at
/// one moment.
#[derive(Debug)]
pub struct MainTables {
    cookie: i64,
    /// By name, which [`Self::table`] searches.
    tables: Vec<ListedTable>,
    virtual_tables: Vec<String>,
}

/// One table whose rows SQLite stores itself: an ordinary table, or a shadow
/// table, which holds rows of a virtual table.
#[derive(Debug)]
pub struct ListedTable {
    /// Its name as the schema stores it.
    pub name: String,
    /// Whether it is a shadow table.
    pub shadow: bool,
    /// What its rowid is.
    pub rowid: Rowid,
    /// Its columns, in declared order.
    pub columns: Vec<ListedColumn>,
}

/// What a table's rowid is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rowid {
    /// It has none: the table is `WITHOUT ROWID`.
    Absent,
    /// Its primary key, which is one `INTEGER` column with no index of its
    /// own.
    Key,
    /// An address beside its columns, which no declared primary key is.
    Hidden,
}

/// One column, as `pragma_table_xinfo` gives it.
#[derive(Debug)]
pub struct ListedColumn {
    /// Its name as the schema stores it.
    pub name: String,
    /// The type it declares, as SQLite reports it.
    pub declared_type: String,
    /// Whether it declares NOT NULL.
    pub not_null: bool,
    /// The SQL of its default, if it declares one.
    pub default: Option<String>,
    /// Its place in the primary key, from 1, or 0 when it is no part of it.
    pub primary_key: u32,
    /// Whether it is generated, or a virtual table's module hides it.
    pub hidden: bool,
}

impl MainTables {
    /// SQLite's schema cookie as it was just before SQLite listed the tables.
    pub fn cookie(&self) -> i64 {
        self.cookie
    }

    /// Each table whose rows SQLite stores itself, by name.
    pub fn tables(&self) -> &[ListedTable] {
        &self.tables
    }

    /// The names of the virtual tables, as the schema stores them.
    pub fn virtual_tables(&self) -> &[String] {
        &self.virtual_tables
    }

    /// The stored table of this name, spelled as the schema stores it.
    pub fn table(&self, name: &str) -> Option<&ListedTable> {
        let found = self.tables.binary_search_by(|table| table.name.as_str().cmp(name));
        Some(&self.tables[found.ok()?])
    }
}

/// Each column of each stored table of the schema `?1`, or of its table named
/// `?2` alone, in one statement. The last value answers, on the row of an
/// `INTEGER` column that is its table's whole primary key, whether that key
/// has an index of its own: a key of another type or of several columns always
/// has one, so SQLite is asked about no other table. `pragma_table_list` given
/// a name lists the tables of that name alone, where given NULL it lists every
/// table: one table is read without reading the others.
const LISTED_COLUMNS: &str = "SELECT table_name, shadow, without_rowid, column_name, declared_type,
        not_null, default_sql, key_place, hidden,
        CASE WHEN NOT without_rowid AND key_columns = 1 AND key_place = 1
                  AND upper(declared_type) = 'INTEGER'
             THEN EXISTS (SELECT 1 FROM pragma_index_list(table_name, ?1) WHERE origin = 'pk')
        END
     FROM (SELECT t.name AS table_name, t.type = 'shadow' AS shadow, t.wr AS without_rowid,
                  c.cid AS position, c.name AS column_name, c.type AS declared_type,
                  c.\"notnull\" AS not_null, c.dflt_value AS default_sql, c.pk AS key_place,
                  c.hidden <> 0 AS hidden, max(c.pk) OVER (PARTITION BY t.name) AS key_columns
           FROM pragma_table_list(?2) AS t, pragma_table_xinfo(t.name, t.schema) AS c
           WHERE t.schema = ?1 AND t.type IN ('table', 'shadow')
             AND t.name NOT GLOB 'sqlite_*')
     ORDER BY table_name, position";

/// The names of the main schema's virtual tables. Their columns come from
/// their modules, which can fail to connect, so a listing asks for none.
const VIRTUAL_TABLES: &str = "SELECT name FROM pragma_table_list
     WHERE schema = 'main' AND type = 'virtual' AND name NOT GLOB 'sqlite_*'";

impl<P: Policy> HostSql<P> {
    /// The main schema's tables as SQLite lists them now. The host runs this
    /// as its own SQL, which records nothing for a live query.
    pub fn main_tables(&self) -> Result<MainTables, PolicyError<P>> {
        self.authorization.unrecorded(|| {
            // Read before the tables: a commit of another process between the
            // two leaves a listing under an earlier cookie, which the next
            // comparison discards.
            let cookie = self.schema_cookie()?;
            let tables = self.listed_tables("main", None)?;
            let virtual_tables = self.query(VIRTUAL_TABLES, [], |r| r.get(0))?;
            Ok(MainTables { cookie, tables, virtual_tables })
        })
    }

    /// The table `name`, in any case, of `schema`, `main` or `temp`, as
    /// SQLite lists it now, or `None` when the schema has no such table that
    /// SQLite stores itself: none of the name, or a virtual one.
    pub fn stored_table(
        &self,
        schema: &str,
        name: &str,
    ) -> Result<Option<ListedTable>, PolicyError<P>> {
        self.authorization.unrecorded(|| Ok(self.listed_tables(schema, Some(name))?.pop()))
    }

    /// The stored tables of `schema` that [`LISTED_COLUMNS`] lists, by name.
    fn listed_tables(
        &self,
        schema: &str,
        name: Option<&str>,
    ) -> Result<Vec<ListedTable>, PolicyError<P>> {
        let mut tables: Vec<ListedTable> = Vec::new();
        let parameters = rusqlite::params![schema, name];
        self.for_each::<_, PolicyError<P>>(LISTED_COLUMNS, parameters, |r| {
            let name: String = r.get(0)?;
            if tables.last().is_none_or(|table| table.name != name) {
                let rowid = if r.get(2)? { Rowid::Absent } else { Rowid::Hidden };
                let shadow = r.get(1)?;
                tables.push(ListedTable { name, shadow, rowid, columns: Vec::new() });
            }
            let table = tables.last_mut().expect("the row's table was pushed");
            if r.get::<_, Option<bool>>(9)? == Some(false) {
                table.rowid = Rowid::Key;
            }
            table.columns.push(ListedColumn {
                name: r.get(3)?,
                declared_type: r.get(4)?,
                not_null: r.get(5)?,
                default: r.get(6)?,
                primary_key: r.get(7)?,
                hidden: r.get(8)?,
            });
            Ok(())
        })?;
        Ok(tables)
    }

    /// The columns of the main schema's table `name`, in declared order. A
    /// virtual table's come from its module, which this connects.
    pub fn table_columns(&self, name: &str) -> Result<Vec<ListedColumn>, PolicyError<P>> {
        self.authorization.unrecorded(|| {
            self.query(
                "SELECT name, type, \"notnull\", dflt_value, pk, hidden <> 0
                 FROM pragma_table_xinfo(?1, 'main') ORDER BY cid",
                [name],
                |r| {
                    Ok(ListedColumn {
                        name: r.get(0)?,
                        declared_type: r.get(1)?,
                        not_null: r.get(2)?,
                        default: r.get(3)?,
                        primary_key: r.get(4)?,
                        hidden: r.get(5)?,
                    })
                },
            )
        })
    }
}

#[cfg(test)]
#[path = "main_tables_tests.rs"]
mod tests;
