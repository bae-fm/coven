//! SQLite owns the pre-migration rows; Rust retains only table and column names.

use crate::internal_schema::RULES_REMOVED_SQL;
use crate::migration_names::MigrationMatch;
use crate::schema::{Schema, TableSchema};
use crate::sqlite::StoreSql;
use crate::write_encoding::{audience, value};
use crate::write_rows::{key_columns, AppKey, AppRow, AppValues};
use crate::DbError;
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

/// The synced rows before a run's first breaking migration, in temporary
/// tables of the run's connection until the run drops them.
pub struct MigrationSnapshot<'c> {
    database: &'c StoreSql,
    tables: BTreeMap<String, SnapshotTable>,
}

/// One table's rows as they stood before the migration, in a temporary table.
pub struct SnapshotTable {
    temporary: String,
    columns: BTreeMap<String, String>,
    /// The last open didn't declare the table, so the app may have written its
    /// rows since any record of them (§18.4).
    undeclared: bool,
}

impl<'c> MigrationSnapshot<'c> {
    /// Copy the rows of the `recorded` tables of `schema`, those the database
    /// keeps merge records of, into temporary tables. The run's changes count
    /// each row of another table that syncs after it as inserted.
    pub fn capture(
        db: &'c StoreSql,
        schema: &Schema,
        recorded: &BTreeSet<String>,
    ) -> Result<Self, DbError> {
        let mut tables = BTreeMap::new();
        for table in
            schema.tables.values().filter(|t| recorded.contains(&t.name.to_ascii_lowercase()))
        {
            if !table.indices.iter().any(|i| i.primary)
                || key_columns(table).iter().any(|c| !c.not_null)
            {
                continue;
            }
            let temporary = format!("_coven_migration_before_{}", tables.len());
            let columns: BTreeMap<_, _> = table
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| (c.name.clone(), format!("v{i}")))
                .collect();
            let projection = table
                .columns
                .iter()
                .map(|c| format!("{} AS {}", identifier(&c.name), identifier(&columns[&c.name])))
                .collect::<Vec<_>>()
                .join(",");
            db.batch(&format!("CREATE TEMP TABLE {} AS SELECT {} AS coven_key,{projection} FROM main.{}; CREATE UNIQUE INDEX temp.{} ON {}(coven_key)",identifier(&temporary),key_sql(table,""),identifier(&table.name),identifier(&format!("{temporary}_key")),identifier(&temporary)))?;
            tables.insert(
                table.name.clone(),
                SnapshotTable { temporary, columns, undeclared: false },
            );
        }
        Ok(Self { database: db, tables })
    }

    /// Take the recorded rows of `table`, which the last open didn't declare,
    /// as its rows before the migration, and count each of its rows and columns
    /// as changed. The app may have written the table since any record, and a
    /// record holds no value, so a recorded row that the copy lacks has none
    /// there. The records are under the table's name after the run.
    pub fn restate(&mut self, table: &TableSchema) -> Result<(), DbError> {
        let db = self.database;
        let number = self.tables.len();
        let snapshot = match self.tables.entry(table.name.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let temporary = format!("_coven_migration_restated_{number}");
                let columns: BTreeMap<_, _> = table
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (c.name.clone(), format!("v{i}")))
                    .collect();
                let list = columns.values().map(|slot| identifier(slot)).collect::<Vec<_>>();
                db.batch(&format!("CREATE TEMP TABLE {}(coven_key,{}); CREATE UNIQUE INDEX temp.{} ON {}(coven_key)",identifier(&temporary),list.join(","),identifier(&format!("{temporary}_key")),identifier(&temporary)))?;
                entry.insert(SnapshotTable { temporary, columns, undeclared: true })
            }
        };
        snapshot.undeclared = true;
        db.execute(
            &format!(
                "INSERT OR IGNORE INTO temp.{}(coven_key) SELECT key FROM _coven_rows WHERE table_name=?1",
                identifier(&snapshot.temporary)
            ),
            [&table.name],
        )?;
        Ok(())
    }

    /// Follow the renames in `names`.
    pub fn rename(&mut self, names: &MigrationMatch) -> Result<(), DbError> {
        let db = self.database;
        for (old, table) in &self.tables {
            if !names.tables.contains_key(old) {
                db.batch(&format!("DROP TABLE temp.{}", identifier(&table.temporary)))?;
            }
        }
        self.tables = std::mem::take(&mut self.tables)
            .into_iter()
            .filter_map(|(old, mut table)| {
                let new = names.tables.get(&old)?;
                table.columns = table
                    .columns
                    .into_iter()
                    .filter_map(|(column, slot)| {
                        names.columns.get(&(old.clone(), column)).map(|name| (name.clone(), slot))
                    })
                    .collect();
                Some((new.clone(), table))
            })
            .collect();
        Ok(())
    }

    /// Whether `table` is one whose records the last open's app may have
    /// written past: it didn't declare the table (§18.4).
    pub fn undeclared(&self, table: &str) -> bool {
        self.tables.get(table).is_some_and(|table| table.undeclared)
    }

    /// The row `key` as it stood before the migration, if it was there.
    pub fn row(&self, key: &AppKey) -> Result<Option<AppRow>, DbError> {
        let db = self.database;
        let Some(table) = self.tables.get(&key.0) else {
            return Ok(None);
        };
        let mut rows = Vec::new();
        db.for_each::<_, crate::DbError>(
            &format!(
                "SELECT {} FROM temp.{} WHERE coven_key=?1",
                table.projection(),
                identifier(&table.temporary)
            ),
            [&key.1],
            |r| {
                rows.push(table.values(r)?);
                Ok(())
            },
        )?;
        let Some(values) = rows.pop() else {
            return Ok(None);
        };
        let owners = db.query(&format!("SELECT r.audience,r.generation FROM _coven_rows r WHERE r.table_name=?1 AND r.key=?2 AND NOT EXISTS(SELECT 1 FROM _coven_rows newer WHERE newer.table_name=r.table_name AND newer.key=r.key AND newer.audience=r.audience AND newer.generation>r.generation) AND NOT {RULES_REMOVED_SQL}"),params![key.0,key.1],|r|Ok((audience(r, 0)?,crate::write_encoding::counter(r.get(1)?)?)))?;
        let mut owners = owners
            .into_iter()
            .filter(|(_, generation)| coven_merge::generation_present(*generation));
        let owner = owners.next().map(|(audience, _)| audience);
        assert!(owners.next().is_none(), "one visible audience per migration key");
        // Rows without merge records were not synced before this migration.
        Ok(owner.map(|audience| AppRow { values, audience, parents: BTreeMap::new() }))
    }

    /// The rows of `table` whose `columns` held `values` before the migration.
    pub fn find(
        &self,
        table: &TableSchema,
        columns: &[String],
        values: &[coven_format::value::Value],
    ) -> Result<Vec<AppValues>, DbError> {
        let db = self.database;
        let Some(snapshot) = self.tables.get(&table.name) else {
            return Ok(Vec::new());
        };
        let Some(slots) =
            columns.iter().map(|c| snapshot.columns.get(c)).collect::<Option<Vec<_>>>()
        else {
            return Ok(Vec::new());
        };
        let values = crate::removal_sql::reference_values(db, table, columns, values)?;
        let terms: Vec<_> = slots.iter().map(|c| identifier(c)).collect();
        let lookup = format!(
            "{}_lookup_{}",
            snapshot.temporary,
            slots.iter().map(|s| s.as_str()).collect::<Vec<_>>().join("_")
        );
        db.batch(&format!(
            "CREATE INDEX IF NOT EXISTS temp.{} ON {}({})",
            identifier(&lookup),
            identifier(&snapshot.temporary),
            terms.join(",")
        ))?;
        Ok(db.query(
            &format!(
                "SELECT {} FROM temp.{} WHERE {}",
                snapshot.projection(),
                identifier(&snapshot.temporary),
                terms.iter().map(|term| format!("{term}=?")).collect::<Vec<_>>().join(" AND ")
            ),
            params_from_iter(values.iter().map(crate::write_encoding::sql_value)),
            |r| snapshot.values(r),
        )?)
    }

    /// The rows and columns that differ between the copy and the current
    /// tables, and every column in `references`.
    pub fn differences(
        &self,
        schema: &crate::write_schema::WriteSchema,
        references: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<BTreeMap<AppKey, BTreeSet<String>>, DbError> {
        let db = self.database;
        let mut changed = BTreeMap::new();
        for declaration in &schema.declarations {
            let table = schema.table(&declaration.name);
            let key = key_sql(table, "a.");
            let snapshot = self.tables.get(&table.name);
            let tests: Vec<_> = table
                .columns
                .iter()
                .map(|column| {
                    if references.get(&table.name).is_some_and(|cs| cs.contains(&column.name)) {
                        return "1".to_owned();
                    }
                    match snapshot
                        .filter(|s| !s.undeclared)
                        .and_then(|s| s.columns.get(&column.name))
                    {
                        Some(slot) => format!(
                            "NOT {}",
                            crate::schema_sql::same_value(
                                &format!("a.{}", identifier(&column.name)),
                                &format!("b.{}", identifier(slot))
                            )
                        ),
                        None => "1".into(),
                    }
                })
                .collect();
            let join = snapshot
                .map(|s| {
                    format!("LEFT JOIN temp.{} b ON b.coven_key={key}", identifier(&s.temporary))
                })
                .unwrap_or_default();
            let absent = if snapshot.is_some() { "b.coven_key IS NULL" } else { "1" };
            let sql = format!(
                "SELECT {key},{} FROM main.{} a {join} WHERE {absent} OR {}",
                tests.join(","),
                identifier(&table.name),
                tests.join(" OR ")
            );
            db.for_each::<_, crate::DbError>(&sql, [], |r| {
                let columns = table
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| match r.get::<_, bool>(i + 1) {
                        Ok(true) => Some(Ok(c.name.clone())),
                        Ok(false) => None,
                        Err(e) => Some(Err(e)),
                    })
                    .collect::<sqlive::rusqlite::Result<BTreeSet<_>>>()?;
                changed.insert((table.name.clone(), r.get(0)?), columns);
                Ok(())
            })?;
            if let Some(snapshot) = snapshot {
                db.batch(&format!("CREATE TEMP TABLE _coven_migration_keys(coven_key BLOB PRIMARY KEY) WITHOUT ROWID; INSERT INTO _coven_migration_keys SELECT {key} FROM main.{} a",identifier(&table.name)))?;
                db.for_each::<_, crate::DbError>(&format!("SELECT b.coven_key FROM temp.{} b LEFT JOIN temp._coven_migration_keys a USING(coven_key) WHERE a.coven_key IS NULL",identifier(&snapshot.temporary)),[],|r| { changed.insert((table.name.clone(),r.get(0)?),BTreeSet::new()); Ok(()) })?;
                db.batch("DROP TABLE temp._coven_migration_keys")?;
            }
        }
        Ok(changed)
    }

    /// Drop the temporary tables.
    pub fn drop(self) -> Result<(), DbError> {
        for table in self.tables.into_values() {
            self.database.batch(&format!("DROP TABLE temp.{}", identifier(&table.temporary)))?;
        }
        Ok(())
    }
}

impl SnapshotTable {
    /// The copy's columns, as a SELECT lists them.
    pub fn projection(&self) -> String {
        if self.columns.is_empty() {
            return "NULL".into();
        }
        self.columns.values().map(|s| identifier(s)).collect::<Vec<_>>().join(",")
    }
    /// The row's values by the column names of the app's table.
    pub fn values(&self, row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<AppValues> {
        self.columns
            .keys()
            .enumerate()
            .map(|(i, c)| Ok((c.clone(), value(row.get_ref(i)?)?)))
            .collect()
    }
}

/// The SQL that gives a row of `table` its key, with `prefix` before each
/// column.
pub fn key_sql(table: &TableSchema, prefix: &str) -> String {
    format!(
        "coven_key({})",
        key_columns(table)
            .iter()
            .map(|c| format!("{prefix}{}", identifier(&c.name)))
            .collect::<Vec<_>>()
            .join(",")
    )
}
