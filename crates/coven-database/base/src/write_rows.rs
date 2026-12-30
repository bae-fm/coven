//! Indexed app-row access, with session old values supplying the before view.

use crate::declaration::AudienceSource;
use crate::schema::{SchemaForeignKey, TableSchema};
use crate::sqlite::StoreSql;
use crate::write_capture::CapturedRow;
use crate::write_encoding::{encoded, sql_value, value};
use crate::write_schema::WriteSchema;
use crate::{DbError, RowKey};
use coven_format::value::Value;
use coven_merge::{Audience, ForeignKey, RowId};
use sqlive::rusqlite::params_from_iter;
use sqlive::sql::identifier;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// A row's table and key.
pub type AppKey = (String, Vec<u8>);
/// A row's values by column.
pub type AppValues = BTreeMap<String, Value>;
/// App rows read at one moment of a write: the rows as the connection's
/// statements had left them when it had changed `changed` rows. Any later
/// change to a row of the connection, by any statement, voids them.
#[derive(Default)]
pub struct RowsRead {
    changed: u64,
    rows: BTreeMap<AppKey, Option<AppValues>>,
}

impl RowsRead {
    /// Note a row read while the connection had changed `changed` rows. Rows
    /// noted at an earlier count are dropped.
    pub fn note(&mut self, changed: u64, key: &AppKey, values: &Option<AppValues>) {
        self.keep_for(changed);
        self.rows.insert(key.clone(), values.clone());
    }

    /// The row `key` as noted, if the connection has changed no row since:
    /// `changed` is its count now.
    pub fn get(&mut self, changed: u64, key: &AppKey) -> Option<Option<AppValues>> {
        self.keep_for(changed);
        self.rows.get(key).cloned()
    }

    /// Forget the rows read, when more rows have changed than `changed`.
    pub fn keep_for(&mut self, changed: u64) {
        if self.changed != changed {
            self.rows.clear();
            self.changed = changed;
        }
    }
}

/// A foreign key's target table, its columns, and the referencing values' key.
pub type ParentLookup = (String, Vec<String>, Vec<u8>);

/// One row as a view holds it.
#[derive(Clone)]
pub struct AppRow {
    /// The row's values by column.
    pub values: AppValues,
    /// The audience the row belongs to.
    pub audience: Audience,
    /// The parent row each foreign key names.
    pub parents: BTreeMap<ForeignKey, AppKey>,
}

/// The app's rows as they stand before or after a write.
pub struct AppView<'a> {
    database: &'a StoreSql,
    schema: &'a WriteSchema,
    overrides: BTreeMap<AppKey, Option<AppValues>>,
    lookup: BTreeMap<(String, Vec<String>, Vec<u8>), Vec<AppKey>>,
    rows: Option<RefCell<BTreeMap<AppKey, Option<AppRow>>>>,
    /// Rows an earlier stretch of the write read, served in place of a read
    /// while no row has changed since.
    read: RefCell<RowsRead>,
    /// The parent rows foreign keys named during a stretch that writes no app
    /// row: a parent many rows name is read once. `None` outside one.
    parents: RefCell<Option<BTreeMap<ParentLookup, Option<AppValues>>>>,
    migration: Option<&'a crate::migration_snapshot::MigrationSnapshot<'a>>,
}

impl<'a> AppView<'a> {
    /// The rows as `database` holds them now.
    pub fn after(database: &'a StoreSql, schema: &'a WriteSchema) -> Self {
        Self {
            database,
            schema,
            overrides: BTreeMap::new(),
            lookup: BTreeMap::new(),
            rows: Some(RefCell::new(BTreeMap::new())),
            read: RefCell::new(RowsRead::default()),
            parents: RefCell::new(None),
            migration: None,
        }
    }

    /// The rows as they stood before the write that captured `captured`.
    pub fn before(
        database: &'a StoreSql,
        schema: &'a WriteSchema,
        captured: &BTreeMap<AppKey, CapturedRow>,
    ) -> Result<Self, DbError> {
        let mut result = Self::after(database, schema);
        for (key, captured) in captured {
            let table = schema.table(&key.0);
            let old = if captured.old.is_empty() {
                None
            } else {
                let old = match read_values(database, table, &key.1)? {
                    Some(mut values) => {
                        values.extend(captured.old.clone());
                        values
                    }
                    None => captured.old.clone(),
                };
                Some(crate::removal_sql::stored_values(database, table, &old)?)
            };
            if let Some(old) = &old {
                result.index_old(key, table, old)?;
            }
            result.overrides.insert(key.clone(), old);
        }
        Ok(result)
    }

    /// Serve `read`'s rows in place of reading them, for as long as no row
    /// of the connection changes.
    pub fn with_rows_read(self, read: RowsRead) -> Self {
        *self.read.borrow_mut() = read;
        self
    }

    /// This view, reading each row from the database every time.
    pub fn without_row_cache(mut self) -> Self {
        self.rows = None;
        self
    }

    /// Keep `row` as what `key` holds, and return it.
    pub fn remember(&self, key: &AppKey, row: Option<AppRow>) -> Option<AppRow> {
        if let Some(rows) = &self.rows {
            rows.borrow_mut().insert(key.clone(), row.clone());
        }
        row
    }

    /// The row `key`, if the view has one.
    pub fn row(&self, key: &AppKey) -> Result<Option<AppRow>, DbError> {
        if let Some(rows) = &self.rows {
            if let Some(row) = rows.borrow().get(key) {
                return Ok(row.clone());
            }
        }
        if let Some(snapshot) = self.migration {
            let row = snapshot.row(key)?;
            return Ok(self.remember(key, row));
        }
        let table = self.schema.table(&key.0);
        let values = match self.overrides.get(key) {
            Some(values) => values.clone(),
            None => match self.noted(key) {
                Some(values) => values,
                None => read_values(self.database, table, &key.1)?,
            },
        };
        let Some(values) = values else {
            return Ok(self.remember(key, None));
        };
        let mut parents = BTreeMap::new();
        for foreign_key in &table.foreign_keys {
            let parameters: Vec<_> =
                foreign_key.columns.iter().map(|c| values[column_name(table, c)].clone()).collect();
            if parameters.iter().any(|v| matches!(v, Value::Null)) {
                continue;
            }
            let target = self.schema.table(&foreign_key.target);
            if !self.schema.declarations.iter().any(|d| d.name == target.name) {
                return Err(reference_error(table, &values, &foreign_key.columns[0]));
            }
            let columns = target_columns(target, foreign_key);
            let parent = self.parent(target, &columns, &parameters)?;
            // SQLite enforces every key but a file reference, which can name
            // a file whose record this device no longer shows: a write checks
            // its own references (§17.2), and merging takes out a row whose
            // file is gone, as restrict does. A key SQLite defers it checks
            // only at commit, so a reference still dangling here fails as
            // that commit would.
            let parent = match parent {
                Some(parent) => parent,
                None if foreign_key.is_file() => continue,
                None => return Err(dangling_reference()),
            };
            parents.insert(
                self.schema.foreign_key(table, foreign_key),
                (target.name.clone(), row_key(target, &parent)?),
            );
        }
        let audience = match &self.schema.declaration(&table.name).audience {
            AudienceSource::Store => Audience::Store,
            AudienceSource::Column(column) => column_audience(table, column, &values)?,
            AudienceSource::ForeignKey(column) => {
                let fk = table.audience_key(column);
                let parent = parents
                    .get(&self.schema.foreign_key(table, fk))
                    .ok_or_else(|| reference_error(table, &values, column))?;
                self.row(parent)?.expect("audience parent exists").audience
            }
            AudienceSource::Both { .. } => unreachable!("validated declaration"),
        };
        let row = AppRow { values, audience, parents };
        Ok(self.remember(key, Some(row)))
    }

    /// A row's audience from its values alone: its audience column, or its
    /// audience parent's, through any chain. Its other references aren't
    /// read, so a row naming a file this write has yet to make has one.
    pub fn audience_of(
        &self,
        table: &TableSchema,
        values: &AppValues,
    ) -> Result<Audience, DbError> {
        match &self.schema.declaration(&table.name).audience {
            AudienceSource::Store => Ok(Audience::Store),
            AudienceSource::Column(column) => column_audience(table, column, values),
            AudienceSource::ForeignKey(column) => {
                let fk = table.audience_key(column);
                let parameters: Vec<_> =
                    fk.columns.iter().map(|c| values[column_name(table, c)].clone()).collect();
                let target = self.schema.table(&fk.target);
                let parent = self.find(target, &target_columns(target, fk), &parameters)?;
                let parent = match parent.into_iter().next() {
                    Some(parent) => parent,
                    None if parameters.iter().any(|v| matches!(v, Value::Null)) => {
                        return Err(reference_error(table, values, column))
                    }
                    // A deferred key's parent, still missing (as in `row`).
                    None => return Err(dangling_reference()),
                };
                self.audience_of(target, &parent)
            }
            AudienceSource::Both { .. } => unreachable!("validated declaration"),
        }
    }

    /// The rows as `snapshot` kept them from before the migration.
    pub fn migration_before(
        database: &'a StoreSql,
        schema: &'a WriteSchema,
        snapshot: &'a crate::migration_snapshot::MigrationSnapshot<'a>,
    ) -> Self {
        let mut view = Self::after(database, schema);
        view.migration = Some(snapshot);
        view
    }

    /// Note that `values`, the old values of `key`, hold each unique value they
    /// hold.
    pub fn index_old(
        &mut self,
        key: &AppKey,
        table: &TableSchema,
        values: &AppValues,
    ) -> Result<(), DbError> {
        for index in &table.indices {
            if let Some(columns) = index.columns.iter().cloned().collect::<Option<Vec<_>>>() {
                let parts: Vec<_> = columns.iter().map(|c| values[c].clone()).collect();
                if parts.iter().all(|v| !matches!(v, Value::Null)) {
                    self.lookup
                        .entry((table.name.clone(), columns, equality_key(&parts)?))
                        .or_default()
                        .push(key.clone());
                }
            }
        }
        Ok(())
    }

    /// Candidate rows and the cells whose SQL values differ between the views.
    pub fn changes(
        &self,
        after: &Self,
        keys: impl IntoIterator<Item = AppKey>,
    ) -> Result<BTreeMap<AppKey, BTreeSet<String>>, DbError> {
        let mut changes = BTreeMap::new();
        for key in keys {
            let old = self.row(&key)?;
            let new = after.row(&key)?;
            let columns = new
                .into_iter()
                .flat_map(|r| r.values)
                .filter(|(c, v)| old.as_ref().and_then(|r| r.values.get(c)) != Some(v))
                .map(|(c, _)| c)
                .collect();
            changes.insert(key, columns);
        }
        Ok(changes)
    }

    /// Remember the parents foreign keys name until the returned guard drops.
    /// Only for a stretch that writes no app row.
    pub fn remembering_parents(&self) -> ParentsGuard<'_> {
        *self.parents.borrow_mut() = Some(BTreeMap::new());
        ParentsGuard(&self.parents)
    }

    /// The row `key` as `with_rows_read`'s rows hold it, while no row has
    /// changed since they were read.
    pub fn noted(&self, key: &AppKey) -> Option<Option<AppValues>> {
        self.read.borrow_mut().get(self.database.changed_rows(), key)
    }

    /// The row a foreign key names, from what `remembering_parents` kept, or
    /// read.
    pub fn parent(
        &self,
        target: &TableSchema,
        columns: &[String],
        values: &[Value],
    ) -> Result<Option<AppValues>, DbError> {
        let lookup = (target.name.clone(), columns.to_vec(), equality_key(values)?);
        if let Some(parents) = self.parents.borrow().as_ref() {
            if let Some(parent) = parents.get(&lookup) {
                return Ok(parent.clone());
            }
        }
        // A key naming the parent's whole primary key, in order, is the
        // parent's own key bytes.
        let primary = key_columns(target);
        let by_key = columns.len() == primary.len()
            && columns.iter().zip(&primary).all(|(c, p)| c.eq_ignore_ascii_case(&p.name));
        let noted =
            if by_key { self.noted(&(target.name.clone(), lookup.2.clone())) } else { None };
        let parent = match noted {
            Some(parent) => parent,
            None => self.find(target, columns, values)?.into_iter().next(),
        };
        if let Some(parents) = self.parents.borrow_mut().as_mut() {
            parents.insert(lookup, parent.clone());
        }
        Ok(parent)
    }

    /// The rows of `table` whose `columns` hold `values`.
    pub fn find(
        &self,
        table: &TableSchema,
        columns: &[String],
        values: &[Value],
    ) -> Result<Vec<AppValues>, DbError> {
        if let Some(snapshot) = self.migration {
            return snapshot.find(table, columns, values);
        }
        if self.overrides.is_empty() {
            return find_values(self.database, table, columns, values);
        }
        let values = crate::removal_sql::reference_values(self.database, table, columns, values)?;
        let index = table
            .indices
            .iter()
            .find(|i| {
                i.columns.iter().all(Option::is_some)
                    && i.columns.len() == columns.len()
                    && columns
                        .iter()
                        .all(|c| i.columns.iter().flatten().any(|n| n.eq_ignore_ascii_case(c)))
            })
            .expect("foreign key targets a unique index");
        let ordered_columns: Vec<_> =
            index.columns.iter().map(|c| c.as_ref().expect("named column").clone()).collect();
        let ordered_values: Vec<_> = ordered_columns
            .iter()
            .map(|c| {
                values
                    [columns.iter().position(|n| n.eq_ignore_ascii_case(c)).expect("target column")]
                .clone()
            })
            .collect();
        let wanted = equality_key(&ordered_values)?;
        let mut found = BTreeMap::new();
        for values in find_values(self.database, table, columns, &values)? {
            let key = (table.name.clone(), row_key(table, &values)?);
            let old = match self.overrides.get(&key) {
                Some(old) => old.clone(),
                None => Some(values),
            };
            if let Some(old) = old {
                let components: Vec<_> = ordered_columns.iter().map(|c| old[c].clone()).collect();
                if !components.iter().any(|v| matches!(v, Value::Null))
                    && equality_key(&components)? == wanted
                {
                    found.insert(key, old);
                }
            }
        }
        if let Some(keys) = self.lookup.get(&(table.name.clone(), ordered_columns, wanted)) {
            for key in keys {
                found.insert(key.clone(), self.overrides[key].clone().expect("indexed old row"));
            }
        }
        Ok(found.into_values().collect())
    }
}

/// Ends the parents an `AppView` keeps.
pub struct ParentsGuard<'a>(&'a RefCell<Option<BTreeMap<ParentLookup, Option<AppValues>>>>);

impl Drop for ParentsGuard<'_> {
    fn drop(&mut self) {
        *self.0.borrow_mut() = None;
    }
}

/// Whether the app's table `table` has a row.
pub fn has_rows(database: &StoreSql, table: &str) -> Result<bool, DbError> {
    Ok(database.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM main.{})", identifier(table)),
        [],
        |r| r.get(0),
    )?)
}

/// The values of the row `key` of `table`, if it is there.
pub fn read_values(
    database: &StoreSql,
    table: &TableSchema,
    key: &[u8],
) -> Result<Option<AppValues>, DbError> {
    let components = key_parameters(key)?;
    // A migration can replace the primary key. A key of the old arity cannot
    // identify a row in the new table, even while its deletion is being merged.
    if components.len() != key_columns(table).len() {
        return Ok(None);
    }
    let lookup = format!(
        "SELECT {} FROM main.{} WHERE {}",
        column_list(table),
        identifier(&table.name),
        key_predicate(table)
    );
    let rows = database.query(&lookup, params_from_iter(components), |r| read_row(table, r))?;
    assert!(rows.len() <= 1, "primary-key lookup returned multiple rows");
    Ok(rows.into_iter().next())
}

/// The rows of `table` in `database` whose `columns` equal `values`.
pub fn find_values(
    database: &StoreSql,
    table: &TableSchema,
    columns: &[String],
    values: &[Value],
) -> Result<Vec<AppValues>, DbError> {
    let equal: Vec<_> = columns.iter().map(|c| format!("{}=?", identifier(c))).collect();
    let lookup = format!(
        "SELECT {} FROM main.{} WHERE {}",
        column_list(table),
        identifier(&table.name),
        equal.join(" AND ")
    );
    let values = params_from_iter(values.iter().map(sql_value));
    Ok(database.query(&lookup, values, |r| read_row(table, r))?)
}

/// The values `row` holds, by column of `table`.
pub fn read_row(
    table: &TableSchema,
    row: &sqlive::rusqlite::Row<'_>,
) -> sqlive::rusqlite::Result<AppValues> {
    table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| Ok((c.name.clone(), value(row.get_ref(i)?)?)))
        .collect()
}

/// The columns of the parent that `key` references.
pub fn target_columns(table: &TableSchema, key: &SchemaForeignKey) -> Vec<String> {
    let primary = key_columns(table);
    key.target_columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            column_name(
                table,
                match c {
                    Some(c) => c,
                    None => &primary[i].name,
                },
            )
            .to_owned()
        })
        .collect()
}

/// Equal SQLite key values share these bytes: synced key columns compare text
/// by bytes (§9.2), and the encoding gives equal numbers one form (D3).
pub fn equality_key(values: &[Value]) -> Result<Vec<u8>, DbError> {
    encoded(coven_format::key::encode_key(values))
}

/// The merge's id of the row `key`.
pub fn row_id(key: &AppKey, row: &AppRow) -> RowId {
    RowId { table: key.0.clone(), key: key.1.clone(), audience: row.audience.clone() }
}

/// The columns an action writing `columns` records: every column sharing
/// a foreign key with them, expanded until none is added, without generated
/// columns (D5).
pub fn recorded_columns(
    table: &TableSchema,
    columns: impl IntoIterator<Item = String>,
) -> std::collections::BTreeSet<String> {
    let mut names: std::collections::BTreeSet<String> = columns.into_iter().collect();
    loop {
        let count = names.len();
        for key in &table.foreign_keys {
            if key.columns.iter().any(|c| names.contains(column_name(table, c))) {
                names.extend(key.columns.iter().map(|c| column_name(table, c).to_owned()));
            }
        }
        if names.len() == count {
            break;
        }
    }
    names.retain(|name| table.columns.iter().any(|c| c.name == *name && !c.generated));
    names
}

/// The column `name` of `table`, as the schema spells it.
pub fn column_name<'a>(table: &'a TableSchema, name: &str) -> &'a str {
    &table
        .columns
        .iter()
        .find(|column| column.name.eq_ignore_ascii_case(name))
        .expect("column exists in validated schema")
        .name
}

/// The columns of `table`'s primary key.
pub fn key_columns(table: &TableSchema) -> Vec<&crate::schema::SchemaColumn> {
    let mut columns: Vec<_> = table.columns.iter().filter(|c| c.primary_key > 0).collect();
    columns.sort_by_key(|c| c.primary_key);
    columns
}

/// The columns of `table`, as a SELECT lists them.
pub fn column_list(table: &TableSchema) -> String {
    table.columns.iter().map(|column| identifier(&column.name)).collect::<Vec<_>>().join(",")
}

/// The key of the row of `table` that holds `values`.
pub fn row_key(table: &TableSchema, values: &AppValues) -> Result<Vec<u8>, DbError> {
    let components: Vec<_> = key_columns(table).iter().map(|c| values[&c.name].clone()).collect();
    equality_key(&components)
}

/// A root row's audience: its column's `store` or circle id, in the one
/// spelling every receiver accepts (§15).
pub fn column_audience(
    table: &TableSchema,
    column: &str,
    values: &AppValues,
) -> Result<Audience, DbError> {
    match &values[column_name(table, column)] {
        Value::Text(text) => crate::write_encoding::canonical_audience(text).ok_or_else(|| {
            DbError::InvalidAudience { table: table.name.clone(), key: error_key(table, values) }
        }),
        v => Err(sqlive::rusqlite::Error::InvalidColumnType(
            0,
            column.into(),
            sql_value(v).data_type(),
        )
        .into()),
    }
}

/// The failure SQLite reports when it commits a transaction whose deferred
/// foreign key names no parent: a write coven finds leaving one fails with
/// it before its commit could.
pub fn dangling_reference() -> DbError {
    DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(
        sqlive::rusqlite::ffi::Error::new(sqlive::rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY),
        Some("FOREIGN KEY constraint failed".into()),
    ))
}

/// The error for a row of `table` whose `column` references no row.
pub fn reference_error(table: &TableSchema, values: &AppValues, column: &str) -> DbError {
    DbError::ReferenceAudience {
        table: table.name.clone(),
        key: error_key(table, values),
        column: column.into(),
    }
}

/// An app row's primary key, as the app passes it.
pub fn app_row_key(key: &AppKey) -> Result<RowKey, DbError> {
    Ok(RowKey(key_parameters(&key.1)?.into_iter().collect()))
}

/// The SQL values of an encoded key, in key order.
pub fn key_parameters(key: &[u8]) -> Result<Vec<sqlive::rusqlite::types::Value>, DbError> {
    Ok(RowKey::decode(key)?.0)
}

/// `column=? AND …` over the table's key columns, in key order.
pub fn key_predicate(table: &TableSchema) -> String {
    key_columns(table)
        .iter()
        .map(|c| format!("{}=?", identifier(&c.name)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// A row's primary key as an error reports it.
pub fn error_key(table: &TableSchema, values: &AppValues) -> RowKey {
    RowKey(key_columns(table).iter().map(|column| sql_value(&values[&column.name])).collect())
}

#[cfg(test)]
#[path = "write_rows_tests.rs"]
mod tests;
