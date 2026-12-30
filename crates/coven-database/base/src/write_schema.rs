//! Schema-derived lookups and temporary-table SQLite evaluators, prepared when
//! opening.

use crate::removal_schema::TableRules;
use crate::schema::{Schema, SchemaForeignKey, TableSchema};
use crate::sqlite::StoreSql;
use crate::store_call::StoreCall;
use crate::{DbError, SyncedTable};
use coven_merge::ForeignKey;
use sqlive::sql::identifier;
use std::collections::BTreeMap;

/// The schema and declarations that a write is captured and applied with.
pub struct WriteSchema {
    /// The app's schema.
    pub schema: Schema,
    /// Versions whose row layout the declarations can interpret. Breaking
    /// migrations change this range only while opening the database.
    pub versions: std::ops::RangeInclusive<u32>,
    /// The synced tables' declarations.
    pub declarations: Vec<SyncedTable>,
    /// What each synced table's schema, unique values and references require.
    pub rules: BTreeMap<String, TableRules>,
    /// The breaking migrations a late write converts through, by version.
    pub conversions: BTreeMap<u32, crate::received_migration::ReceivedMigration>,
    /// The file namespaces this open declares (§17.1).
    pub namespaces: Vec<crate::Namespace>,
    /// For each `owner_only()` table that had none before a breaking
    /// migration, by its name now, the newest version that gave it its
    /// owners (§18.1).
    pub owners_since: BTreeMap<String, u32>,
}

impl WriteSchema {
    /// The write schema of `declarations` over the database's current schema.
    pub fn read(
        db: &StoreSql,
        call: &StoreCall<'_>,
        declarations: Vec<SyncedTable>,
    ) -> Result<Self, DbError> {
        let schema = Schema::read(db, &crate::file_table::declared(&declarations))?;
        Self::of(db, call, declarations, schema)
    }

    /// The write schema of `declarations` over `schema`, the schema
    /// [`Schema::read`] gives for their file columns.
    pub fn of(
        db: &StoreSql,
        call: &StoreCall<'_>,
        declarations: Vec<SyncedTable>,
        schema: Schema,
    ) -> Result<Self, DbError> {
        let mut declarations = crate::file_table::synced(&declarations);
        for declaration in &mut declarations {
            let table = &schema.tables[&declaration.name.to_ascii_lowercase()];
            declaration.name = table.name.clone();
            for file in &mut declaration.files {
                file.column = crate::write_rows::column_name(table, &file.column).to_owned();
            }
        }
        let mut rules = BTreeMap::new();
        for declaration in &declarations {
            let table = &schema.tables[&declaration.name.to_ascii_lowercase()];
            rules.insert(table.name.clone(), TableRules::read(db, table)?);
        }
        let result = Self {
            schema,
            versions: crate::write_schema::breaking_version(db)?
                ..=crate::transaction_constants::schema_version(db, call)?,
            declarations,
            rules,
            conversions: BTreeMap::new(),
            namespaces: Vec::new(),
            owners_since: BTreeMap::new(),
        };
        Ok(result)
    }

    /// The schema a write at `version` was made with, when it is not the
    /// current one: the one a breaking migration since then retained (§18.6).
    /// Without one, only additions separate `version` from the current
    /// schema.
    pub fn retained_before(&self, version: u32) -> Option<&Schema> {
        if version < *self.versions.end() {
            crate::received_migration::authored(&self.conversions, version)
        } else {
            None
        }
    }

    /// Whether a table of this name syncs. A name a migration took from the
    /// synced tables doesn't, though a local table may have it now.
    pub fn syncs(&self, table: &str) -> bool {
        self.declarations.iter().any(|d| d.name.eq_ignore_ascii_case(table))
    }

    /// Whether `table` is one of the app's tables that doesn't sync.
    pub fn local(&self, table: &str) -> bool {
        self.schema.tables.contains_key(&table.to_ascii_lowercase()) && !self.syncs(table)
    }

    /// The table's file reference columns, as the schema spells them.
    pub fn file_columns(&self, table: &str) -> Vec<&str> {
        self.declarations
            .iter()
            .find(|d| d.name.eq_ignore_ascii_case(table))
            .map(|d| d.files.iter().map(|f| f.column.as_str()).collect())
            .unwrap_or_default()
    }

    /// The table's file reference column of this name, if it is one.
    pub fn file_column(&self, table: &str, column: &str) -> Option<&crate::FileColumn> {
        self.declarations
            .iter()
            .find(|d| d.name.eq_ignore_ascii_case(table))?
            .files
            .iter()
            .find(|f| f.column.eq_ignore_ascii_case(column))
    }

    /// Who may change the synced table's rows directly; anyone for a table
    /// that doesn't sync.
    pub fn permission(&self, table: &str) -> crate::WritePermission {
        self.declarations
            .iter()
            .find(|d| d.name.eq_ignore_ascii_case(table))
            .map_or(crate::WritePermission::Anyone, |d| d.permission)
    }

    /// Whether the rows of any table have owners.
    pub fn has_owners(&self) -> bool {
        self.declarations.iter().any(|d| d.permission == crate::WritePermission::Owner)
    }

    /// The schema version from which `table`'s rows have owners, when it is
    /// an `owner_only()` table: zero for one that has had them since it
    /// began to sync.
    pub fn owned_since(&self, table: &str) -> Option<u32> {
        (self.permission(table) == crate::WritePermission::Owner)
            .then(|| self.owners_since.get(table).copied().unwrap_or(0))
    }

    /// A declared namespace by name.
    pub fn namespace(&self, name: &str) -> Option<&crate::Namespace> {
        self.namespaces.iter().find(|n| n.name == name)
    }

    /// The declared namespace `name`, which must hold files of `kind`.
    pub fn namespace_of(
        &self,
        name: &str,
        kind: crate::Provenance,
    ) -> Result<&crate::Namespace, DbError> {
        let declared = self
            .namespace(name)
            .ok_or_else(|| DbError::UndeclaredNamespace { namespace: name.to_owned() })?;
        if declared.kind != kind {
            return Err(DbError::NamespaceKind {
                kind: declared.kind.clone(),
                namespace: name.to_owned(),
            });
        }
        Ok(declared)
    }

    /// The table `name`.
    pub fn table(&self, name: &str) -> &TableSchema {
        &self.schema.tables[&name.to_ascii_lowercase()]
    }
    /// Validate an incoming row's table, key shape and declared audience.
    #[expect(
        clippy::map_err_ignore,
        reason = "the key check refuses only a key that isn't a declared independent UUID"
    )]
    pub fn row_table(&self, row: &coven_merge::RowId) -> Result<&TableSchema, DbError> {
        use crate::snapshot_error::invalid;
        if !self.declarations.iter().any(|declaration| declaration.name == row.table) {
            // An app that declares a table of its schema can apply the row
            // (§18.3). No migration of this app made a table of another name.
            if self.local(&row.table) {
                return Err(DbError::UndeclaredTable { table: row.table.clone() });
            }
            return Err(invalid("row names a table that does not sync"));
        }
        let table = self.table(&row.table);
        let key = coven_format::key::decode_key(&row.key)?;
        if key.len() != crate::write_rows::key_columns(table).len() {
            return Err(invalid("row key has the wrong number of columns"));
        }
        let values = crate::write_rows::key_columns(table)
            .into_iter()
            .map(|column| column.name.clone())
            .zip(key)
            .collect();
        crate::write_capture::validate_key(self, table, &values)
            .map_err(|_| invalid("row key is not a declared independent UUID"))?;
        if matches!(
            self.declaration(&row.table).audience,
            crate::declaration::AudienceSource::Store
        ) && row.audience != coven_merge::Audience::Store
        {
            return Err(invalid("store table is in a circle audience"));
        }
        Ok(table)
    }

    /// Validate incoming cells, including historical snapshot losses, against
    /// the same column and reference declarations used for downloaded writes.
    pub fn row_column(
        &self,
        table: &TableSchema,
        audience: &coven_merge::Audience,
        name: &str,
        value: &coven_merge::ColumnValue<coven_format::value::Value>,
    ) -> Result<(), DbError> {
        use crate::snapshot_error::invalid;
        match table.columns.iter().find(|column| column.name == name) {
            None => return Err(invalid("row names an unknown column")),
            // SQLite computes a generated column on every device, so no
            // record or snapshot carries one (format.md D5).
            Some(column) if column.generated => {
                return Err(invalid("row names a generated column"))
            }
            Some(_) => {}
        }
        for (key, parent) in &value.parents {
            if !key.columns.0.iter().any(|column| column == name)
                || parent.row.table != key.parent
                || !table
                    .foreign_keys
                    .iter()
                    .any(|foreign| self.foreign_key(table, foreign) == *key)
            {
                return Err(invalid("reference does not match the application foreign key"));
            }
            self.row_table(&parent.row)?;
            // A file lives in one audience, and only its rows reference it (§17.2).
            if crate::file_table::is_files(&key.parent) && parent.row.audience != *audience {
                return Err(invalid("file reference names another audience's file"));
            }
        }
        Ok(())
    }

    /// Inserts and present snapshot rows supply their key and reference cells;
    /// updates can omit unchanged cells outside a touched reference group.
    /// Both obey identical identity checks.
    pub fn row_columns<'a>(
        &self,
        row: &coven_merge::RowId,
        complete: bool,
        columns: impl IntoIterator<
            Item = (&'a String, &'a coven_merge::ColumnValue<coven_format::value::Value>),
        >,
    ) -> Result<&TableSchema, DbError> {
        use crate::{
            declaration::AudienceSource,
            snapshot_error::invalid,
            write_rows::{column_name, key_columns, row_key, AppValues},
        };
        use coven_format::value::Value;
        let table = self.row_table(row)?;
        let columns: BTreeMap<_, _> =
            columns.into_iter().map(|(name, value)| (name.as_str(), value)).collect();
        for (name, value) in &columns {
            self.row_column(table, &row.audience, name, value)?;
        }
        if crate::file_table::is_files(&table.name) {
            crate::file_table::check_cells(&columns, complete)?;
        }
        if complete
            && key_columns(table)
                .iter()
                .map(|column| column.name.as_str())
                .chain(
                    table
                        .foreign_keys
                        .iter()
                        .flat_map(|key| &key.columns)
                        .map(|name| column_name(table, name)),
                )
                .any(|name| !columns.contains_key(name))
        {
            return Err(invalid("present row is missing a key or reference cell"));
        }
        for foreign in table.foreign_keys.iter().filter(|key| key.columns.len() > 1) {
            let name = self.foreign_key(table, foreign);
            let present = name
                .columns
                .0
                .iter()
                .filter(|column| columns.contains_key(column.as_str()))
                .count();
            if present == 0 {
                continue;
            }
            if present < name.columns.0.len() {
                return Err(invalid("partial multi-column reference"));
            }
            let first = &columns[name.columns.0[0].as_str()];
            let parent = first.parents.get(&name);
            let mut null = false;
            for column in &name.columns.0 {
                let value = columns.get(column.as_str()).expect("complete reference");
                if value.parents.get(&name) != parent {
                    return Err(invalid("multi-column reference parents disagree"));
                }
                null |= matches!(value.value, Value::Null);
            }
            if null != parent.is_none() {
                return Err(invalid("multi-column reference parent disagrees with NULL values"));
            }
        }
        let mut keys: AppValues = key_columns(table)
            .into_iter()
            .map(|column| column.name.clone())
            .zip(coven_format::key::decode_key(&row.key)?)
            .collect();
        for (name, value) in &mut keys {
            if let Some(incoming) = columns.get(name.as_str()) {
                *value = incoming.value.clone();
            }
        }
        if row_key(table, &keys)? != row.key {
            return Err(invalid("row cells disagree with their key"));
        }
        let audience = &self.declaration(&row.table).audience;
        let name = match audience {
            AudienceSource::Store => return Ok(table),
            AudienceSource::Column(name) | AudienceSource::ForeignKey(name) => {
                column_name(table, name)
            }
            AudienceSource::Both { .. } => unreachable!("validated declaration"),
        };
        let Some(value) = columns.get(name) else {
            return if complete {
                Err(invalid("present row is missing its audience cell"))
            } else {
                Ok(table)
            };
        };
        match audience {
            AudienceSource::Column(_) => {
                if value.value != Value::Text(row.audience.to_string()) {
                    return Err(invalid("row cells disagree with their audience"));
                }
            }
            AudienceSource::ForeignKey(_) => {
                let foreign = table.audience_key(name);
                let parent = value
                    .parents
                    .get(&self.foreign_key(table, foreign))
                    .ok_or_else(|| invalid("audience reference has no parent"))?;
                if parent.row.audience != row.audience {
                    return Err(invalid("inherited audience differs from its parent"));
                }
            }
            _ => unreachable!("audience cell declaration"),
        }
        Ok(table)
    }

    /// The declaration of the synced table `name`.
    pub fn declaration(&self, name: &str) -> &SyncedTable {
        self.declarations.iter().find(|d| d.name == name).expect("synced table declaration")
    }

    /// `key` of `table` as the merge names it.
    pub fn foreign_key(&self, table: &TableSchema, key: &SchemaForeignKey) -> ForeignKey {
        self.schema.foreign_key(table, key)
    }
}

/// Run `run` with `schema`'s evaluators on `db`, within the caller's
/// transaction. Failure rolls back their temporary tables with that
/// transaction; success removes them before returning.
pub fn with_evaluators<R>(
    db: &StoreSql,
    schema: &WriteSchema,
    run: impl FnOnce() -> Result<R, DbError>,
) -> Result<R, DbError> {
    with_rule_evaluators(db, &schema.schema, &schema.rules, run)
}

/// [`with_evaluators`] for the synced tables of `schema` that `rules`
/// holds, by table name: a schema no open declares, such as the one a
/// migration run starts from.
pub fn with_rule_evaluators<R>(
    db: &StoreSql,
    schema: &Schema,
    rules: &BTreeMap<String, TableRules>,
    run: impl FnOnce() -> Result<R, DbError>,
) -> Result<R, DbError> {
    prepare_rule_evaluators(db, schema, rules)?;
    let result = run()?;
    for (name, rules) in rules {
        let table = &schema.tables[&name.to_ascii_lowercase()];
        db.batch(&format!(
            "DROP TABLE temp.{}; DROP TABLE temp.{}",
            identifier(&evaluation_name(table)),
            identifier(&affinity_name(table))
        ))?;
        for (number, part) in rules.parts.iter().enumerate() {
            if part.unprepared.is_none() {
                db.batch(&format!("DROP TABLE temp.{}", identifier(&part_name(table, number))))?;
            }
        }
    }
    Ok(result)
}

/// Create the temporary tables in which `db` evaluates each synced table's
/// removal rules and column affinities under `schema`.
pub fn prepare_evaluators(db: &StoreSql, schema: &WriteSchema) -> Result<(), DbError> {
    prepare_rule_evaluators(db, &schema.schema, &schema.rules)
}

/// Create the temporary tables that evaluate each table's schema, unique
/// values and affinities.
pub fn prepare_rule_evaluators(
    db: &StoreSql,
    schema: &Schema,
    rules: &BTreeMap<String, TableRules>,
) -> Result<(), DbError> {
    db.batch(&evaluator_tables(schema, rules))?;
    Ok(())
}

/// The statements that create the temporary tables of each table `rules`
/// holds, which a connection runs once and keeps. An evaluation of one row
/// puts it in a table: a reader's transaction rolls that row back, the
/// writer's last row stays after its commit, and each evaluation replaces the
/// row before it reads it. A load puts a batch of rows in the tables of the
/// parts and the evaluation table, and deletes them before it ends. Making the
/// tables in the transaction that uses them would change the temporary schema
/// each time, and SQLite parses the whole schema again after such a change is
/// rolled back.
pub fn evaluator_tables(schema: &Schema, rules: &BTreeMap<String, TableRules>) -> String {
    let mut statements = String::new();
    for (name, rules) in rules {
        let table = &schema.tables[&name.to_ascii_lowercase()];
        statements.push_str(&format!(
            "CREATE TEMP TABLE {} ({} INTEGER PRIMARY KEY, {});",
            identifier(&evaluation_name(table)),
            identifier(&ordinal(table)),
            rules.columns.join(",")
        ));
        statements.push_str(&format!(
            "CREATE TEMP TABLE {} ({} INTEGER PRIMARY KEY, {});",
            identifier(&affinity_name(table)),
            identifier(&ordinal(table)),
            table
                .columns
                .iter()
                .map(|c| format!("{} {}", identifier(&c.name), identifier(&c.kind)))
                .collect::<Vec<_>>()
                .join(",")
        ));
        for (number, part) in rules.parts.iter().enumerate() {
            if part.unprepared.is_none() {
                statements.push_str(&part.create(
                    &part_name(table, number),
                    &part_index_name(table, number),
                    &ordinal(table),
                ));
            }
        }
    }
    statements
}

/// The name of `table`'s temporary table that stores a row and reads its
/// unique values.
pub fn evaluation_name(table: &TableSchema) -> String {
    format!("_coven_eval_{}", table.name)
}
/// The name of the temporary table that judges part `number` of `table`'s
/// schema.
pub fn part_name(table: &TableSchema, number: usize) -> String {
    format!("_coven_part_{number}_{}", table.name)
}
/// The name of the index of an index part's temporary table. No table's name
/// makes it the name of a part's table, which has the part's number where this
/// has `index`.
fn part_index_name(table: &TableSchema, number: usize) -> String {
    format!("_coven_part_index_{number}_{}", table.name)
}
/// The name of `table`'s temporary table that applies its columns' affinities.
pub fn affinity_name(table: &TableSchema) -> String {
    format!("_coven_affinity_{}", table.name)
}
/// The column of `table`'s temporary tables that holds a row's place.
pub fn ordinal(table: &TableSchema) -> String {
    let mut name = "coven_ordinal".to_owned();
    while table.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name)) {
        name.push('_');
    }
    name
}

/// Whether a record names one of `table`'s generated columns anywhere: in its
/// net change's columns or old values, a replaced setter, or a step's columns.
/// SQLite computes a generated column on every device, so no record carries
/// one (format.md D5).
pub fn names_generated(table: &TableSchema, record: coven_format::write::PartRecord<'_>) -> bool {
    use coven_format::write::PartRecord;
    use coven_merge::Operation;
    let generated = |name: &String| table.generated(name);
    let columns = |change: &coven_merge::Change<coven_format::value::Value>| match &change.operation
    {
        Operation::Insert(columns) | Operation::Update(columns) => columns.keys().any(generated),
        Operation::Delete => false,
    };
    let execution = record.execution();
    let own = match record {
        PartRecord::Change(change) => {
            columns(&change.change)
                || change.old.keys().any(generated)
                || change.sources.setters.keys().any(generated)
        }
        PartRecord::Execution(_) => false,
    };
    own || execution.sources.setters.keys().any(generated)
        || execution.steps.iter().any(|step| columns(&step.change))
}

/// The version of the newest breaking migration this installation ran, zero
/// if none: received writes are read from it on (§18.5), and a snapshot this
/// installation writes announces it as its breaking version (§16.3).
pub fn breaking_version(db: &StoreSql) -> Result<u32, DbError> {
    Ok(db.query_row("SELECT minimum FROM _coven_snapshot_schema WHERE singleton=1", [], |r| {
        r.get(0)
    })?)
}

#[cfg(test)]
#[path = "write_schema_tests.rs"]
mod tests;
