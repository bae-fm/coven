//! SQLite's actual schema, declaration checks, and per-migration comparison.

use crate::sqlite::StoreSql;
use std::collections::{BTreeMap, BTreeSet};

use crate::declaration::AudienceSource;
use crate::schema_sql::{guarded_trigger, table_parts};
use crate::{DbError, RowIdentity, SchemaError, SyncedTable};
use sqlive::sql::identifier;
use sqlive::{Affinity, MainTables, Rowid};
use std::sync::Arc;

#[path = "schema_collation.rs"]
pub mod collation;

/// The app's schema as SQLite holds it, with coven's columns of each synced
/// table.
#[derive(Clone)]
pub struct Schema {
    /// Every object of the schema, by kind and name.
    pub objects: BTreeMap<(String, String), SchemaObject>,
    /// The tables by lowercase name.
    pub tables: BTreeMap<String, TableSchema>,
}

/// The main schema at one state of an open: its tables as SQLite listed
/// them, and the schema read over that listing, so that each part of the open
/// that asks about that state gets this one reading.
pub struct ListedSchema {
    /// The listing of the tables.
    pub tables: Arc<MainTables>,
    /// The schema, with no file references.
    schema: Schema,
}

impl ListedSchema {
    /// The schema over the listing `tables`.
    pub fn of(db: &StoreSql, tables: Arc<MainTables>) -> Result<Self, DbError> {
        let schema = Schema::listed(db, &tables)?;
        Ok(Self { tables, schema })
    }

    /// The schema as SQLite holds it now, over a listing of its own.
    pub fn read(db: &StoreSql) -> Result<Self, DbError> {
        Self::of(db, Arc::new(db.main_tables()?))
    }

    /// The schema with no file references, as a migration's step compares it.
    pub fn unreferenced(&self) -> &Schema {
        &self.schema
    }

    /// The schema with each of `files`, a table and column, read as a
    /// reference to a file (§17.2).
    pub fn with_files(&self, files: &[(String, String)]) -> Schema {
        self.schema.clone().with_files(files)
    }
}

/// One object of the schema.
#[derive(Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemaObject {
    table: String,
    sql: Option<String>,
}

impl SchemaObject {
    /// Whether this is the app's trigger on one of coven's tables it may
    /// follow (§9.4): a local object, which syncs nothing and changes no
    /// row of the table it follows, so a migration comparing schemas passes
    /// over it as it does a local table's (§18.1).
    pub fn follows(&self) -> bool {
        crate::internal_schema::followed(&self.table)
    }
}

/// One table's columns, indexes, foreign keys and CHECKs.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct TableSchema {
    /// The table's name as the schema spells it.
    pub name: String,
    pub(crate) sql: String,
    /// Its columns, in order.
    pub columns: Vec<SchemaColumn>,
    /// Its unique indexes, the primary key's included.
    pub indices: Vec<SchemaIndex>,
    /// Its other indexes. SQLite computes their entries for each row it
    /// stores, so their terms and conditions can refuse a row (§9.3).
    pub plain_indices: Vec<PlainIndex>,
    /// Its foreign keys.
    pub foreign_keys: Vec<SchemaForeignKey>,
    pub(crate) without_rowid: bool,
}

impl TableSchema {
    /// The columns whose cells sync: every one but a generated column, which
    /// SQLite computes on every device from the others (format.md D5).
    pub fn synced_columns(&self) -> impl Iterator<Item = &SchemaColumn> {
        self.columns.iter().filter(|column| !column.generated)
    }

    /// The table's INTEGER PRIMARY KEY, whose values SQLite assigns: it is
    /// the rowid's name when the primary key has no index of its own, as
    /// INTEGER PRIMARY KEY DESC does.
    pub fn rowid_key(&self) -> Option<&SchemaColumn> {
        let mut key = self.columns.iter().filter(|column| column.primary_key > 0);
        let column = key.next().filter(|column| column.kind.eq_ignore_ascii_case("integer"))?;
        let own_index = self.indices.iter().any(|index| index.primary);
        (key.next().is_none() && !self.without_rowid && !own_index).then_some(column)
    }

    /// Whether `name` is one of the table's generated columns.
    pub fn generated(&self, name: &str) -> bool {
        self.columns.iter().any(|column| column.generated && column.name == name)
    }

    /// The table's foreign keys that `column` is one of the columns of,
    /// named as SQLite names columns, in any case.
    pub fn foreign_keys_of<'s, 'c>(
        &'s self,
        column: &'c str,
    ) -> impl Iterator<Item = &'s SchemaForeignKey> + use<'s, 'c> {
        self.foreign_keys
            .iter()
            .filter(move |key| key.columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
    }

    /// The one foreign key an audience declared through `column` follows,
    /// which validating the declaration found (§15.1).
    pub fn audience_key(&self, column: &str) -> &SchemaForeignKey {
        self.foreign_keys_of(column).next().expect("validated audience foreign key")
    }
}

/// One column of a table.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SchemaColumn {
    /// The column's name.
    pub name: String,
    pub(crate) kind: String,
    pub(crate) not_null: bool,
    /// The SQL of its default, if it declares one.
    pub default: Option<String>,
    pub(crate) primary_key: u32,
    /// Whether SQLite computes the column from others.
    pub generated: bool,
    /// The collation the column declares, BINARY when it names none.
    pub(crate) collation: String,
}

/// One index of a table.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SchemaIndex {
    pub(crate) name: String,
    pub(crate) sql: Option<String>,
    /// Whether the index is the table's primary key.
    pub primary: bool,
    pub(crate) columns: Vec<Option<String>>,
    pub(crate) collations: Vec<String>,
}

/// One index of a table that is not unique.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct PlainIndex {
    pub(crate) name: String,
    pub(crate) sql: String,
}

/// One foreign key of a table.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SchemaForeignKey {
    /// The parent table's name.
    pub target: String,
    /// The child's columns.
    pub columns: Vec<String>,
    pub(crate) target_columns: Vec<Option<String>>,
    /// The action SQLite runs when the parent's key changes.
    pub on_update: String,
    /// The action SQLite runs when the parent row goes.
    pub on_delete: String,
    /// A file reference coven checks, not a key SQLite declares (§17.2).
    pub(crate) file: bool,
}

impl Schema {
    /// The SQL that creates each of the app's objects of one kind
    /// (`table`, `index`, `view` or `trigger`), by name. An index SQLite makes
    /// for a key or unique constraint has no SQL of its own.
    pub fn create_sql<'s>(&'s self, kind: &'s str) -> impl Iterator<Item = &'s str> + 's {
        self.objects
            .iter()
            .filter(move |((object_kind, _), _)| object_kind == kind)
            .filter_map(|(_, object)| object.sql.as_deref())
    }

    /// The SQL that creates each of the app's tables but its virtual tables'
    /// shadow tables, by name: SQLite refuses to create one by name, and
    /// creating the virtual table makes its own.
    pub fn create_table_sql<'s>(
        &'s self,
        shadows: &'s BTreeSet<String>,
    ) -> impl Iterator<Item = &'s str> + 's {
        self.objects
            .iter()
            .filter(move |((kind, name), _)| {
                kind == "table" && !shadows.contains(&name.to_ascii_lowercase())
            })
            .filter_map(|(_, object)| object.sql.as_deref())
    }

    /// The app's triggers, each as its name and the SQL that creates it.
    pub fn triggers(&self) -> Vec<(String, String)> {
        self.objects
            .iter()
            .filter(|((kind, _), _)| kind == "trigger")
            .filter_map(|((_, name), object)| Some((name.clone(), object.sql.clone()?)))
            .collect()
    }

    /// The schema's bytes, which [`Schema::decode`] reads.
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(&(self.objects.iter().collect::<Vec<_>>(), &self.tables))
            .expect("schema contains only JSON-compatible fields")
    }

    /// The schema that `bytes` encode.
    pub fn decode(bytes: &[u8]) -> sqlive::rusqlite::Result<Self> {
        type Objects = Vec<((String, String), SchemaObject)>;
        let (objects, tables): (Objects, BTreeMap<String, TableSchema>) =
            serde_json::from_slice(bytes).map_err(|error| {
                crate::write_encoding::decode_failure(0, sqlive::rusqlite::types::Type::Blob, error)
            })?;
        Ok(Self { objects: objects.into_iter().collect(), tables })
    }

    /// The app's schema and coven's files table, with each of `files`, a
    /// table and column, read as a reference to a file (§17.2): a foreign key
    /// into `coven_files` that takes its row out, as restrict does, when its
    /// file is gone. SQLite knows nothing of these keys; coven checks them.
    pub fn read(db: &StoreSql, files: &[(String, String)]) -> Result<Self, DbError> {
        Ok(Self::listed(db, &db.main_tables()?)?.with_files(files))
    }

    /// The app's schema and coven's files table as SQLite holds them, over
    /// the listing `main` of the tables, with no file references: one read
    /// serves each set of references [`Self::with_files`] then adds.
    pub fn listed(db: &StoreSql, main: &MainTables) -> Result<Self, DbError> {
        let objects = db.query(
            "SELECT type, name, tbl_name, sql FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*' AND substr(lower(name),1,7) != '_coven_' ORDER BY type, name",
            [], |row| Ok(((row.get::<_, String>(0)?, row.get::<_, String>(1)?), SchemaObject { table: row.get(2)?, sql: row.get(3)? })),
        )?.into_iter()
            // Coven's views of its own state, its files and its table of
            // pins are coven's, not the app's; the app's triggers on that
            // table are the app's.
            .filter(|((kind, name), _)| {
                !((kind == "view" || kind == "table") && crate::internal_schema::app_readable(name))
            })
            .collect::<BTreeMap<_, _>>();
        let mut tables = BTreeMap::new();
        for ((kind, name), object) in &objects {
            if kind == "table" {
                let sql = object.sql.clone().expect("table has CREATE SQL");
                tables.insert(name.to_ascii_lowercase(), table(db, main, name, sql, &objects)?);
            }
        }
        let sql = db.query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='table' AND name=?1",
            [crate::internal_schema::FILES],
            |r| r.get::<_, String>(0),
        )?;
        tables.insert(
            crate::internal_schema::FILES.into(),
            table(db, main, crate::internal_schema::FILES, sql, &objects)?,
        );
        Ok(Self { objects, tables })
    }

    /// This schema with each of `files`, a table and column, read as a
    /// reference to a file (§17.2).
    pub fn with_files(mut self, files: &[(String, String)]) -> Self {
        for (table_name, column) in files {
            let Some(table) = self.tables.get_mut(&table_name.to_ascii_lowercase()) else {
                continue;
            };
            let Some(column) = table
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(column))
                .map(|c| c.name.clone())
            else {
                continue;
            };
            table.foreign_keys.push(SchemaForeignKey::file(column));
        }
        self
    }

    /// `key` of `table` as the merge names it.
    pub fn foreign_key(
        &self,
        table: &TableSchema,
        key: &SchemaForeignKey,
    ) -> coven_merge::ForeignKey {
        let parent = &self.tables[&key.target.to_ascii_lowercase()];
        coven_merge::ForeignKey::new(
            coven_merge::ConstraintColumns(
                key.columns
                    .iter()
                    .map(|c| crate::write_rows::column_name(table, c).to_owned())
                    .collect(),
            ),
            parent.name.clone(),
            coven_merge::ConstraintColumns(crate::write_rows::target_columns(parent, key)),
        )
    }

    /// Check that `declarations` fit this schema.
    pub fn validate(&self, declarations: &[SyncedTable]) -> Result<(), DbError> {
        let mut declared = BTreeSet::new();
        for declaration in declarations {
            if crate::internal_schema::reserved_name(&declaration.name) {
                return Err(DbError::InternalTable { table: declaration.name.clone() });
            }
            if !declared.insert(declaration.name.to_ascii_lowercase()) {
                return Err(SchemaError::DuplicateTable { table: declaration.name.clone() }.into());
            }
        }
        for table in self.tables.values() {
            for key in &table.foreign_keys {
                // Coven deletes file records itself, when the last reference
                // goes (§17.10); a key SQLite enforces would restrict, cascade
                // or set its rows as coven does, and coven wouldn't see it as
                // a reference. A file column is how a row references a file.
                if !key.file && crate::file_table::is_files(&key.target) {
                    return Err(SchemaError::FilesForeignKey {
                        table: table.name.clone(),
                        key: key.description(),
                    }
                    .into());
                }
                if (declared.contains(&table.name.to_ascii_lowercase())
                    || declared.contains(&key.target.to_ascii_lowercase()))
                    && [&key.on_delete, &key.on_update]
                        .iter()
                        .any(|action| *action == "SET DEFAULT")
                {
                    return Err(SchemaError::SetDefault {
                        table: table.name.clone(),
                        key: key.description(),
                    }
                    .into());
                }
            }
        }
        // A trigger on a table the app may follow (FOLLOWED) follows coven's
        // changes to it; run before one, it could skip it with RAISE(IGNORE)
        // and leave the table wrong.
        for ((kind, name), object) in &self.objects {
            if kind == "trigger"
                && object.follows()
                && !object.sql.as_deref().is_some_and(crate::schema_sql::after_trigger)
            {
                return Err(SchemaError::TriggerTiming {
                    trigger: name.clone(),
                    table: object.table.to_ascii_lowercase(),
                }
                .into());
            }
        }
        let mut audience_parents = BTreeMap::new();
        for declaration in declarations {
            let error_table = || declaration.name.clone();
            let table = self
                .tables
                .get(&declaration.name.to_ascii_lowercase())
                .ok_or_else(|| SchemaError::MissingTable { table: error_table() })?;
            let mut key: Vec<_> = table.columns.iter().filter(|c| c.primary_key > 0).collect();
            key.sort_by_key(|c| c.primary_key);
            if key.is_empty() {
                return Err(SchemaError::NoPrimaryKey { table: error_table() }.into());
            }
            if table.rowid_key().is_some() || key.iter().any(|c| c.default.is_some()) {
                return Err(SchemaError::GeneratedPrimaryKey { table: error_table() }.into());
            }
            if key.len() != declaration.key.len()
                || key
                    .iter()
                    .zip(&declaration.key)
                    .any(|(column, name)| !column.name.eq_ignore_ascii_case(name))
            {
                return Err(SchemaError::KeyColumns { table: error_table() }.into());
            }
            if let Some(column) = key.iter().find(|c| !c.not_null) {
                return Err(SchemaError::NullableKey {
                    table: error_table(),
                    column: column.name.clone(),
                }
                .into());
            }
            if declaration.identity == RowIdentity::IndependentUuid
                && !key.iter().any(|column| text_affinity(&column.kind))
            {
                return Err(SchemaError::IndependentKeyNotUuid { table: error_table() }.into());
            }
            for foreign_key in &table.foreign_keys {
                if foreign_key.replaces_reference() {
                    for column in &foreign_key.columns {
                        if key.iter().any(|k| k.name.eq_ignore_ascii_case(column)) {
                            return Err(SchemaError::PrimaryKeyAction {
                                table: error_table(),
                                column: column.clone(),
                            }
                            .into());
                        }
                    }
                }
            }
            for foreign_key in &table.foreign_keys {
                let targets_primary = self
                    .tables
                    .get(&foreign_key.target.to_ascii_lowercase())
                    .is_some_and(|parent| {
                        let primary = crate::write_rows::key_columns(parent);
                        !primary.is_empty()
                            && foreign_key.target_columns.len() == primary.len()
                            && (foreign_key.target_columns.iter().all(Option::is_none)
                                || primary.iter().all(|column| {
                                    foreign_key
                                        .target_columns
                                        .iter()
                                        .flatten()
                                        .filter(|target| target.eq_ignore_ascii_case(&column.name))
                                        .count()
                                        == 1
                                }))
                    });
                if !targets_primary {
                    return Err(SchemaError::ForeignKeyNotPrimaryKey {
                        table: table.name.clone(),
                        key: foreign_key.description(),
                    }
                    .into());
                }
            }
            let audience_key = match &declaration.audience {
                AudienceSource::Both { .. } => {
                    return Err(SchemaError::TwoAudiences { table: error_table() }.into())
                }
                AudienceSource::Store => None,
                // The audience cell travels in every insert, and a generated
                // column has none (format.md D5).
                AudienceSource::Column(column) => {
                    if !table.synced_columns().any(|c| {
                        c.name.eq_ignore_ascii_case(column) && c.not_null && text_affinity(&c.kind)
                    }) {
                        return Err(SchemaError::AudienceColumn {
                            table: error_table(),
                            column: column.clone(),
                        }
                        .into());
                    }
                    Some(column)
                }
                AudienceSource::ForeignKey(column) => {
                    let keys: Vec<_> = table.foreign_keys_of(column).collect();
                    if keys.iter().any(|f| f.columns.len() != 1) {
                        return Err(SchemaError::AudienceForeignKeyColumns {
                            table: error_table(),
                        }
                        .into());
                    }
                    let [foreign_key] = keys.as_slice() else {
                        return Err(SchemaError::AudienceForeignKeyTarget {
                            table: error_table(),
                            column: column.clone(),
                        }
                        .into());
                    };
                    if !declared.contains(&foreign_key.target.to_ascii_lowercase()) {
                        return Err(SchemaError::AudienceForeignKeyTarget {
                            table: error_table(),
                            column: column.clone(),
                        }
                        .into());
                    }
                    if foreign_key.replaces_reference() {
                        return Err(SchemaError::AudienceForeignKeyAction {
                            table: error_table(),
                            column: column.clone(),
                        }
                        .into());
                    }
                    audience_parents.insert(
                        declaration.name.to_ascii_lowercase(),
                        foreign_key.target.to_ascii_lowercase(),
                    );
                    Some(column)
                }
            };
            if let Some(audience_key) = audience_key {
                if declaration.identity == RowIdentity::SharedKey
                    && !key.iter().any(|c| c.name.eq_ignore_ascii_case(audience_key))
                {
                    return Err(SchemaError::AudienceConstraint {
                        table: error_table(),
                        constraint: "PRIMARY KEY".into(),
                    }
                    .into());
                }
                for index in &table.indices {
                    if !index.primary
                        && !index.columns.iter().any(|c| {
                            c.as_ref().is_some_and(|c| c.eq_ignore_ascii_case(audience_key))
                        })
                    {
                        return Err(SchemaError::AudienceConstraint {
                            table: error_table(),
                            constraint: index.name.clone(),
                        }
                        .into());
                    }
                }
            }
            for trigger in &declaration.shared_triggers {
                let found = self.objects.iter().find(|((kind, name), obj)| {
                    kind == "trigger"
                        && name.eq_ignore_ascii_case(trigger)
                        && obj.table.eq_ignore_ascii_case(&table.name)
                });
                let (_, object) = found.ok_or_else(|| SchemaError::MissingTrigger {
                    table: error_table(),
                    trigger: trigger.clone(),
                })?;
                if !object.sql.as_deref().is_some_and(guarded_trigger) {
                    return Err(SchemaError::SharedTriggerGuard {
                        table: error_table(),
                        trigger: trigger.clone(),
                    }
                    .into());
                }
            }
            let mut files = BTreeSet::new();
            for file in &declaration.files {
                let column = table
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&file.column))
                    .ok_or_else(|| SchemaError::FileColumn {
                        table: error_table(),
                        column: file.column.clone(),
                    })?;
                if !files.insert(column.name.to_ascii_lowercase()) {
                    return Err(SchemaError::FileColumnRepeated {
                        table: error_table(),
                        column: column.name.clone(),
                    }
                    .into());
                }
                // Coven writes the column when its row moves to another
                // audience (§17.2), which a generated column or one SQLite
                // also checks against another table would refuse.
                if column.generated {
                    return Err(SchemaError::FileColumnGenerated {
                        table: error_table(),
                        column: column.name.clone(),
                    }
                    .into());
                }
                if table.foreign_keys_of(&column.name).any(|key| !key.is_file()) {
                    return Err(SchemaError::FileColumnForeignKey {
                        table: error_table(),
                        column: column.name.clone(),
                    }
                    .into());
                }
            }
        }
        self.validate_key_collations(&declared)?;
        self.validate_local_children(&declared)?;
        self.validate_local_updates(&declared)?;
        for table in self.tables.values() {
            for key in &table.foreign_keys {
                for source in &key.columns {
                    let column = table
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(source))
                        .expect("foreign key column");
                    let sets_null = key.on_delete == "SET NULL" || key.on_update == "SET NULL";
                    // A reference computed from several stored columns could
                    // merge into a parent no write named, and an action can't
                    // assign it (§9.1).
                    if column.generated {
                        return Err(SchemaError::GeneratedForeignKey {
                            table: table.name.clone(),
                            column: column.name.clone(),
                        }
                        .into());
                    }
                    if column.not_null && sets_null {
                        return Err(SchemaError::ImpossibleAction {
                            table: table.name.clone(),
                            column: column.name.clone(),
                        }
                        .into());
                    }
                }
            }
        }
        for declaration in declarations {
            let mut path = BTreeSet::new();
            let mut table = declaration.name.to_ascii_lowercase();
            while let Some(parent) = audience_parents.get(&table) {
                if !path.insert(table) {
                    return Err(
                        SchemaError::AudienceCycle { table: declaration.name.clone() }.into()
                    );
                }
                table = parent.clone();
            }
        }
        Ok(())
    }

    /// The tables whose definition differs in `next`.
    pub fn changed_tables(&self, next: &Self) -> BTreeSet<String> {
        self.objects
            .iter()
            .filter(|(key, object)| next.objects.get(*key) != Some(*object))
            .chain(
                next.objects.iter().filter(|(key, object)| self.objects.get(*key) != Some(*object)),
            )
            .filter(|((kind, _), object)| kind != "view" && !object.follows())
            .map(|(_, object)| object.table.to_ascii_lowercase())
            .collect()
    }

    /// How `next` changes the synced tables named in `synced`.
    pub fn change_to(&self, next: &Self, synced: &BTreeSet<String>) -> MigrationChange {
        // Final declarations cannot tell us whether a vanished table used to sync.
        if self
            .objects
            .keys()
            .any(|identity| identity.0 == "table" && !next.objects.contains_key(identity))
        {
            return MigrationChange::Breaking;
        }
        let mut change = MigrationChange::NoChange;
        for (identity, before) in &self.objects {
            let after = next.objects.get(identity);
            if identity.0 == "view"
                || before.follows()
                || (!synced.contains(&before.table.to_ascii_lowercase())
                    && !after
                        .is_some_and(|object| synced.contains(&object.table.to_ascii_lowercase())))
            {
                continue;
            }
            let Some(after) = after else {
                return MigrationChange::Breaking;
            };
            if before == after {
                continue;
            }
            if identity.0 != "table" || before.table != after.table {
                return MigrationChange::Breaking;
            }
            let parts = before
                .sql
                .as_deref()
                .and_then(table_parts)
                .zip(after.sql.as_deref().and_then(table_parts));
            let Some(((old, old_suffix), (new, new_suffix))) = parts else {
                return MigrationChange::Breaking;
            };
            if old_suffix != new_suffix {
                return MigrationChange::Breaking;
            }
            // Existing clauses must remain verbatim in token form. Additional
            // clauses must name new columns and introduce no constraints.
            let old_names: BTreeSet<_> = self.tables[&identity.1.to_ascii_lowercase()]
                .columns
                .iter()
                .map(|c| c.name.to_ascii_lowercase())
                .collect();
            let table_key = identity.1.to_ascii_lowercase();
            let retained = next.tables[&table_key]
                .columns
                .iter()
                .filter(|column| old_names.contains(&column.name.to_ascii_lowercase()))
                .map(|column| &column.name);
            if !self.tables[&table_key].columns.iter().map(|column| &column.name).eq(retained) {
                return MigrationChange::Breaking;
            }
            // A generated column's value can fail on the rows the table has,
            // and on those an old version writes (§9.3).
            if next.tables[&table_key].columns.iter().any(|column| {
                column.generated && !old_names.contains(&column.name.to_ascii_lowercase())
            }) {
                return MigrationChange::Breaking;
            }
            let mut remaining = new;
            for clause in old {
                let Some(index) = remaining.iter().position(|c| *c == clause) else {
                    return MigrationChange::Breaking;
                };
                remaining.remove(index);
            }
            for clause in remaining {
                let column = clause.first().and_then(|token| match token {
                    sqlive::sql::Token::Word(name) | sqlive::sql::Token::Quoted(name) => {
                        Some(name.to_ascii_lowercase())
                    }
                    _ => None,
                });
                if column.is_none_or(|name| old_names.contains(&name))
                    || clause.iter().any(|t| {
                        ["constraint", "primary", "unique", "references", "check", "not", "collate"]
                            .iter()
                            .any(|w| t.word(w))
                    })
                {
                    return MigrationChange::Breaking;
                }
            }
            change = MigrationChange::Addition;
        }
        for ((kind, name), object) in &next.objects {
            if kind == "view"
                || object.follows()
                || !synced.contains(&object.table.to_ascii_lowercase())
            {
                continue;
            }
            if !self.objects.contains_key(&(kind.clone(), name.clone())) {
                if kind == "table" {
                    change = MigrationChange::Addition;
                    continue;
                }
                let table = object.table.to_ascii_lowercase();
                let on_new_table = matches!(kind.as_str(), "index" | "trigger")
                    && !self.tables.contains_key(&table)
                    && next.tables.contains_key(&table);
                if !on_new_table {
                    return MigrationChange::Breaking;
                }
            }
        }
        change
    }
}

/// One table's columns, indexes and foreign keys, as SQLite reports them: a
/// stored table's columns as `main` lists them, and a virtual table's as its
/// module gives them.
pub fn table(
    db: &StoreSql,
    main: &MainTables,
    name: &str,
    sql: String,
    objects: &BTreeMap<(String, String), SchemaObject>,
) -> Result<TableSchema, DbError> {
    let virtual_columns;
    let (listed, without_rowid) = match main.table(name) {
        Some(table) => (&table.columns, table.rowid == Rowid::Absent),
        None if main.virtual_tables().iter().any(|table| table == name) => {
            virtual_columns = db.table_columns(name)?;
            (&virtual_columns, false)
        }
        None => return Err(DbError::Invariant { what: "SQLite lists each table of its schema" }),
    };
    let mut columns = Vec::with_capacity(listed.len());
    for column in listed {
        columns.push(SchemaColumn {
            name: column.name.clone(),
            kind: column.declared_type.clone(),
            not_null: column.not_null,
            default: column.default.clone(),
            primary_key: column.primary_key,
            generated: column.hidden,
            collation: db.column_collation(name, &column.name)?,
        });
    }
    let mut indices = Vec::new();
    let mut plain_indices = Vec::new();
    for (index, primary, unique) in db.query(
        "SELECT name, origin = 'pk', \"unique\" FROM pragma_index_list(?1, 'main') ORDER BY seq",
        [name],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?)),
    )? {
        let sql =
            objects.get(&("index".into(), index.clone())).and_then(|object| object.sql.clone());
        if !unique {
            // Only CREATE INDEX makes an index that is not unique.
            let sql = sql.ok_or(DbError::Invariant { what: "a plain index has its statement" })?;
            plain_indices.push(PlainIndex { name: index, sql });
            continue;
        }
        let (columns, collations) = db
            .query(
                "SELECT name, coll FROM pragma_index_xinfo(?1, 'main') WHERE key ORDER BY seqno",
                [&index],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
            )?
            .into_iter()
            .unzip();
        indices.push(SchemaIndex { name: index, sql, primary, columns, collations });
    }
    let mut foreign_keys = BTreeMap::new();
    for (id, target, column, target_column, on_update, on_delete) in db.query("SELECT id, \"table\", \"from\", \"to\", on_update, on_delete FROM pragma_foreign_key_list(?1, 'main') ORDER BY id, seq", [name], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, Option<String>>(3)?, r.get::<_, String>(4)?, r.get::<_, String>(5)?)))? {
        let key = foreign_keys.entry(id).or_insert_with(|| SchemaForeignKey { target, columns: Vec::new(), target_columns: Vec::new(), on_update, on_delete, file: false });
        key.columns.push(column);
        key.target_columns.push(target_column);
    }
    Ok(TableSchema {
        name: name.to_owned(),
        sql,
        columns,
        indices,
        plain_indices,
        foreign_keys: foreign_keys.into_values().collect(),
        without_rowid,
    })
}

impl SchemaForeignKey {
    /// A file reference held in `column` (§17.2).
    pub fn file(column: String) -> Self {
        Self {
            target: crate::internal_schema::FILES.into(),
            columns: vec![column],
            target_columns: vec![Some("id".into())],
            on_update: "NO ACTION".into(),
            on_delete: "RESTRICT".into(),
            file: true,
        }
    }

    /// Whether this key is a file reference rather than one SQLite declares.
    pub fn is_file(&self) -> bool {
        self.file
    }

    /// The schema as text, one object to a line.
    pub fn description(&self) -> String {
        let columns = self.columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(", ");
        let target_columns =
            self.target_columns.iter().flatten().map(|c| identifier(c)).collect::<Vec<_>>();
        let target_columns = if target_columns.is_empty() {
            String::new()
        } else {
            format!(" ({})", target_columns.join(", "))
        };
        format!("({columns}) REFERENCES {}{target_columns}", identifier(&self.target))
    }

    /// Whether the key's action replaces or clears the child's reference.
    pub fn replaces_reference(&self) -> bool {
        [&self.on_update, &self.on_delete].iter().any(|s| s.eq_ignore_ascii_case("SET NULL"))
    }
}

/// Refuse a device-local table that has no primary key, or whose primary key
/// allows NULL (§9.2). Coven tells live queries which of a local table's rows
/// a write changed by their keys. A table with no key names no row, and
/// sqlive refuses it. A NULL key names no row either, so every live query
/// reading the table would run again after any change to it; refusing such a
/// key makes a NULL-keyed row impossible instead. An integer rowid alias has
/// no key index and can't hold NULL. Virtual tables and their shadow tables
/// are SQLite's own.
pub fn validate_local_keys(
    db: &StoreSql,
    main: &MainTables,
    schema: &Schema,
    declarations: &[SyncedTable],
) -> Result<(), DbError> {
    db.refuse_tables_without_primary_key(main)?;
    let synced: BTreeSet<String> =
        declarations.iter().map(|table| table.name.to_ascii_lowercase()).collect();
    let sqlite_own: BTreeSet<String> = main
        .virtual_tables()
        .iter()
        .chain(main.tables().iter().filter(|table| table.shadow).map(|table| &table.name))
        .map(|name| name.to_ascii_lowercase())
        .collect();
    for (name, table) in &schema.tables {
        if synced.contains(name)
            || sqlite_own.contains(name)
            || name == crate::internal_schema::FILES
            || !table.indices.iter().any(|index| index.primary)
        {
            continue;
        }
        if let Some(column) = table.columns.iter().find(|c| c.primary_key > 0 && !c.not_null) {
            return Err(SchemaError::NullableKey {
                table: table.name.clone(),
                column: column.name.clone(),
            }
            .into());
        }
    }
    Ok(())
}

/// Whether a column declared `kind` has text affinity.
pub fn text_affinity(kind: &str) -> bool {
    Affinity::declared(kind) == Affinity::Text
}

/// How one migration changed the schema and synced rows (§18.1).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MigrationChange {
    /// No synced definition or row changed and no table disappeared. Local-only and
    /// view changes must not be mistaken for a synced schema addition (§18.1).
    NoChange,
    /// Only synced tables or their columns were added.
    Addition,
    /// A table disappeared, a synced definition changed beyond an addition,
    /// or statements changed rows of synced tables.
    Breaking,
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;
