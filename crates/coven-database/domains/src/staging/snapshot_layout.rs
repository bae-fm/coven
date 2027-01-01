//! Where a snapshot's rows wait: one table per synced table, with a column
//! for each of the row's values, its cells' setters and their references'
//! parents, so one row of the snapshot is one SQL row. Staging writes them
//! as the body streams, and a load works on them with SQL (§16.2, §21.2). A
//! library with rows has them staged on the input connection, and its load
//! copies each to the writer once. An empty library has them staged in a file,
//! with the columns that the writer's copy has, and its load reads them there.

use crate::staging::staged_tables::{not_replaced, selected, text};
use coven_database_base::removal_schema::UniqueSql;
use coven_database_base::schema::TableSchema;
use coven_database_base::write_schema::WriteSchema;
use coven_merge::ForeignKey;
use sqlive::sql::identifier;

/// One synced table's columns as both connections lay them out.
pub struct TableLayout {
    /// The table's name.
    pub table: String,
    /// The start of every column of coven's own, which no app column of the
    /// table starts with.
    prefix: String,
    /// The app's columns whose cells sync, in the table's order: every one
    /// but a generated column, which SQLite computes (D7.1).
    pub columns: Vec<String>,
    /// The default of each column, when it declares one.
    pub defaults: Vec<Option<String>>,
    /// Each reference a cell can carry: the column's position and the key.
    pub pairs: Vec<(usize, ForeignKey)>,
}

impl TableLayout {
    pub(crate) fn new(schema: &coven_database_base::schema::Schema, table: &TableSchema) -> Self {
        let mut prefix = String::from("coven_");
        while table
            .columns
            .iter()
            .any(|column| column.name.to_ascii_lowercase().starts_with(&prefix))
        {
            prefix.push('_');
        }
        let columns: Vec<String> = table.synced_columns().map(|c| c.name.clone()).collect();
        let mut pairs = Vec::new();
        for foreign in &table.foreign_keys {
            let key = schema.foreign_key(table, foreign);
            for column in &key.columns.0 {
                let at = columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(column))
                    .expect("a reference column is a synced column of its table");
                pairs.push((at, key.clone()));
            }
        }
        Self {
            table: table.name.clone(),
            prefix,
            columns,
            defaults: table.synced_columns().map(|c| c.default.clone()).collect(),
            pairs,
        }
    }

    /// One of coven's columns, by its role.
    pub fn column(&self, name: &str) -> String {
        identifier(&format!("{}{name}", self.prefix))
    }
    /// The column of coven's that holds the value of app column `column`.
    pub fn value(&self, column: usize) -> String {
        self.column(&format!("v{column}"))
    }
    /// The column of coven's that holds the device that set app column `column`.
    pub fn setter_device(&self, column: usize) -> String {
        self.column(&format!("d{column}"))
    }
    /// The column that holds the setter of `column`.
    pub fn setter_number(&self, column: usize) -> String {
        self.column(&format!("n{column}"))
    }
    /// The column that holds parent `pair`'s key.
    pub fn parent_key(&self, pair: usize) -> String {
        self.column(&format!("k{pair}"))
    }
    /// The column that holds parent `pair`'s audience.
    pub fn parent_audience(&self, pair: usize) -> String {
        self.column(&format!("a{pair}"))
    }
    /// The column that holds parent `pair`'s generation.
    pub fn parent_generation(&self, pair: usize) -> String {
        self.column(&format!("g{pair}"))
    }

    /// The column of coven's that says whether a present row passes its
    /// table's schema (§9.3): 1 or 0, and NULL until the row is judged. A
    /// table with nothing in its schema to fail has 1.
    pub fn passes(&self) -> String {
        self.column("passes")
    }

    /// The number of a row, by which a statement that judges a batch of rows
    /// names one. It is the primary key of the writer's table.
    pub fn row(&self) -> String {
        self.column("row")
    }

    /// The column of a staging file's table that has the number of the row's
    /// staging, and of the installed rows that a load reads from it.
    pub fn staging(&self) -> String {
        self.column("staging")
    }

    /// The value SQLite is given to store for app column `column` of a row:
    /// `value` when `setter` says a cell sets the column, else its default.
    pub fn set_or_default(&self, column: usize, setter: &str, value: &str) -> String {
        format!(
            "CASE WHEN {setter} IS NOT NULL THEN {value} ELSE {} END",
            self.defaults[column].as_deref().unwrap_or("NULL")
        )
    }

    /// The app's columns that a row is given values for.
    pub fn app_columns(&self) -> impl Iterator<Item = String> + '_ {
        self.columns.iter().map(|name| identifier(name))
    }

    /// The value that SQLite is given for each of [`Self::app_columns`], where
    /// the parameter that `parameter` numbers has the value at a position of
    /// [`Self::names`].
    pub fn app_values<'a>(
        &'a self,
        parameter: impl Fn(usize) -> usize + 'a,
    ) -> impl Iterator<Item = String> + 'a {
        (0..self.columns.len()).map(move |j| {
            self.set_or_default(
                j,
                &format!("?{}", parameter(self.setter_at(j))),
                &format!("?{}", parameter(self.value_at(j))),
            )
        })
    }

    /// `unique`'s terms on an installed row, each NULL unless the row passes
    /// its schema and the constraint covers it: a row that fails its schema
    /// claims no value, and SQLite computes no term on it.
    pub fn claimed(&self, unique: &UniqueSql) -> Vec<String> {
        unique
            .expressions
            .iter()
            .map(|expression| {
                format!(
                    "(CASE WHEN {} AND ({}) THEN {expression} END) COLLATE BINARY",
                    self.passes(),
                    unique.predicate
                )
            })
            .collect()
    }

    /// Coven's columns in the order both connections read and write them:
    /// the row's identity; its current generation and that generation's
    /// write; `present`, whether it is at an odd generation; then its values,
    /// its cells' setters and its cells' parents.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> =
            ["key", "audience", "generation", "device", "number", "present"]
                .iter()
                .map(|name| self.column(name))
                .collect();
        names.extend((0..self.columns.len()).map(|j| self.value(j)));
        for j in 0..self.columns.len() {
            names.push(self.setter_device(j));
            names.push(self.setter_number(j));
        }
        for q in 0..self.pairs.len() {
            names.push(self.parent_key(q));
            names.push(self.parent_audience(q));
            names.push(self.parent_generation(q));
        }
        names
    }

    /// [`Self::names`] without the audience, which a staged snapshot's header
    /// gives for each of its rows.
    pub fn staged_names(&self) -> Vec<String> {
        let mut names = self.names();
        names.remove(Self::AUDIENCE);
        names
    }

    /// Positions in [`Self::names`].
    pub const KEY: usize = 0;
    /// The position of the audience.
    pub const AUDIENCE: usize = 1;
    /// The position of the generation.
    pub const GENERATION: usize = 2;
    /// The position of the setting device.
    pub const DEVICE: usize = 3;
    /// The position of the setting write's number.
    pub const NUMBER: usize = 4;
    /// The position of whether the row is present.
    pub const PRESENT: usize = 5;
    /// The position of the first column's value.
    pub const FIELDS: usize = 6;
    /// The position of the value of `column`.
    pub fn value_at(&self, column: usize) -> usize {
        Self::FIELDS + column
    }
    /// The position of the setter of `column`.
    pub fn setter_at(&self, column: usize) -> usize {
        Self::FIELDS + self.columns.len() + 2 * column
    }
    /// The position of parent `pair`.
    pub fn parent_at(&self, pair: usize) -> usize {
        Self::FIELDS + 3 * self.columns.len() + 3 * pair
    }
    /// How many columns [`Self::names`] gives.
    pub fn width(&self) -> usize {
        self.parent_at(self.pairs.len())
    }

    /// A staging table of `staging` on the input connection.
    pub fn staged(&self, staging: i64) -> String {
        format!("temp.{}", identifier(&format!("_coven_staged_{staging}_rows_{}", self.table)))
    }
    /// The writer's table of the snapshots being installed. The app chooses
    /// the table's name, and no fixed table's name starts with
    /// `_coven_install_table_`.
    pub fn installed(&self) -> String {
        format!("temp.{}", identifier(&format!("_coven_install_table_{}", self.table)))
    }

    /// The table of a staging file, in the database that a connection has the
    /// file as.
    pub fn filed(&self, database: &str) -> String {
        format!(
            "{}.{}",
            identifier(database),
            identifier(&format!("_coven_staged_rows_{}", self.table))
        )
    }

    /// The input connection's tables: coven's columns only, untyped, so each
    /// value keeps the storage class the snapshot gave it. A table is sorted by
    /// its rows' keys, the order in which a snapshot has them.
    pub fn create_staged(&self, staging: i64) -> String {
        format!(
            "CREATE TEMP TABLE {}({},PRIMARY KEY({})) WITHOUT ROWID;",
            self.staged(staging).trim_start_matches("temp."),
            self.staged_names().join(","),
            self.column("key")
        )
    }

    /// The writer's table: coven's columns, then the app's as SQLite would
    /// store them, with their declared types and collations, which the table's
    /// unique expressions read. The reload fills each generated column of a
    /// row that passes its schema.
    pub fn create_installed(&self, schema: &WriteSchema) -> String {
        format!(
            "CREATE TEMP TABLE {}({},{} INTEGER PRIMARY KEY,{},UNIQUE({},{}));",
            self.installed().trim_start_matches("temp."),
            self.names().join(","),
            self.row(),
            self.computed(schema),
            self.column("key"),
            self.column("audience")
        )
    }

    /// The staging file's table, in the file's own connection: the number of
    /// the row's staging, then the columns of the writer's table but the
    /// audience, which each staging has one of.
    pub fn create_filed(&self, schema: &WriteSchema) -> String {
        format!(
            "CREATE TABLE {}({staging} INTEGER NOT NULL,{},{} INTEGER NOT NULL,{},PRIMARY KEY({staging},{})) WITHOUT ROWID;",
            self.filed("main"),
            self.staged_names().join(","),
            self.row(),
            self.computed(schema),
            self.column("key"),
            staging = self.staging(),
        )
    }

    /// What coven works out of a row's records: its verdict, and the app's
    /// columns.
    fn computed(&self, schema: &WriteSchema) -> String {
        let rules = &schema.rules[&self.table];
        let unjudged = if rules.parts.is_empty() { " DEFAULT 1" } else { "" };
        format!("{} INTEGER{unjudged},{}", self.passes(), rules.plain_columns.join(","))
    }

    /// The names of the columns that coven works out of a row's records: its
    /// verdict, then the app's columns.
    pub fn computed_names(&self, schema: &WriteSchema) -> Vec<String> {
        let columns = &schema.table(&self.table).columns;
        std::iter::once(self.passes())
            .chain(columns.iter().map(|column| identifier(&column.name)))
            .collect()
    }

    /// The writer's view that an empty library's load reads in place of its
    /// table: the rows of the staging file attached as `database`, of each
    /// staging that [`FILES`] names, with the audience it gives and without
    /// those that another file replaces. The rows of a
    /// snapshot's furthest file are read without a look for replaced ones.
    pub fn create_installed_view(&self, schema: &WriteSchema, database: &str) -> String {
        let key = self.column("key");
        let staging = self.staging();
        format!(
            "CREATE TEMP VIEW {view} AS SELECT f.staging AS {staging},f.audience AS {audience},{columns}
             FROM {FILES} AS f CROSS JOIN {filed} AS s ON s.{staging}=f.staging
             WHERE f.older=0 OR {kept};",
            view = self.installed().trim_start_matches("temp."),
            audience = self.column("audience"),
            columns =
                selected(self.staged_names().into_iter().chain(self.computed_names(schema))),
            filed = self.filed(database),
            kept = not_replaced(&format!("s.{staging}"), &text(&self.table), &format!("s.{key}")),
        )
    }
}

/// The stagings whose rows an empty library's load installs: each with the
/// audience of its file, and whether another file of the snapshot reaches
/// further and replaces rows of it.
pub const FILES: &str = "temp._coven_install_files";

/// Create [`FILES`].
pub const CREATE_FILES: &str = "CREATE TEMP TABLE _coven_install_files(staging INTEGER PRIMARY KEY,audience TEXT NOT NULL,older INTEGER NOT NULL)";

/// The layout of every synced table, in declaration order.
pub struct SnapshotLayout {
    /// Each synced table's install layout.
    pub tables: Vec<TableLayout>,
}

impl SnapshotLayout {
    /// The layout of each synced table's install table.
    pub fn new(schema: &WriteSchema) -> Self {
        Self {
            tables: schema
                .declarations
                .iter()
                .map(|declaration| {
                    TableLayout::new(&schema.schema, schema.table(&declaration.name))
                })
                .collect(),
        }
    }

    /// The layout of a synced table; the caller checked that it syncs.
    pub fn table(&self, name: &str) -> &TableLayout {
        &self.tables[self.position(name)]
    }
    /// Where a synced table is in [`Self::tables`]; the caller checked that
    /// it syncs.
    pub fn position(&self, name: &str) -> usize {
        self.tables.iter().position(|table| table.table == name).expect("a synced table's layout")
    }
}

/// A staging's tables of its own, beside its rows' tables.
pub fn staged_table_name(staging: i64, name: &str) -> String {
    format!("temp._coven_staged_{staging}_{name}")
}
