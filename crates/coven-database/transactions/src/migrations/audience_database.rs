//! A database of its own that holds some audiences' rows at an earlier
//! version, and the check that runs a breaking migration over it (§18.3).
//!
//! The database holds the app's schema as it was, the rows of the store and
//! of each circle the device reads, and none of the device's local tables or
//! coven state, so a migration run there can read only what an audience
//! holds. A table that the last open didn't declare is local: only once the
//! run shows that it starts to sync do its rows go into the runs. Running the migrations there once per audience and comparing the
//! result with the real run's finds every read across audiences.

use crate::migrations::migration_capture::MigrationCapture;
use crate::migrations::migration_deleted_circles::{self, TakenOut};
use crate::{Migration, MigrationContext};
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::migration_snapshot::key_sql;
use coven_database_base::schema::{ListedSchema, Schema, TableSchema};
use coven_database_base::sqlite::{SharedTables, StoreSql};
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{audience, value};
use coven_database_base::write_rows::{
    column_list, column_name, key_columns, target_columns, AppValues, AppView,
};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, SyncedTable};
use coven_foundation::files::{StoreDir, StoreDirAccess};
use coven_merge::Audience;
use sqlive::rusqlite::params_from_iter;
use sqlive::rusqlite::types::Value as SqlValue;
use sqlive::sql::identifier;
use sqlive::Setup;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Stages the database for a run from the live connection, whose schema, as
/// read before the run, and rows it copies.
pub type Stage<'a> = dyn Fn(&StoreSql, &ListedSchema) -> Result<AudienceDatabase, DbError> + 'a;

/// The app's rows before a run, split by audience, in a database of their
/// own: the store's in its tables, each circle's in staging tables until its
/// run.
pub struct AudienceDatabase {
    /// None only while dropping, which closes the connection before the
    /// files go.
    database: Option<StoreSql>,
    directory: StoreDir,
    circles: BTreeSet<Audience>,
    /// The staged tables: each one's name, its staging table and its columns.
    staged: Vec<Staged>,
    /// The app's schema before the run.
    before: Schema,
    /// A reader of the live database, which sees it as it was before the run
    /// until the run commits: the rows of the tables that turn out to start
    /// syncing, under any name, come from it.
    live_before: StoreSql,
    /// The app's triggers by name and creating SQL: none fires on a copied
    /// row, so a run takes them out while it inserts its circle's rows.
    triggers: Vec<(String, String)>,
}

/// The database of one audience that a breaking migration's check runs in.
pub struct Staged {
    table: String,
    staging: String,
    columns: Vec<String>,
}

impl AudienceDatabase {
    /// Copy the schema `before` and its synced rows out of `live`: tables
    /// first, then the rows, then the indexes, views and triggers, so no
    /// trigger fires on a copied row. Its connection reads the app's
    /// `host_tables`, empty, as every connection to the store does. `listed`
    /// is the live schema, and `shared` the listing of its tables that the
    /// live database's connections share.
    pub fn stage(
        directory: &StoreDir,
        sqlite: &coven_database_base::SqliteSettings,
        functions: &coven_database_domains::SqlFunctions,
        sync_functions: Option<&coven_database_domains::SyncFunctions>,
        observer: &coven_database_base::store_failure::StoreHandle,
        host_tables: &coven_database_base::app_host_tables::AppHostTables,
        device: coven_foundation::id_source::DeviceId,
        tables: &[SyncedTable],
        live: &StoreSql,
        listed: &ListedSchema,
        shared: &Arc<SharedTables>,
    ) -> Result<Self, DbError> {
        directory.remove_audience_database()?;
        let before = listed.with_files(&coven_database_base::file_table::registered_columns(live)?);
        let facts = coven_database_domains::sql::memory_facts::ProcessFacts::new(
            observer.clone(),
            host_tables,
        )?;
        let views = |setup: &Setup<'_, coven_database_base::app_policy::CovenPolicy>| {
            coven_database_domains::sql::coven_functions::register_views(
                setup,
                device,
                &facts,
                sync_functions,
            )
        };
        let database = StoreSql::open(
            &directory.audience_database_path(),
            false,
            CovenPolicy::new(tables).reading_host_tables(host_tables),
            sqlite,
            &coven_database_domains::sql::connection_setup::setup(functions, Some(&views)),
        )?;
        let live_before = StoreSql::open(
            &directory.database_path(),
            true,
            CovenPolicy::sharing(tables, shared).reading_host_tables(host_tables),
            sqlite,
            &coven_database_domains::sql::connection_setup::setup(functions, None),
        )?;
        // From here every way out removes the files.
        let mut result = Self {
            database: Some(database),
            directory: directory.clone(),
            circles: BTreeSet::new(),
            staged: Vec::new(),
            triggers: before.triggers(),
            before: before.clone(),
            live_before,
        };
        let database = result.database.as_mut().expect("open");
        // The tables that synced before this run, as the last open declared
        // them.
        let before_run: BTreeSet<String> = coven_database_base::row_queries::declared_tables(live)?
            .into_iter()
            .map(|table| table.to_ascii_lowercase())
            .collect();
        let (mut circles, mut staged) = (BTreeSet::new(), Vec::new());
        // One transaction makes the whole copy, coven's tables included: on
        // their own, each of their statements commits, and syncs, alone.
        database.transaction(|scratch| {
            scratch.batch(&coven_database_base::internal_schema::initial_schema())?;
            scratch.batch("PRAGMA defer_foreign_keys=ON")?;
            // A virtual table's shadow tables come with it, and SQLite
            // refuses to create one by name. Their rows are the virtual
            // table's own and not synced: the copy holds the table empty.
            let shadows: BTreeSet<String> = listed
                .tables
                .tables()
                .iter()
                .filter(|table| table.shadow)
                .map(|table| table.name.to_ascii_lowercase())
                .collect();
            for sql in before.create_table_sql(&shadows) {
                scratch.batch(sql)?;
            }
            for table in before.tables.values() {
                // Coven's files table is synced, and a migration may read it
                // (a join to a file's size), so its rows are copied like any.
                if !(coven_database_base::file_table::is_files(&table.name)
                    || before_run.contains(&table.name.to_ascii_lowercase()))
                    || key_columns(table).is_empty()
                {
                    continue;
                }
                copy_rows(live, scratch, table, &mut circles, &mut staged)?;
            }
            for kind in ["index", "view", "trigger"] {
                for sql in before.create_sql(kind) {
                    scratch.batch(sql)?;
                }
            }
            Ok::<_, DbError>(())
        })?;
        result.circles = circles;
        result.staged = staged;
        Ok(result)
    }
}

impl AudienceDatabase {
    /// The values `columns` held in each row of `table` before the run, by
    /// the row's key.
    pub fn before_run(
        &self,
        table: &str,
        columns: &[&String],
    ) -> Result<BTreeMap<Vec<u8>, Vec<coven_format::value::Value>>, DbError> {
        let table = &self.before.tables[&table.to_ascii_lowercase()];
        let selected: String =
            columns.iter().map(|column| format!(",{}", identifier(column))).collect();
        let sql = format!(
            "SELECT {}{selected} FROM main.{}",
            key_sql(table, ""),
            identifier(&table.name)
        );
        let mut rows = BTreeMap::new();
        self.live_before.for_each::<_, DbError>(&sql, [], |r| {
            let values = (0..columns.len())
                .map(|i| value(r.get_ref(i + 1)?))
                .collect::<sqlive::rusqlite::Result<Vec<_>>>()?;
            rows.insert(r.get(0)?, values);
            Ok(())
        })?;
        Ok(rows)
    }
}

impl Drop for AudienceDatabase {
    fn drop(&mut self) {
        // An open file cannot be removed on every platform.
        drop(self.database.take());
        // A file left behind is space no longer used: the next check replaces it.
        self.directory.remove_audience_database().ok();
    }
}

/// Run `migrations` over the store's rows alone, then over each circle's rows
/// with the store's, and compare each audience's rows, and the store's, with
/// `live`'s after the real run. The first table whose rows differ is
/// `MigrationReadsAcross`. `started` names, before the run and after it, the
/// tables that sync after it and that the last open didn't declare. The rows
/// of `taken_out`, which coven took out because their circle is deleted, are
/// in no run, and the foreign keys that reference them act in each. `schema`
/// is the schema the real run left, with the file columns of `tables`.
pub fn verify(
    audiences: &mut AudienceDatabase,
    live: &StoreSql,
    call: &StoreCall<'_>,
    migrations: &[&Migration],
    schema: &Schema,
    tables: &[SyncedTable],
    started: &BTreeMap<String, String>,
    taken_out: &[TakenOut],
) -> Result<(), DbError> {
    let schema = WriteSchema::of(live, call, tables.to_vec(), schema.clone())?;
    let view = AppView::after(live, &schema);
    // Coven's files table is the one synced table no migration changes
    // (§18.7), so there is nothing in it to compare; its rows are copied so a
    // migration can read them.
    let compared: Vec<&TableSchema> = schema
        .declarations
        .iter()
        .map(|declaration| schema.table(&declaration.name))
        .filter(|table| {
            table.name != coven_database_base::internal_schema::FILES
                && !key_columns(table).is_empty()
        })
        .collect();
    let runs: Vec<Audience> =
        std::iter::once(Audience::Store).chain(audiences.circles.iter().cloned()).collect();
    let staged = &audiences.staged;
    let (before, live_before) = (&audiences.before, &audiences.live_before);
    let triggers = &audiences.triggers;
    let database = audiences.database.as_mut().expect("open");
    let difference = coven_database_base::store_call::outside_store(|scratch_call| {
        database.transaction(|scratch| {
            // Rows go in a table at a time, a child's perhaps before its parent's.
            scratch.batch("PRAGMA defer_foreign_keys=ON")?;
            let taken_keys = migration_deleted_circles::keys(taken_out);
            let mut starting = Vec::new();
            for (number, (old, new)) in started.iter().enumerate() {
                let table = &before.tables[&old.to_ascii_lowercase()];
                let new = &schema.table(new).name;
                let left_out =
                    taken_keys.iter().filter(|(name, _)| name == new).map(|(_, key)| key).collect();
                starting.push(keep_rows(live_before, scratch, table, number, &left_out)?);
            }
            follow_parents(scratch, before, staged, &starting)?;
            let store_starting: Vec<&Staged> = starting.iter().collect();
            let staged: Vec<&Staged> = staged.iter().chain(&starting).collect();
            for run in &runs {
                scratch.batch("SAVEPOINT reads_across")?;
                // The store's rows of the tables that start to sync, which
                // every run holds. One may reference a local table, which is
                // empty here: the rollback takes the row out again, so no
                // commit finds the reference.
                insert_rows(scratch, &store_starting, &Audience::Store, triggers)?;
                if *run != Audience::Store {
                    insert_rows(scratch, &staged, run, triggers)?;
                }
                run_migrations(scratch, scratch_call, migrations)?;
                // The migrations may have changed which triggers there are.
                if !taken_out.is_empty() {
                    let listed = scratch.main_tables()?;
                    let triggers = Schema::listed(scratch, &listed)?.triggers();
                    without_triggers(scratch, &triggers, || {
                        migration_deleted_circles::take_out_of_check(scratch, &schema, taken_out)
                    })?;
                }
                let mut difference = None;
                // One table's rows at a time, so a large library holds no more
                // than its largest table.
                for table in &compared {
                    let live_rows = read_live(live, &view, table)?;
                    let scratch_rows = read_table(scratch, table)?;
                    if let Some(audience) = differing(run, &live_rows, &scratch_rows) {
                        difference = Some((table.name.clone(), audience));
                        break;
                    }
                }
                scratch.batch("ROLLBACK TO reads_across; RELEASE reads_across")?;
                if difference.is_some() {
                    return Ok::<_, DbError>(difference);
                }
            }
            Ok(None)
        })
    })?;
    match difference {
        Some((table, audience)) => Err(DbError::MigrationReadsAcross { table, audience }),
        None => Ok(()),
    }
}

/// Insert the rows that `staged` holds for `audience`. No app trigger fires on
/// a copied row: the triggers go out while the rows go in.
pub fn insert_rows(
    scratch: &StoreSql,
    staged: &[&Staged],
    audience: &Audience,
    triggers: &[(String, String)],
) -> Result<(), DbError> {
    without_triggers(scratch, triggers, || {
        for stage in staged {
            let columns = stage.columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
            scratch.execute(
                &format!(
                    "INSERT INTO main.{t}({columns}) SELECT {columns} FROM temp.{s} WHERE coven_audience=?1",
                    t = identifier(&stage.table),
                    s = identifier(&stage.staging),
                ),
                [audience.to_string()],
            )?;
        }
        Ok(())
    })
}

/// Run `change` with `triggers`, by name and SQL, taken out of `scratch`.
fn without_triggers(
    scratch: &StoreSql,
    triggers: &[(String, String)],
    change: impl FnOnce() -> Result<(), DbError>,
) -> Result<(), DbError> {
    for (name, _) in triggers {
        scratch.batch(&format!("DROP TRIGGER main.{}", identifier(name)))?;
    }
    change()?;
    for (_, sql) in triggers {
        scratch.batch(sql)?;
    }
    Ok(())
}

/// The audience whose rows differ between the real run's rows and a run over
/// `run`'s rows and the store's, if any: a row either run holds that the other
/// does not, or holds with other values.
pub fn differing(
    run: &Audience,
    live: &BTreeMap<Vec<u8>, (AppValues, Audience)>,
    scratch: &BTreeMap<Vec<u8>, AppValues>,
) -> Option<Audience> {
    for (key, values) in scratch {
        match live.get(key) {
            Some((live_values, _)) if live_values == values => {}
            Some((_, audience)) => return Some(audience.clone()),
            None => return Some(run.clone()),
        }
    }
    for (key, (values, audience)) in live {
        if (*audience == Audience::Store || audience == run) && scratch.get(key) != Some(values) {
            return Some(audience.clone());
        }
    }
    None
}

/// Run `migrations` over `scratch`, a database of one audience's rows.
pub fn run_migrations(
    scratch: &StoreSql,
    call: &StoreCall<'_>,
    migrations: &[&Migration],
) -> Result<(), DbError> {
    let mut before = Schema::read(scratch, &[])?;
    let mut capture = MigrationCapture::new(scratch, call)?;
    for migration in migrations {
        let context = MigrationContext::new(scratch, before, capture);
        scratch.migrating(|| migration.apply(&context))?;
        let after = Schema::read(scratch, &[])?;
        let (_, _, next) = context.finish(&after);
        capture = next;
        before = after;
    }
    Ok(())
}

/// A synced table's rows in `live` by key, each with its audience.
pub fn read_live(
    live: &StoreSql,
    view: &AppView<'_>,
    table: &TableSchema,
) -> Result<BTreeMap<Vec<u8>, (AppValues, Audience)>, DbError> {
    let mut rows = BTreeMap::new();
    for (key, values) in read_table(live, table)? {
        let audience = view.audience_of(table, &values)?;
        rows.insert(key, (values, audience));
    }
    Ok(rows)
}

/// A synced table's rows by key.
pub fn read_table(
    database: &StoreSql,
    table: &TableSchema,
) -> Result<BTreeMap<Vec<u8>, AppValues>, DbError> {
    let sql = format!(
        "SELECT {},{} FROM main.{}",
        key_sql(table, ""),
        column_list(table),
        identifier(&table.name)
    );
    let mut rows = BTreeMap::new();
    database.for_each::<_, DbError>(&sql, [], |r| {
        let key: Vec<u8> = r.get(0)?;
        let values = table
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| Ok((c.name.clone(), value(r.get_ref(i + 1)?)?)))
            .collect::<sqlive::rusqlite::Result<AppValues>>()?;
        rows.insert(key, values);
        Ok(())
    })?;
    Ok(rows)
}

/// Copy the rows of `table`, which the last open declared, from `live`: the
/// store's into `scratch`'s table, a circle's into a staging table with its
/// audience.
///
/// Every write that makes a synced row records it (a write, a received
/// change, an installed snapshot, a migration's own changes), so a row of such
/// a table with no merge record is damage: `UnrecordedRow`, never a guessed
/// audience.
pub fn copy_rows(
    live: &StoreSql,
    scratch: &StoreSql,
    table: &TableSchema,
    circles: &mut BTreeSet<Audience>,
    staged: &mut Vec<Staged>,
) -> Result<(), DbError> {
    let audiences = row_audiences(live, &table.name)?;
    let columns: Vec<String> = table.synced_columns().map(|c| c.name.clone()).collect();
    let list = columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
    let stage = Staged {
        table: table.name.clone(),
        staging: format!("_coven_audience_stage_{}", staged.len()),
        columns,
    };
    let mut insert_circle = None;
    let insert_store = format!(
        "INSERT INTO main.{}({list}) VALUES({})",
        identifier(&table.name),
        vec!["?"; stage.columns.len()].join(",")
    );
    let sql = format!("SELECT {},{list} FROM main.{}", key_sql(table, ""), identifier(&table.name));
    live.for_each::<_, DbError>(&sql, [], |r| {
        let key: Vec<u8> = r.get(0)?;
        let values = (0..stage.columns.len())
            .map(|i| r.get::<_, SqlValue>(i + 1))
            .collect::<sqlive::rusqlite::Result<Vec<_>>>()?;
        let audience = audiences
            .get(&key)
            .ok_or_else(|| DbError::UnrecordedRow { table: table.name.clone() })?;
        match audience {
            Audience::Store => {
                scratch.execute(&insert_store, params_from_iter(values))?;
            }
            circle => {
                if insert_circle.is_none() {
                    insert_circle = Some(create_staging(scratch, &stage)?);
                }
                let mut parameters = vec![SqlValue::Text(circle.to_string())];
                parameters.extend(values);
                scratch.execute(
                    insert_circle.as_ref().expect("staging table made"),
                    params_from_iter(parameters),
                )?;
                circles.insert(circle.clone());
            }
        }
        Ok(())
    })?;
    if insert_circle.is_some() {
        staged.push(stage);
    }
    Ok(())
}

/// Keep aside the rows of `table`, which starts to sync and which the last open
/// didn't declare, as `live_before` has them, each as the store's until
/// `follow_parents` finds it a circle's. No record is read: the app may have
/// changed these rows since any record of them. The rows with a key in
/// `left_out` stay out.
pub fn keep_rows(
    live_before: &StoreSql,
    scratch: &StoreSql,
    table: &TableSchema,
    number: usize,
    left_out: &BTreeSet<&Vec<u8>>,
) -> Result<Staged, DbError> {
    let stage = Staged {
        table: table.name.clone(),
        staging: format!("_coven_audience_starting_{number}"),
        columns: table.synced_columns().map(|c| c.name.clone()).collect(),
    };
    let insert = create_staging(scratch, &stage)?;
    let list = stage.columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
    let sql = format!("SELECT {},{list} FROM main.{}", key_sql(table, ""), identifier(&table.name));
    live_before.for_each::<_, DbError>(&sql, [], |r| {
        if left_out.contains(&r.get::<_, Vec<u8>>(0)?) {
            return Ok(());
        }
        let mut parameters = vec![SqlValue::Text(Audience::Store.to_string())];
        for i in 0..stage.columns.len() {
            parameters.push(r.get::<_, SqlValue>(i + 1)?);
        }
        scratch.execute(&insert, params_from_iter(parameters))?;
        Ok(())
    })?;
    Ok(stage)
}

/// Make the temporary table of `stage`, and return the statement that inserts a
/// row, its audience first.
pub fn create_staging(scratch: &StoreSql, stage: &Staged) -> Result<String, DbError> {
    let list = stage.columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
    let staging = identifier(&stage.staging);
    scratch.batch(&format!("CREATE TEMP TABLE {staging}(coven_audience TEXT NOT NULL,{list})"))?;
    Ok(format!(
        "INSERT INTO temp.{staging}(coven_audience,{list}) VALUES(?,{})",
        vec!["?"; stage.columns.len()].join(",")
    ))
}

/// Give each row of the `starting` tables that references a circle's row,
/// through any chain, that circle: only its run holds the parent. Every other
/// row stays the store's, which every run holds (§18.3).
pub fn follow_parents(
    scratch: &StoreSql,
    before: &Schema,
    staged: &[Staged],
    starting: &[Staged],
) -> Result<(), DbError> {
    let store = Audience::Store.to_string();
    let mut statements = Vec::new();
    for child in starting {
        let table = &before.tables[&child.table.to_ascii_lowercase()];
        for key in &table.foreign_keys {
            for parent in staged.iter().chain(starting) {
                if !parent.table.eq_ignore_ascii_case(&key.target) {
                    continue;
                }
                let target = &before.tables[&parent.table.to_ascii_lowercase()];
                let references = key
                    .columns
                    .iter()
                    .zip(target_columns(target, key))
                    .map(|(c, p)| {
                        format!("p.{}=c.{}", identifier(&p), identifier(column_name(table, c)))
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                statements.push(format!(
                    "UPDATE temp.{} AS c SET coven_audience=p.coven_audience FROM temp.{} AS p WHERE c.coven_audience=?1 AND p.coven_audience<>?1 AND {references}",
                    identifier(&child.staging),
                    identifier(&parent.staging),
                ));
            }
        }
    }
    // A chain of references takes a pass for each link.
    loop {
        let mut changed = 0;
        for statement in &statements {
            changed += scratch.execute(statement, [&store])?;
        }
        if changed == 0 {
            return Ok(());
        }
    }
}

/// The audience of each row of `table` that is present, by key.
pub fn row_audiences(live: &StoreSql, table: &str) -> Result<BTreeMap<Vec<u8>, Audience>, DbError> {
    let rows = live.query(
        &format!(
            "SELECT r.key,r.audience,r.generation FROM _coven_rows r WHERE r.table_name=?1 AND NOT EXISTS(SELECT 1 FROM _coven_rows newer WHERE newer.table_name=r.table_name AND newer.key=r.key AND newer.audience=r.audience AND newer.generation>r.generation) AND NOT {}",
            coven_database_base::internal_schema::RULES_REMOVED_SQL
        ),
        [table],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                audience(r, 1)?,
                coven_database_base::write_encoding::counter(r.get(2)?)?,
            ))
        },
    )?;
    Ok(rows
        .into_iter()
        .filter(|(_, _, generation)| coven_merge::generation_present(*generation))
        .map(|(key, audience, _)| (key, audience))
        .collect())
}

#[cfg(test)]
#[path = "audience_database_tests.rs"]
mod tests;
