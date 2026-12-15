//! A database of its own that holds some audiences' rows at an earlier
//! version, and the check that runs a breaking migration over it (§18.3).
//!
//! The database holds the app's schema as it was, the rows of the store and
//! of each circle the device reads, and none of the device's local tables or
//! coven state, so a migration run there can read only what an audience
//! holds. Running the migrations there once per audience and comparing the
//! result with the real run's finds every read across audiences.

use crate::migrations::migration_capture::MigrationCapture;
use crate::{Migration, MigrationContext};
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::migration_snapshot::key_sql;
use coven_database_base::schema::{Schema, TableSchema};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{audience, value};
use coven_database_base::write_rows::{column_list, key_columns, AppValues, AppView};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, SyncedTable};
use coven_foundation::files::{StoreDir, StoreDirAccess};
use coven_merge::Audience;
use sqlive::rusqlite::params_from_iter;
use sqlive::rusqlite::types::Value as SqlValue;
use sqlive::sql::identifier;
use sqlive::Setup;
use std::collections::{BTreeMap, BTreeSet};

/// Stages the database for a run from the live connection, whose schema and
/// rows it copies.
pub type Stage<'a> = dyn Fn(&StoreSql, &StoreCall<'_>) -> Result<AudienceDatabase, DbError> + 'a;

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
    /// `host_tables`, empty, as every connection to the store does.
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
        call: &StoreCall<'_>,
    ) -> Result<Self, DbError> {
        directory.remove_audience_database()?;
        let before =
            Schema::read(live, &coven_database_base::file_table::registered_columns(live)?)?;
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
        // From here every way out removes the files.
        let mut result = Self {
            database: Some(database),
            directory: directory.clone(),
            circles: BTreeSet::new(),
            staged: Vec::new(),
            triggers: before.triggers(),
        };
        let database = result.database.as_mut().expect("open");
        let synced = MigrationCapture::new(live, call, tables)?.synced().clone();
        let before_run = synced_before(live)?;
        let (mut circles, mut staged) = (BTreeSet::new(), Vec::new());
        // One transaction makes the whole copy, coven's tables included: on
        // their own, each of their statements commits, and syncs, alone.
        database.transaction(|scratch| {
            scratch.batch(&coven_database_base::internal_schema::initial_schema())?;
            scratch.batch("PRAGMA defer_foreign_keys=ON")?;
            // A virtual table's shadow tables come with it, and SQLite
            // refuses to create one by name. Their rows are the virtual
            // table's own and not synced: the copy holds the table empty.
            let shadows: BTreeSet<String> = live
                .query(
                    "SELECT lower(name) FROM pragma_table_list WHERE schema='main' AND type='shadow'",
                    [],
                    |r| r.get(0),
                )?
                .into_iter()
                .collect();
            for sql in before.create_table_sql(&shadows) {
                scratch.batch(sql)?;
            }
            for table in before.tables.values() {
                let name = table.name.to_ascii_lowercase();
                // Coven's files table is synced, and a migration may read it
                // (a join to a file's size), so its rows are copied like any.
                if !(coven_database_base::file_table::is_files(&table.name) || synced.contains(&name))
                    || key_columns(table).is_empty()
                {
                    continue;
                }
                let synced_before_run =
                    coven_database_base::file_table::is_files(&table.name) || before_run.contains(&name);
                copy_rows(live, scratch, table, synced_before_run, &mut circles, &mut staged)?;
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
/// `MigrationReadsAcross`.
pub fn verify(
    audiences: &mut AudienceDatabase,
    live: &StoreSql,
    call: &StoreCall<'_>,
    migrations: &[&Migration],
    tables: &[SyncedTable],
) -> Result<(), DbError> {
    let schema = WriteSchema::read(live, call, tables.to_vec())?;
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
    let triggers = &audiences.triggers;
    let database = audiences.database.as_mut().expect("open");
    let difference = coven_database_base::store_call::outside_store(|scratch_call| {
        database.transaction(|scratch| {
        for run in &runs {
            scratch.batch("SAVEPOINT reads_across")?;
            if *run != Audience::Store {
                // The store's rows were copied before the app's triggers
                // existed; the circle's go in the same way, so none fires on
                // a copied row. The savepoint's rollback restores them.
                for (name, _) in triggers {
                    scratch.batch(&format!("DROP TRIGGER main.{}", identifier(name)))?;
                }
                for stage in staged {
                    let columns = stage.columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
                    scratch.execute(
                        &format!(
                            "INSERT INTO main.{t}({columns}) SELECT {columns} FROM temp.{s} WHERE coven_audience=?1",
                            t = identifier(&stage.table),
                            s = identifier(&stage.staging),
                        ),
                        [run.to_string()],
                    )?;
                }
                for (_, sql) in triggers {
                    scratch.batch(sql)?;
                }
            }
            run_migrations(scratch, scratch_call, migrations, tables)?;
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
    tables: &[SyncedTable],
) -> Result<(), DbError> {
    let mut before = Schema::read(scratch, &[])?;
    let mut capture = MigrationCapture::new(scratch, call, tables)?;
    for migration in migrations {
        let context = MigrationContext::new(scratch, before, capture);
        scratch.migrating(|| migration.apply(&context))?;
        let after = Schema::read(scratch, &[])?;
        let (_, _, next) = context.finish(&after);
        capture = next;
        before = after;
    }
    capture.discard()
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

/// Copy `table`'s rows from `live`: the store's into `scratch`'s table, a
/// circle's into a staging table with its audience.
///
/// Every write that makes a synced row records it (a write, a received
/// change, an installed snapshot, a migration's own changes), so a row of a
/// table that synced before this run and has no merge record is damage:
/// `UnrecordedRow`, never a guessed audience. The one table whose rows can
/// have none is one that was local before and is synced from this run on
/// (`synced_before_run` is false): its rows belong to this device alone and
/// every run holds them, as it holds the store's.
pub fn copy_rows(
    live: &StoreSql,
    scratch: &StoreSql,
    table: &TableSchema,
    synced_before_run: bool,
    circles: &mut BTreeSet<Audience>,
    staged: &mut Vec<Staged>,
) -> Result<(), DbError> {
    let audiences = row_audiences(live, &table.name)?;
    let columns: Vec<String> = table.synced_columns().map(|c| c.name.clone()).collect();
    let list = columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",");
    let staging = format!("_coven_audience_stage_{}", staged.len());
    let mut stage = None;
    let insert_store = format!(
        "INSERT INTO main.{}({list}) VALUES({})",
        identifier(&table.name),
        vec!["?"; columns.len()].join(",")
    );
    let sql = format!("SELECT {},{list} FROM main.{}", key_sql(table, ""), identifier(&table.name));
    live.for_each::<_, DbError>(&sql, [], |r| {
        let key: Vec<u8> = r.get(0)?;
        let values = (0..columns.len())
            .map(|i| r.get::<_, SqlValue>(i + 1))
            .collect::<sqlive::rusqlite::Result<Vec<_>>>()?;
        let audience = match audiences.get(&key) {
            Some(audience) => audience.clone(),
            None if !synced_before_run => Audience::Store,
            None => return Err(DbError::UnrecordedRow { table: table.name.clone() }),
        };
        match audience {
            Audience::Store => {
                scratch.execute(&insert_store, params_from_iter(values))?;
            }
            circle => {
                if stage.is_none() {
                    scratch.batch(&format!(
                        "CREATE TEMP TABLE {}(coven_audience TEXT NOT NULL,{})",
                        identifier(&staging),
                        columns.iter().map(|c| identifier(c)).collect::<Vec<_>>().join(",")
                    ))?;
                    stage = Some(format!(
                        "INSERT INTO temp.{}(coven_audience,{list}) VALUES(?,{})",
                        identifier(&staging),
                        vec!["?"; columns.len()].join(",")
                    ));
                }
                let mut parameters = vec![SqlValue::Text(circle.to_string())];
                parameters.extend(values);
                scratch.execute(
                    stage.as_ref().expect("staging table made"),
                    params_from_iter(parameters),
                )?;
                circles.insert(circle);
            }
        }
        Ok(())
    })?;
    if stage.is_some() {
        staged.push(Staged { table: table.name.clone(), staging, columns });
    }
    Ok(())
}

/// The tables whose columns the library recorded as synced before this run, lowercase.
pub fn synced_before(live: &StoreSql) -> Result<BTreeSet<String>, DbError> {
    Ok(live
        .query("SELECT DISTINCT lower(table_name) FROM _coven_columns WHERE synced=1", [], |r| {
            r.get(0)
        })?
        .into_iter()
        .collect())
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
