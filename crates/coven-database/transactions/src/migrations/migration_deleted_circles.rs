//! The rows that the app left in a deleted circle, in a table it didn't
//! declare and that a breaking migration starts syncing. coven takes them out
//! of the table, as a circle's deletion takes out the rows of a table the app
//! declares (§15.9), and keeps each as a frozen lost value.
use crate::migrations::audience_database::AudienceDatabase;
use coven_database_base::declaration::AudienceSource;
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::sql_value;
use coven_database_base::write_rows::{
    column_name, key_parameters, key_predicate, AppKey, AppValues, AppView,
};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::apply::removal::{applying, change_app_rows};
use coven_database_domains::merge::merge_store::MergeStore;
use coven_format::loss::{Loss, LossCause, LossValues};
use coven_foundation::id_source::CircleId;
use coven_merge::{Audience, Cell, ColumnValue, RowId, Rule, Slot, WriteId};
use sqlive::rusqlite::params_from_iter;
use sqlive::sql::identifier;
use std::collections::{BTreeMap, BTreeSet};

/// One row that coven took out.
pub struct TakenOut {
    /// The row, under its table's name after the run.
    row: RowId,
    /// The entry that deleted its circle.
    deletion: Slot,
    /// Its synced columns as the run's statements left them.
    values: AppValues,
}

/// The rows of `taken`, as the app's tables are keyed.
pub fn keys(taken: &[TakenOut]) -> BTreeSet<AppKey> {
    taken.iter().map(|taken| (taken.row.table.clone(), taken.row.key.clone())).collect()
}

/// Take out of each table that `started` names, before the run and after it,
/// the rows that the app had left in a circle of `deleted`. `names` is the
/// run's, and `before_run` reads the database as it was before the run.
///
/// A row of a deleted circle that the table didn't have in that circle then is
/// one that the run's own statements wrote there, which fails the run
/// (§18.4).
pub fn take_out(
    database: &StoreSql,
    schema: &WriteSchema,
    before_run: &AudienceDatabase,
    names: &MigrationMatch,
    started: &BTreeMap<String, String>,
    deleted: &BTreeMap<CircleId, Slot>,
) -> Result<Vec<TakenOut>, DbError> {
    let view = AppView::after(database, schema).without_row_cache();
    let mut taken = Vec::new();
    for (old, new) in started {
        let table = schema.table(new);
        let mut found = Vec::new();
        for (key, values) in crate::migrations::audience_database::read_table(database, table)? {
            let Audience::Circle(circle) = view.audience_of(table, &values)? else {
                continue;
            };
            if let Some(deletion) = deleted.get(&circle) {
                found.push((circle, *deletion, key, values));
            }
        }
        if found.is_empty() {
            continue;
        }
        let columns = audience_columns(schema, new)?;
        // The columns' names before the run. One that the run added has none.
        let before: Option<Vec<&String>> = columns
            .iter()
            .map(|column| {
                names
                    .columns
                    .iter()
                    .find(|((table, _), name)| table == old && *name == column)
                    .map(|((_, column), _)| column)
            })
            .collect();
        let held = match before {
            Some(before) => before_run.before_run(old, &before)?,
            None => BTreeMap::new(),
        };
        for (circle, deletion, key, values) in found {
            let now: Vec<_> = columns.iter().map(|column| &values[column]).collect();
            if !held.get(&key).is_some_and(|before| before.iter().eq(now)) {
                return Err(DbError::DeletedCircle(circle));
            }
            let row = RowId { table: table.name.clone(), key, audience: Audience::Circle(circle) };
            let values = table
                .synced_columns()
                .map(|column| (column.name.clone(), values[&column.name].clone()))
                .collect();
            taken.push(TakenOut { row, deletion, values });
        }
    }
    // Every row is read before any goes, since a foreign key's action can
    // take out another of them with its parent.
    applying(database, |database| {
        for taken in &taken {
            let table = schema.table(&taken.row.table);
            let statement = format!(
                "DELETE FROM main.{} WHERE {}",
                identifier(&table.name),
                key_predicate(table)
            );
            let parameters = key_parameters(&taken.row.key)?;
            change_app_rows(database, || {
                Ok(database.execute(&statement, params_from_iter(&parameters))?)
            })?;
        }
        Ok::<_, DbError>(())
    })?;
    Ok(taken)
}

/// Do to `scratch`, a run of the check of what the migrations read, what
/// taking out `taken` did to the store: the foreign keys of the rows that
/// reference them act. The run held none of these rows while the migrations
/// ran, so each goes in as the store has it after them, and every one goes out
/// again. The caller drops the app's triggers around this, which fired on no
/// row that coven took out.
pub fn take_out_of_check(
    scratch: &StoreSql,
    schema: &WriteSchema,
    taken: &[TakenOut],
) -> Result<(), DbError> {
    for taken in taken {
        let table = schema.table(&taken.row.table);
        let columns =
            taken.values.keys().map(|column| identifier(column)).collect::<Vec<_>>().join(",");
        scratch.execute(
            &format!(
                "INSERT INTO main.{}({columns}) VALUES({})",
                identifier(&table.name),
                vec!["?"; taken.values.len()].join(",")
            ),
            params_from_iter(taken.values.values().map(sql_value)),
        )?;
    }
    for taken in taken {
        let table = schema.table(&taken.row.table);
        scratch.execute(
            &format!("DELETE FROM main.{} WHERE {}", identifier(&table.name), key_predicate(table)),
            params_from_iter(&key_parameters(&taken.row.key)?),
        )?;
    }
    Ok(())
}

/// The columns of the synced table `name` that decide a row's audience.
fn audience_columns(schema: &WriteSchema, name: &str) -> Result<Vec<String>, DbError> {
    let table = schema.table(name);
    let declaration = schema
        .declarations
        .iter()
        .find(|declaration| declaration.name == table.name)
        .ok_or(DbError::Invariant { what: "a table that starts to sync is declared" })?;
    let columns: Vec<&String> = match &declaration.audience {
        AudienceSource::Store => Vec::new(),
        AudienceSource::Column(column) => vec![column],
        AudienceSource::ForeignKey(reference) => {
            table.audience_key(reference).columns.iter().collect()
        }
        AudienceSource::Both { .. } => {
            return Err(DbError::Invariant { what: "a checked declaration has one audience" })
        }
    };
    Ok(columns.into_iter().map(|column| column_name(table, column).to_owned()).collect())
}

/// Keep each row of `taken` as a frozen lost value naming its circle's
/// deletion, its values set by the migration write `migration`, which takes
/// it out.
pub fn freeze(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    store: &MergeStore<'_>,
    taken: &[TakenOut],
    migration: WriteId,
) -> Result<(), DbError> {
    for taken in taken {
        let generation = store.generation(&taken.row)?;
        let generation = if coven_merge::generation_present(generation) {
            generation
        } else {
            generation.checked_add(1).expect("generation exhausted")
        };
        let cells = taken
            .values
            .iter()
            .map(|(column, value)| {
                let value = ColumnValue { value: value.clone(), parents: BTreeMap::new() };
                (column.clone(), Cell { write: migration, value })
            })
            .collect();
        let loss = Loss {
            row: taken.row.clone(),
            generation,
            frozen: false,
            values: LossValues::Row(cells),
            cause: LossCause::Rules([Rule::DeletedCircle(taken.deletion)].into()),
        }
        .freeze();
        crate::migrations::migration_hidden::keep(database, call, schema, migration, &loss)?;
    }
    Ok(())
}
