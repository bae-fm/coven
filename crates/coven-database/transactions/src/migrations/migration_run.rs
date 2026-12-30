//! One atomic migration run and its single local write in the newest schema.

use crate::migrations::migration_capture::MigrationCapture;
use crate::{Migration, MigrationContext, MigrationOutcome};
use coven_database_base::migration_names::{MigrationEffects, MigrationMatch, MigrationNames};
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::AppView;
use coven_database_base::{DbError, MigrationChange, SyncedTable};
use coven_database_domains::history::own_states::QueueRead;
use coven_format::write::WriteDisposition;
use coven_foundation::id_source::DeviceId;
use std::collections::BTreeSet;
use std::time::SystemTime;

/// What one run changed: each step's outcome, for a breaking batch its
/// empty migration marker, and the schema it reached, with the declared file
/// columns read as references.
pub struct MigrationRun {
    pub(crate) outcomes: Vec<MigrationOutcome>,
    pub(crate) marker: Option<coven_merge::WriteId>,
    pub(crate) schema: Schema,
}

/// The device and wall clock authoring a migration's local write, and
/// where the installation's state comes from.
#[derive(Clone)]
pub struct MigrationOrigin(pub DeviceId, pub SystemTime, pub Installation);

/// Where an installation's state comes from, which decides whether its
/// breaking migrations make a migration write (§18.4).
#[derive(Clone, PartialEq, Eq)]
pub enum Installation {
    /// Its own: the store's creator, or a device whose store has loaded.
    Own,
    /// The store it loads from storage next, for a join, restore or reset,
    /// or a joined store whose first load has not registered its device:
    /// the device isn't registered yet, and the load replaces its state.
    Loading,
    /// A rebuild's store (§18.3): it makes the migration write the header
    /// gives, which the device's real database queued for the rebuild, and
    /// queues only its marker in the rebuild's store.
    Rebuilding(coven_format::write::WriteHeader),
}

/// One migration of a run, with what it needs to publish.
pub struct MigrationStep<'a> {
    migration: &'a Migration,
    before: Schema,
    effects: MigrationEffects,
    changed: BTreeSet<String>,
}

/// Run the migrations past `current` up to `supported`.
pub fn run<'a>(
    database: &StoreSql,
    call: &StoreCall<'_>,
    tables: &[SyncedTable],
    migrations: &'a [Migration],
    current: u32,
    supported: u32,
    origin: MigrationOrigin,
    at: &mut &'a Migration,
    progress: &mut coven_foundation::progress::ProgressReport<coven_database_base::OpenStep>,
) -> Result<MigrationRun, DbError> {
    // Each version's file references: the registered ones, carried through
    // each step's renames, then the final declarations (§18.1).
    if let Installation::Rebuilding(header) = &origin.2 {
        let breaking = migrations
            .iter()
            .filter(|m| {
                m.version > current
                    && matches!(m.kind, crate::migrations::migration::MigrationKind::Breaking(_))
            })
            .map(|m| m.version)
            .max();
        check_rebuild_header(database, origin.0, breaking, supported, header)?;
    }
    let mut files = coven_database_base::file_table::registered_columns(database)?;
    let mut before = Schema::read(database, &files)?;
    let rules =
        coven_database_domains::history::published::rules_before_migrating(database, &before)?;
    let mut capture = MigrationCapture::new(database, call, tables)?;
    // Changing an existing table's write permission or file references is
    // breaking (§18.1): the raise captures the state before any statement
    // runs.
    let declared = coven_database_base::row_queries::permission_changed(database, &before, tables)?
        .is_some()
        || coven_database_base::file_table::changed(database, &before, tables)?.is_some();
    if declared {
        capture.capture_now(&before)?;
    }
    let mut breaking = declared;
    let mut steps = Vec::new();
    // The schema as SQLite lists it after the last step: each step reads it
    // once, and the run's checks read that one listing.
    let mut listed = None;
    for (ran, migration) in migrations.iter().filter(|m| m.version > current).enumerate() {
        *at = migration;
        if matches!(migration.kind, crate::migrations::migration::MigrationKind::Breaking(_)) {
            check_starts_from(database, migration, current)?;
        }
        let context = MigrationContext::new(database, before, capture);
        database.migrating(|| migration.apply(&context))?;
        let step_listed = Schema::listed(database)?;
        let after = step_listed.clone().with_files(&files);
        let (effects, step_before, step_capture) = context.finish(&after);
        capture = step_capture;
        let changed = capture.take_targets();
        files = coven_database_base::file_table::renamed(&files, &effects.names);
        let after = step_listed.clone().with_files(&files);
        listed = Some(step_listed);
        coven_database_base::source_names::record(
            database,
            migration.version - 1,
            migration.version,
            &after,
            &effects.names,
        )?;
        let synced = capture.synced().clone();
        breaking |= changed.iter().any(|t| synced.contains(t))
            || effects.dropped.iter().any(|t| synced.contains(t))
            || step_before.change_to(&after, &synced) == MigrationChange::Breaking;
        if !breaking {
            capture.discard()?;
        }
        steps.push(MigrationStep { migration, before: step_before, effects, changed });
        before = after;
        progress.done(ran as u64 + 1);
    }
    // Nothing after the last step's statements changes the main schema.
    let before = listed
        .expect("a run has a pending migration")
        .with_files(&coven_database_base::file_table::declared(tables));
    before.validate(tables)?;
    coven_database_base::schema::validate_local_keys(database, &before, tables)?;
    let final_schema = before;
    let mut synced: BTreeSet<_> = tables.iter().map(|t| t.name.to_ascii_lowercase()).collect();
    let mut outcomes = Vec::new();
    let mut after = &final_schema;
    synced.extend(capture.synced().iter().cloned());
    for step in steps.iter().rev() {
        synced.extend(
            step.effects
                .names
                .tables
                .iter()
                .filter(|(_, new)| synced.contains(&new.to_ascii_lowercase()))
                .map(|(old, _)| old.to_ascii_lowercase())
                .collect::<Vec<_>>(),
        );
        let change = if step.effects.dropped.iter().any(|t| synced.contains(t))
            || step.changed.iter().any(|name| synced.contains(name))
        {
            MigrationChange::Breaking
        } else {
            step.before.change_to(after, &synced)
        };
        outcomes.push(MigrationOutcome {
            version: step.migration.version,
            name: step.migration.name,
            change,
        });
        after = &step.before;
    }
    outcomes.reverse();
    if declared {
        outcomes[0].change = MigrationChange::Breaking;
    }
    // Classification needs the final declarations and every rename in the run.
    // Refuse the first mismatch before retaining conversions or publishing a marker.
    for (step, outcome) in steps.iter().zip(&outcomes) {
        *at = step.migration;
        step.migration.check_kind(outcome.change == MigrationChange::Breaking)?;
    }
    database.batch(&format!("PRAGMA user_version = {}", supported as i32))?;
    for (index, step) in steps.iter().enumerate() {
        if outcomes[index].change == MigrationChange::Breaking {
            *at = step.migration;
            let after = match steps.get(index + 1) {
                Some(next) => &next.before,
                None => &final_schema,
            };
            crate::migrations::migration_receive::retain(
                database,
                step.migration.version,
                &step.before,
                after,
                &step.effects.names,
            )?;
        }
    }
    let MigrationOrigin(device, now, installation) = origin;
    // A joined store opened again before its first load has applied this
    // device's registration is as unregistered as the installation that
    // published it.
    let installation = if matches!(installation, Installation::Own)
        && coven_database_domains::store::store_state_tables::awaiting_registration(
            database, device,
        )? {
        Installation::Loading
    } else {
        installation
    };
    let author = (device, now);
    *at = steps.last().expect("pending migrations").migration;
    let mut marker = None;
    if let Some(first) = outcomes.iter().position(|o| o.change == MigrationChange::Breaking) {
        let mut names = MigrationNames::through(
            &steps[0].before,
            &final_schema,
            steps.iter().flat_map(|s| s.effects.statements.iter().map(String::as_str)),
        )?;
        let mut baseline_names = MigrationNames::through(
            &steps[first].before,
            &final_schema,
            steps[first..].iter().flat_map(|s| s.effects.statements.iter().map(String::as_str)),
        )?;
        // Every synced table keeps its rows' merge state through the run:
        // the app's, and coven's own files table, which no migration changes.
        let synced = coven_database_base::file_table::synced(tables);
        for names in [&mut names, &mut baseline_names] {
            names.tables.retain(|_, new| synced.iter().any(|t| t.name.eq_ignore_ascii_case(new)));
            names.columns.retain(|(table, _), _| names.tables.contains_key(table));
        }
        coven_database_base::source_names::record(
            database,
            current,
            supported,
            &final_schema,
            &names,
        )?;
        // A write made before the device is registered is one no device, its
        // own included, can accept, and the store this installation loads
        // replaces what the migration changed.
        let given = match installation {
            Installation::Own => Some(None),
            Installation::Rebuilding(header) => Some(Some(header)),
            Installation::Loading => None,
        };
        if let Some(given) = given {
            // The synced tables of the run's start that none of `names` comes
            // from are the ones it drops.
            let dropped =
                rules.keys().filter(|t| !names.tables.contains_key(*t)).cloned().collect();
            let removed = coven_database_domains::history::published::removal_losses_of_dropped(
                database,
                call,
                &steps[0].before,
                rules,
                &dropped,
                capture.kept(),
            )?;
            marker = Some(finish(
                database,
                call,
                tables,
                &steps[0].before,
                &names,
                &steps[first].before,
                &baseline_names,
                capture.into_snapshot().expect("breaking statement captured its before state"),
                &removed,
                author,
                given,
                current,
            )?);
        }
    }
    if marker.is_none() && !steps.is_empty() {
        // Added columns can change generated values and removal predicates.
        let schema = coven_database_base::write_schema::WriteSchema::of(
            database,
            call,
            tables.to_vec(),
            final_schema.clone(),
        )?;
        let changed = steps[0].before.changed_tables(&final_schema);
        let refresh: BTreeSet<String> = schema
            .declarations
            .iter()
            .filter(|declaration| changed.contains(&declaration.name.to_ascii_lowercase()))
            .map(|declaration| declaration.name.clone())
            .collect();
        if !refresh.is_empty() {
            coven_database_base::write_schema::with_evaluators(database, &schema, || {
                crate::migrations::migration_state::refresh(database, call, &schema, &refresh)
            })?;
        }
    }
    // A file a dropped column or table referenced last waits for this
    // device's next write of its own to delete its record (§17.2).
    coven_database_domains::merge::file_protection::await_own_write(
        database,
        coven_database_domains::merge::file_protection::migrate(database, call, tables)?,
    )?;
    Ok(MigrationRun { outcomes, marker, schema: final_schema })
}

/// Refuse, before any statement runs, a rebuild's migration write header that
/// is not this device's next write in the rebuild's store, a migration at a
/// version the run reaches (its newest breaking migration's, or a later one
/// the device's app has since reached by additions), read through the slot the
/// store has applied: the merge counts a write's changes only over what it read
/// (§18.3).
pub fn check_rebuild_header(
    database: &StoreSql,
    device: DeviceId,
    breaking: Option<u32>,
    supported: u32,
    header: &coven_format::write::WriteHeader,
) -> Result<(), DbError> {
    let refuse = |reason| Err(DbError::RebuildHeader { reason });
    if header.disposition != WriteDisposition::Migration {
        return refuse("it is not a migration write");
    }
    let Some(breaking) = breaking else {
        return refuse("the run has no breaking migration");
    };
    if header.schema_version < breaking || header.schema_version > supported {
        return refuse(
            "it is not at a version the run reaches after its newest breaking migration",
        );
    }
    if header.position.device != device {
        return refuse("it is another device's write");
    }
    if coven_database_base::write_metadata::newest_number(database, device)?
        .is_some_and(|newest| header.position.number <= newest)
    {
        return refuse("it is not newer than this device's writes in the store");
    }
    if header.read_through != coven_database_base::sequence::applied(database)? {
        return refuse("it did not read through the slot the store has applied");
    }
    if coven_database_base::write_encoding::latest_timestamp(database)?
        .is_some_and(|latest| header.timestamp <= latest)
    {
        return refuse("it is not newer than every write the store holds");
    }
    Ok(())
}

/// A breaking migration's `starts_from` against the schema the run has reached
/// before its statements, by the rules the final declarations meet, and, for the
/// first pending migration, against what this device registered (§18.3).
pub fn check_starts_from(
    database: &StoreSql,
    migration: &Migration,
    current: u32,
) -> Result<(), DbError> {
    let starts = &migration.starts_from;
    let schema = Schema::read(database, &coven_database_base::file_table::declared(starts))?;
    schema.validate(starts)?;
    coven_database_base::schema::validate_local_keys(database, &schema, starts)?;
    if migration.version == current + 1 {
        if let Some(table) =
            coven_database_base::row_queries::permission_changed(database, &schema, starts)?
        {
            return Err(DbError::Schema(
                coven_database_base::SchemaError::WritePermissionChanged { table },
            ));
        }
        if let Some(table) = coven_database_base::file_table::changed(database, &schema, starts)? {
            return Err(DbError::Schema(coven_database_base::SchemaError::FileColumnsChanged {
                table,
            }));
        }
    }
    Ok(())
}

/// Publish what the run's migrations changed since version `started`.
pub fn finish(
    database: &StoreSql,
    call: &StoreCall<'_>,
    tables: &[SyncedTable],
    initial_schema: &Schema,
    names: &MigrationMatch,
    baseline_schema: &Schema,
    baseline_names: &MigrationMatch,
    mut snapshot: coven_database_base::migration_snapshot::MigrationSnapshot<'_>,
    removed: &[coven_format::loss::Loss],
    (device, now): (DeviceId, SystemTime),
    given: Option<coven_format::write::WriteHeader>,
    started: u32,
) -> Result<coven_merge::WriteId, DbError> {
    let schema =
        coven_database_base::write_schema::WriteSchema::read(database, call, tables.to_vec())?;
    coven_database_base::write_schema::with_evaluators(database, &schema, || {
        database.batch("CREATE TEMP TABLE _coven_migration_frozen(audience TEXT NOT NULL,record BLOB NOT NULL)")?;
        crate::migrations::dropped_sources::begin(database)?;
        let counted_frozen =
            crate::migrations::published_migration::carry(database, names, &schema, removed)?;
        let hidden = crate::migrations::migration_hidden::Hidden::before(
            database,
            call,
            initial_schema,
            names,
        )?;
        let refresh = crate::migrations::migration_state::carry(
            database,
            call,
            initial_schema,
            names,
            &schema,
        )?;
        crate::migrations::migration_files::carry(database, names)?;
        coven_database_base::row_queries::register_schema(database, &schema.schema, tables)?;
        snapshot.rename(baseline_names)?;
        let before = AppView::migration_before(database, &schema, &snapshot);
        let visible = AppView::after(database, &schema);
        let reference_columns = baseline_names.reference_columns(baseline_schema, &schema.schema);
        let mut changed = snapshot.differences(&schema, &reference_columns)?;
        for key in changed.keys() {
            if before.row(key)?.is_none() {
                if let Some(row) = visible.row(key)? {
                    coven_database_base::write_capture::validate_key(
                        &schema,
                        schema.table(&key.0),
                        &row.values,
                    )?;
                }
            }
        }
        let store =
            coven_database_domains::merge::merge_store::MergeStore::new(database, call, &before);
        crate::migrations::migration_references::changes(
            database,
            &schema,
            &before,
            &visible,
            &store,
            &mut changed,
        )?;
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(database)?;
        let mut changes = crate::local::write_record::changes(
            database,
            call,
            &schema,
            &before,
            &visible,
            &store,
            &changed,
            &crate::local::file_write::Copied::new(),
        )?;
        // No device can show a row of a deleted circle, and taking it out
        // quietly would hide the app's mistake, so it fails the open (§18.4).
        // Its rows never reach `store_state_tables::check_membership`, since its
        // parts are cleared before it is queued, so this is their check.
        if let Some(circle) = changes.keys().find_map(|row| match row.audience {
            coven_merge::Audience::Circle(circle) if deleted.contains_key(&circle) => Some(circle),
            _ => None,
        }) {
            return Err(DbError::DeletedCircle(circle));
        }
        // Rows removal rules hide independently become ordinary deletes at
        // their generations (§18.7).
        let selected = hidden.select();
        let mut deletes = Vec::new();
        for row in &selected {
            if let Some(change) = hidden.delete(&store, row)? {
                deletes.push(row.clone());
                changes.insert(row.clone(), change);
            }
        }
        let rebuilding = given.is_some();
        let mut record = match given {
            Some(header) => crate::local::write_record::changed_under(header, changes),
            None => crate::local::write_record::changed(database, call, device, now, changes)?,
        };
        for row in &deletes {
            hidden.freeze(
                &schema,
                &store,
                row,
                record.header.position,
                record.header.schema_version,
            )?;
        }
        // The rows' stored removals are from the rules before the migration, so
        // the new rules judge each one again with the rows below it.
        let judged = record.parts.iter().flat_map(|part| &part.rows).map(|c| c.row.clone());
        coven_database_domains::apply::write_apply::WriteApply::new(
            database, call, &schema, &store, &before, &visible, &deleted,
        )
        .apply(Some(&record), judged.collect())?;
        record.header.disposition = WriteDisposition::Migration;
        coven_database_domains::history::shared_reads::note(database, &record.header)?;
        // Migration row changes belong to the published snapshot, but remain
        // original source evidence for writes authored after the migration.
        let form = coven_database_domains::history::write_sources::KeptForm::new(
            &schema,
            record.header.schema_version,
        );
        for part in &record.parts {
            coven_database_domains::store::ownership::offer_part(
                database,
                call,
                &record.header,
                part,
            )?;
            let frames = coven_database_domains::history::write_sources::encode_records(
                &record.header,
                part,
            )?;
            for (row, bytes) in part.records().zip(&frames) {
                coven_database_domains::history::write_sources::validate(
                    database,
                    call,
                    &record.header,
                    row,
                )?;
                coven_database_domains::history::write_sources::retain_authored(
                    database,
                    call,
                    &form,
                    &record.header,
                    row,
                )?;
                coven_database_base::migration_records::retain_record(
                    database,
                    &record.header,
                    row,
                    bytes,
                )?;
                coven_database_domains::history::write_sources::admit(
                    database,
                    call,
                    &record.header,
                    row.row(),
                    &coven_format::snapshot_rows::ChangeVerdict::Applied,
                )?;
            }
        }
        record.parts.clear();
        crate::local::queue_write::queue(database, call, &schema, &record, Default::default())?;
        crate::migrations::migration_state::refresh(database, call, &schema, &refresh)?;
        // `raise_capture::require` moves the breaking version after this.
        let marker = record.header.position;
        let read = (!rebuilding)
            .then(|| {
                Ok::<_, DbError>(QueueRead {
                    through: marker.number - 1,
                    version: coven_database_base::write_schema::breaking_version(database)?,
                })
            })
            .transpose()?;
        crate::migrations::captured_changes::capture(database, marker, read)?;
        crate::migrations::dropped_sources::finish(database, call, &schema, names, started)?;
        coven_database_base::migration_records::keep_frozen(database, record.header.position)?;
        // What this run froze of the kept state, over the counted prefix:
        // the migration write's own freezes, over the whole prefix, replace
        // them wherever its losses are put (§18.5).
        for loss in &counted_frozen {
            coven_database_base::migration_records::keep_counted_loss(
                database,
                record.header.position,
                loss,
            )?;
        }
        database.batch("DROP TABLE temp._coven_migration_frozen")?;
        snapshot.drop()?;
        Ok(record.header.position)
    })
}

#[cfg(test)]
#[path = "migration_run_tests.rs"]
mod tests;
