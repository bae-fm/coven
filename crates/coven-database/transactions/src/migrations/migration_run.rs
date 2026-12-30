//! One atomic migration run and its single local write in the newest schema.

use crate::migrations::migration::MigrationKind;
use crate::migrations::migration_capture::MigrationCapture;
use crate::migrations::migration_declarations;
use crate::{Migration, MigrationContext, MigrationOutcome};
use coven_database_base::migration_names::{MigrationEffects, MigrationMatch, MigrationNames};
use coven_database_base::schema::{ListedSchema, Schema};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::AppView;
use coven_database_base::{DbError, MigrationChange, SyncedTable};
use coven_database_domains::history::own_states::QueueRead;
use coven_format::write::WriteDisposition;
use coven_foundation::id_source::DeviceId;
use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;

/// What one run changed: each step's outcome, for a breaking batch its
/// empty migration marker, and the schema it reached, with the declared file
/// columns read as references.
pub struct MigrationRun {
    pub(crate) outcomes: Vec<MigrationOutcome>,
    pub(crate) marker: Option<coven_merge::WriteId>,
    /// Why a breaking batch made no migration write on the store's own
    /// installation, whose synced rows then come out once the run is checked.
    pub(crate) unwritten: Option<Unwritten>,
    pub(crate) schema: Schema,
    /// The tables of that schema, as SQLite listed them.
    pub(crate) listed: std::sync::Arc<sqlive::MainTables>,
    /// The tables that sync after the run and that the last open didn't
    /// declare, each by its name before the run and after it.
    pub(crate) started: BTreeMap<String, String>,
    /// The rows of those tables that coven took out because their circle is
    /// deleted, by their tables' names after the run.
    pub(crate) taken_out: Vec<crate::migrations::migration_deleted_circles::TakenOut>,
}

/// An installation that isn't registered, whose breaking batch makes no
/// migration write.
#[derive(Clone, Copy)]
pub(crate) enum Unwritten {
    /// It has applied slots: what it holds below the new version waits for its
    /// rebuild (§18.3).
    Waits,
    /// It has applied none, so no merge record names a synced row (§18.4).
    NothingApplied,
}

/// The device and wall clock authoring a migration's local write, and
/// where the installation's state comes from.
#[derive(Clone)]
pub struct MigrationOrigin(pub DeviceId, pub SystemTime, pub Installation);

/// Where an installation's state comes from. With whether its device is
/// registered and has applied slots, it decides what a breaking migration
/// does besides changing the rows (§18.3, §18.4).
#[derive(Clone, PartialEq, Eq)]
pub enum Installation {
    /// Its own: the store's creator, or a device whose store has loaded.
    Own,
    /// The store it loads from storage, for a join, restore or reset.
    Loading,
    /// A rebuild's store (§18.3), which makes the given migration write.
    Rebuilding(RebuildWrite),
}

/// The migration write that a run in a rebuild's store makes (§18.3).
#[derive(Clone, PartialEq, Eq)]
pub enum RebuildWrite {
    /// The write with the header of this device's marker, which its real
    /// database queued. The rebuild's store queues only the marker.
    Marker(coven_format::write::WriteHeader),
    /// The write that takes the store's rows alone to the version of a circle
    /// ahead of them, where no marker of this device did. Its device id is new and
    /// no device has it. The rebuild's store keeps it as landed in the last slot
    /// before the marker's, until it exports the circle.
    OfNoDevice(coven_format::write::WriteHeader),
}

impl RebuildWrite {
    fn header(&self) -> &coven_format::write::WriteHeader {
        match self {
            Self::Marker(header) | Self::OfNoDevice(header) => header,
        }
    }
}

/// What a breaking run does with what it changed.
enum Published {
    /// Puts it in a new migration write.
    Written,
    /// Puts it in this migration write, as a rebuild does.
    Under(RebuildWrite),
    /// Makes no write: each audience that the installation has a row of waits
    /// for its rebuild (§18.3). The stored records follow the run all the
    /// same, so that they name the tables and columns the app has now while
    /// the run is checked; [`clear_synced_rows`] then takes the rows out.
    Waits,
}

/// One migration of a run, with what it needs to publish.
pub struct MigrationStep<'a> {
    migration: &'a Migration,
    before: Schema,
    effects: MigrationEffects,
}

/// Run the migrations past `current` up to `supported` over the schema
/// `listed`, as the database holds it before them.
pub fn run<'a>(
    database: &StoreSql,
    call: &StoreCall<'_>,
    tables: &[SyncedTable],
    migrations: &'a [Migration],
    current: u32,
    supported: u32,
    origin: MigrationOrigin,
    mut listed: ListedSchema,
    before_run: Option<&crate::migrations::audience_database::AudienceDatabase>,
    at: &mut &'a Migration,
    progress: &mut coven_foundation::progress::ProgressReport<coven_database_base::OpenStep>,
) -> Result<MigrationRun, DbError> {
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
    let breaking = migrations
        .iter()
        .filter(|m| m.version > current && matches!(m.kind, MigrationKind::Breaking(_)))
        .map(|m| m.version)
        .max();
    match &installation {
        Installation::Rebuilding(write) => {
            check_rebuild_header(database, device, breaking, supported, write)?
        }
        Installation::Own if breaking.is_some() => {
            coven_database_domains::history::own_states::see_queue(database, call, device)?
        }
        Installation::Own | Installation::Loading => (),
    }
    // What this database keeps of the synced state is under the schema with
    // the file references it registered.
    let initial =
        listed.with_files(&coven_database_base::file_table::registered_columns(database)?);
    let rules =
        coven_database_domains::history::published::rules_before_migrating(database, &initial)?;
    let mut capture = MigrationCapture::new(database, call)?;
    // Each version's synced tables and file references are the migrations'
    // own (§18.1): a migration's kind, and the schemas kept of it, never
    // depend on what this device recorded.
    let declared = |version| migration_declarations::at(migrations, tables, version);
    let mut before =
        listed.with_files(&coven_database_base::file_table::declared(declared(current)));
    // Before any statement: which of the tables that the last open didn't
    // declare have rows, none of which has a merge record.
    let filled = filled_undeclared(database, &initial)?;
    // Each table that a step stops syncing, by the step's version and its name
    // there.
    let mut stops = Vec::new();
    let mut outcomes = Vec::new();
    let mut steps = Vec::new();
    for (ran, migration) in migrations.iter().filter(|m| m.version > current).enumerate() {
        *at = migration;
        let declared_before = declared(migration.version - 1);
        let declared_after = declared(migration.version);
        if matches!(migration.kind, MigrationKind::Breaking(_)) {
            check_starts_from(database, &listed, migration, current)?;
            // Before its statements, which it may have none of when it
            // changes a declaration.
            capture.capture(&before)?;
        } else if ran == 0 {
            check_recorded(database, &before, declared_before, migration)?;
        }
        let context = MigrationContext::new(database, before, capture);
        database.migrating(|| migration.apply(&context))?;
        // The one reading of the schema that this step's statements left.
        listed = ListedSchema::read(database)?;
        let (effects, step_before, step_capture) = context.finish(listed.unreferenced());
        capture = step_capture;
        let changed = capture.take_targets();
        if ran == 0 && matches!(migration.kind, MigrationKind::Breaking(_)) {
            check_omitted(database, &migration.starts_from, declared_after, &effects.names)?;
        }
        let after = listed.with_files(&coven_database_base::file_table::declared(declared_after));
        coven_database_base::source_names::record(
            database,
            migration.version - 1,
            migration.version,
            &after,
            &effects.names,
        )?;
        if matches!(migration.kind, MigrationKind::Breaking(_)) {
            for (old, new) in &effects.names.tables {
                if declares(declared_before, old) && !declares(declared_after, new) {
                    coven_database_base::source_names::record_stop(
                        database,
                        migration.version,
                        new,
                    )?;
                    coven_database_domains::merge::loss_record::stopped(
                        database,
                        migration.version,
                        new,
                    )?;
                    stops.push((migration.version, new.clone()));
                }
            }
        }
        let synced =
            migration_declarations::synced(declared_before, declared_after, &effects.names);
        let change = if effects.dropped.iter().any(|t| synced.contains(t))
            || changed.iter().any(|t| synced.contains(t))
            || migration_declarations::changed(
                &step_before,
                declared_before,
                &after,
                declared_after,
                &effects.names,
            ) {
            MigrationChange::Breaking
        } else {
            step_before.change_to(&after, &synced)
        };
        outcomes.push(MigrationOutcome {
            version: migration.version,
            name: migration.name,
            change,
        });
        steps.push(MigrationStep { migration, before: step_before, effects });
        before = after;
        progress.done(ran as u64 + 1);
    }
    // Nothing after the last step's statements changes the main schema, so
    // the last reading serves the rest of the open.
    let final_schema = listed.with_files(&coven_database_base::file_table::declared(tables));
    final_schema.validate(tables)?;
    coven_database_base::schema::validate_local_keys(
        database,
        &listed.tables,
        &final_schema,
        tables,
    )?;
    // Only now are the run's renames known. The check comes before the kinds':
    // an addition that writes rows of a newly declared table would fail there
    // without naming what is wrong.
    let renames = MigrationNames::through(
        &initial,
        &final_schema,
        steps.iter().flat_map(|s| s.effects.statements.iter().map(String::as_str)),
    )?;
    let switches = |table: &str, syncs| {
        migration_declarations::switches(
            migrations,
            tables,
            steps.iter().map(|step| (step.migration, &step.effects.names)),
            table,
            syncs,
        )
    };
    sync_stops(
        database,
        tables,
        |table| {
            steps.iter().try_fold(table.to_owned(), |name, step| {
                let kept = step.effects.names.tables.iter();
                kept.into_iter()
                    .find(|(old, _)| old.eq_ignore_ascii_case(&name))
                    .map(|(_, new)| new.clone())
            })
        },
        |table| switches(table, false),
    )?;
    let started = sync_starts(
        database,
        tables,
        |table| migration_declarations::origin(steps.iter().map(|step| &step.effects.names), table),
        |table| {
            let renamed = renames.tables.iter().find(|(_, new)| new.eq_ignore_ascii_case(table));
            renamed.map(|(old, _)| old.clone())
        },
        |table| switches(table, true),
        |table| Ok(filled.contains(&table.to_ascii_lowercase())),
        |table| migration_declarations::still_stopped(database, migrations, tables, current, table),
    )?;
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
    let author = (device, now);
    *at = steps.last().expect("pending migrations").migration;
    let mut marker = None;
    let mut unwritten = None;
    let mut taken_out = Vec::new();
    if let Some(first) = outcomes.iter().position(|o| o.change == MigrationChange::Breaking) {
        let mut names = renames;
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
        // The changes made before a stop are left out, also of a table that
        // the run syncs again. So the run forgets the records of such a table
        // that the last open declared, as the run that stops it does, and the
        // migration write states each of its rows, as for a table that starts
        // to sync (§18.4). A table in `started` has no record, and keeps its
        // names, which find its rows as they were before the run.
        for (version, name) in &stops {
            let Some(again) =
                coven_database_base::source_names::table(database, *version, name, supported)?
            else {
                continue;
            };
            if started.values().any(|name| name.eq_ignore_ascii_case(&again)) {
                continue;
            }
            for names in [&mut names, &mut baseline_names] {
                names.tables.retain(|_, new| !new.eq_ignore_ascii_case(&again));
                names.columns.retain(|(table, _), _| names.tables.contains_key(table));
            }
        }
        // A write made before the device is registered is one no device, its
        // own included, can accept, so such an installation makes none, and
        // takes its synced rows out once the run is checked
        // (`clear_synced_rows`). The load, the slots from the first or, for an
        // installation that has a store, the rebuild then brings the store's.
        let state = coven_database_domains::store::store_state_tables::read(database)?;
        let registered = state.devices.contains_key(&device);
        let published = match installation {
            Installation::Rebuilding(write) => Some(Published::Under(write)),
            Installation::Own | Installation::Loading if registered => Some(Published::Written),
            Installation::Own | Installation::Loading if state.store.is_some() => {
                Some(Published::Waits)
            }
            // The creator before its store exists, whose marker raises it.
            Installation::Own
                if !coven_database_domains::store::store_state_tables::awaiting_registration(
                    database, device,
                )? =>
            {
                Some(Published::Written)
            }
            Installation::Own | Installation::Loading => None,
        };
        unwritten = match published {
            Some(Published::Waits) => Some(Unwritten::Waits),
            None => Some(Unwritten::NothingApplied),
            Some(Published::Written | Published::Under(_)) => None,
        };
        if let Some(published) = published {
            // The synced tables of the run's start that none of `names` comes
            // from are the ones it drops.
            let dropped =
                rules.keys().filter(|t| !names.tables.contains_key(*t)).cloned().collect();
            let removed = coven_database_domains::history::published::removal_losses_of_dropped(
                database,
                call,
                &initial,
                rules,
                &dropped,
                capture.kept(),
            )?;
            (marker, taken_out) = finish(
                database,
                call,
                tables,
                current,
                &initial,
                &names,
                &final_schema,
                &steps[first].before,
                &baseline_names,
                capture.into_snapshot().expect("a breaking migration captured its before state"),
                &removed,
                &started,
                before_run,
                author,
                published,
            )?;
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
        let changed = initial.changed_tables(&final_schema);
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
    // A file a dropped column or table referenced last waits for a write of
    // this device to delete its record, once the record's audience takes one
    // (§17.2).
    coven_database_domains::merge::file_protection::list_unreferenced(
        database,
        coven_database_domains::merge::file_protection::migrate(
            database,
            call,
            tables,
            &final_schema,
        )?,
    )?;
    Ok(MigrationRun {
        outcomes,
        marker,
        unwritten,
        schema: final_schema,
        listed: listed.tables,
        started,
        taken_out,
    })
}

/// Refuse, before any statement runs, a rebuild's migration write header that
/// is not this device's next write in the rebuild's store, a migration at a
/// version the run reaches: its newest breaking migration's, or a later one
/// the device's app has since reached by additions (§18.3). The store holds the
/// writes before the marker's place, so the header may have read less, and be
/// older than some of them.
pub fn check_rebuild_header(
    database: &StoreSql,
    device: DeviceId,
    breaking: Option<u32>,
    supported: u32,
    write: &RebuildWrite,
) -> Result<(), DbError> {
    let header = write.header();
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
    if matches!(write, RebuildWrite::Marker(_)) {
        if header.position.device != device {
            return refuse("it is another device's write");
        }
        if coven_database_base::write_metadata::newest_number(database, device)?
            .is_some_and(|newest| header.position.number <= newest)
        {
            return refuse("it is not newer than this device's writes in the store");
        }
    }
    if header.read_through > coven_database_base::sequence::applied(database)? {
        return refuse("it had read slots that the store has not applied");
    }
    Ok(())
}

/// A breaking migration's `starts_from` against the schema `listed`, which the
/// run has reached before its statements, by the rules the final declarations
/// meet, and, for the
/// first pending migration, against what this device's last open declared: each
/// table it declared that `starts_from` names, declared as it was (§18.3, Lean
/// `admits`).
pub fn check_starts_from(
    database: &StoreSql,
    listed: &ListedSchema,
    migration: &Migration,
    current: u32,
) -> Result<(), DbError> {
    let starts = &migration.starts_from;
    let schema = listed.with_files(&coven_database_base::file_table::declared(starts));
    schema.validate(starts)?;
    coven_database_base::schema::validate_local_keys(database, &listed.tables, &schema, starts)?;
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

/// Refuse a first pending breaking migration whose `starts_from` leaves out a
/// table that this device's last open declared and that the app declares after
/// it, under the name the migration's `names` give it: the list is then wrong
/// about what synced before (§18.3, Lean `admits`). [`sync_stops`] decides
/// about a table that is not declared after it.
pub fn check_omitted(
    database: &StoreSql,
    starts_from: &[SyncedTable],
    after: &[SyncedTable],
    names: &MigrationMatch,
) -> Result<(), DbError> {
    for table in coven_database_base::row_queries::declared_tables(database)? {
        let renamed = names.tables.iter().find(|(old, _)| old.eq_ignore_ascii_case(&table));
        let new = renamed.map_or(&table, |(_, new)| new);
        if !declares(starts_from, &table) && declares(after, new) {
            return Err(DbError::Schema(coven_database_base::SchemaError::StartsFromOmits {
                table,
            }));
        }
    }
    Ok(())
}

/// Refuse the run whose first pending migration, an addition, finds a table
/// that this device's last open declared otherwise than the migrations do just
/// before it: the app changed a declaration with no breaking migration for it,
/// so the addition would have to be breaking (§18.3, Lean `admits`).
pub fn check_recorded(
    database: &StoreSql,
    schema: &Schema,
    declared: &[SyncedTable],
    addition: &Migration,
) -> Result<(), DbError> {
    if coven_database_base::row_queries::permission_changed(database, schema, declared)?.is_some()
        || coven_database_base::file_table::changed(database, schema, declared)?.is_some()
    {
        return Err(DbError::MigrationKindMismatch { version: addition.version });
    }
    Ok(())
}

/// Whether `tables` declare a table of this name.
fn declares(tables: &[SyncedTable], name: &str) -> bool {
    tables.iter().any(|t| t.name.eq_ignore_ascii_case(name))
}

/// The tables of `schema`, before the run, that this device's last open didn't
/// declare and that have rows, lowercase.
fn filled_undeclared(database: &StoreSql, schema: &Schema) -> Result<BTreeSet<String>, DbError> {
    let declared = coven_database_base::row_queries::declared_tables(database)?;
    let mut filled = BTreeSet::new();
    for (name, table) in &schema.tables {
        if !declared.iter().any(|declared| declared.eq_ignore_ascii_case(name))
            && table.indices.iter().any(|index| index.primary)
            && coven_database_base::write_rows::has_rows(database, &table.name)?
        {
            filled.insert(name.clone());
        }
    }
    Ok(filled)
}

/// Refuse the run after which a table that this device's last open declared
/// still exists, under the name `follow` gives it, the app's `tables` don't
/// declare it, and no breaking migration of the run `stops` syncing it: devices
/// at one version would then disagree on whether it syncs (§18.3, Lean
/// `unstopped`).
pub fn sync_stops(
    database: &StoreSql,
    tables: &[SyncedTable],
    follow: impl Fn(&str) -> Option<String>,
    stops: impl Fn(&str) -> bool,
) -> Result<(), DbError> {
    for table in coven_database_base::row_queries::declared_tables(database)? {
        let Some(table) = follow(&table) else {
            continue;
        };
        if !declares(tables, &table) && !stops(&table) {
            return Err(DbError::Schema(
                coven_database_base::SchemaError::SyncStopsWithoutMigration { table },
            ));
        }
    }
    Ok(())
}

/// The tables `tables` declare that sync after the run and that this device's
/// last open didn't declare, each by its name before the run and after it, as
/// `matched` follows it: the run carries that table's records and rows to it.
///
/// Refuse one that existed before the run, at version `current` and under the
/// name `existed_as` gives, that the last open didn't declare and that no
/// breaking migration of the run `starts` syncing, when the table `has_rows`,
/// which would sync with no merge record, or when it is `still_stopped`, whose
/// changes the device has left out (§18.3, Lean `unstarted`). One with neither
/// is as a table that the app declared since it last started to sync.
pub fn sync_starts(
    database: &StoreSql,
    tables: &[SyncedTable],
    existed_as: impl Fn(&str) -> Option<String>,
    matched: impl Fn(&str) -> Option<String>,
    starts: impl Fn(&str) -> bool,
    has_rows: impl Fn(&str) -> Result<bool, DbError>,
    still_stopped: impl Fn(&str) -> Result<bool, DbError>,
) -> Result<BTreeMap<String, String>, DbError> {
    let declared = coven_database_base::row_queries::declared_tables(database)?;
    let undeclared = |old: &String| !declared.iter().any(|name| name.eq_ignore_ascii_case(old));
    let mut synced = BTreeMap::new();
    for table in tables {
        if let Some(old) = existed_as(&table.name).filter(undeclared) {
            if !starts(&table.name) && (has_rows(&old)? || still_stopped(&old)?) {
                return Err(DbError::Schema(
                    coven_database_base::SchemaError::SyncStartsWithoutMigration {
                        table: table.name.clone(),
                    },
                ));
            }
        }
        if let Some(old) = matched(&table.name).filter(undeclared) {
            synced.insert(old, table.name.clone());
        }
    }
    Ok(synced)
}

/// Publish what the run's migrations changed since version `started`, as
/// `published` says, and give the migration write it made, with the rows of
/// the tables that start to sync that coven took out.
fn finish(
    database: &StoreSql,
    call: &StoreCall<'_>,
    tables: &[SyncedTable],
    from: u32,
    initial_schema: &Schema,
    names: &MigrationMatch,
    final_schema: &Schema,
    baseline_schema: &Schema,
    baseline_names: &MigrationMatch,
    mut snapshot: coven_database_base::migration_snapshot::MigrationSnapshot<'_>,
    removed: &[coven_format::loss::Loss],
    started: &BTreeMap<String, String>,
    before_run: Option<&crate::migrations::audience_database::AudienceDatabase>,
    (device, now): (DeviceId, SystemTime),
    published: Published,
) -> Result<
    (Option<coven_merge::WriteId>, Vec<crate::migrations::migration_deleted_circles::TakenOut>),
    DbError,
> {
    let schema = coven_database_base::write_schema::WriteSchema::of(
        database,
        call,
        tables.to_vec(),
        final_schema.clone(),
    )?;
    coven_database_base::write_schema::with_evaluators(database, &schema, || {
        database.batch("CREATE TEMP TABLE _coven_migration_frozen(audience TEXT NOT NULL,record BLOB NOT NULL)")?;
        let counted_frozen = crate::migrations::published_migration::carry(
            database,
            from,
            initial_schema,
            names,
            &schema,
            removed,
        )?;
        let hidden = crate::migrations::migration_hidden::Hidden::before(
            database,
            call,
            initial_schema,
            names,
        )?;
        let refresh = crate::migrations::migration_state::carry(
            database,
            call,
            from,
            initial_schema,
            names,
            &schema,
        )?;
        crate::migrations::migration_files::carry(database, names)?;
        coven_database_base::row_queries::register_schema(database, &schema.schema, tables)?;
        snapshot.rename(baseline_names)?;
        for table in started.values() {
            snapshot.forget(&schema.table(table).name)?;
        }
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(database)?;
        // The rows that the app left in a deleted circle, in a table that
        // starts to sync, go before the write reads the tables. A run that
        // makes no write takes every synced row out instead.
        let taken =
            if started.is_empty() || deleted.is_empty() || matches!(published, Published::Waits) {
                Vec::new()
            } else {
                crate::migrations::migration_deleted_circles::take_out(
                    database,
                    &schema,
                    before_run.ok_or(DbError::Invariant {
                        what: "a table starts to sync in a run that is checked",
                    })?,
                    names,
                    started,
                    &deleted,
                )?
            };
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
        // A rebuild's migration runs at its marker's place, over writes that
        // can be in later slots than the header read, and newer than it.
        let place = match &published {
            Published::Under(write) => {
                Some(coven_database_domains::merge::merge_store::Place::after_each_write(
                    database,
                    write.header(),
                    coven_database_base::sequence::applied(database)?,
                )?)
            }
            Published::Written | Published::Waits => None,
        };
        let store =
            coven_database_domains::merge::merge_store::MergeStore::new(database, call, &before)
                .at(place);
        crate::migrations::migration_references::changes(
            database,
            &schema,
            &before,
            &visible,
            &store,
            &mut changed,
        )?;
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
        let given = match published {
            Published::Written => None,
            Published::Under(write) => Some(write),
            Published::Waits => {
                // A deleted row has no app row to read its record's values
                // from, which the refresh below and the run's check do.
                for (row, change) in &changes {
                    if matches!(change.change.operation, coven_merge::Operation::Delete) {
                        coven_database_domains::merge::write_commit::forget(
                            database,
                            &coven_database_domains::merge::write_commit::StoredRows::Row(row),
                        )?;
                    }
                }
                crate::migrations::migration_state::refresh(database, call, &schema, &refresh)?;
                database.batch("DROP TABLE temp._coven_migration_frozen")?;
                snapshot.drop()?;
                return Ok((None, Vec::new()));
            }
        };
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
        let sent = !matches!(given, Some(RebuildWrite::OfNoDevice(_)));
        let mut record = match given {
            Some(RebuildWrite::Marker(header) | RebuildWrite::OfNoDevice(header)) => {
                crate::local::write_record::changed_under(header, changes)
            }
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
        crate::migrations::migration_deleted_circles::freeze(
            database,
            call,
            &schema,
            &taken,
            record.header.position,
        )?;
        coven_database_domains::history::shared_reads::note(database, &record.header)?;
        // Migration row changes belong to the published snapshot, and its
        // records apply them here at the marker's slot (§18.4). The rebuild of
        // an audience that waits for one makes its changes, over other rows.
        let waiting = coven_database_base::reload_gate::rebuilding(database)?;
        record.parts.retain(|part| !waiting.contains_key(&part.audience));
        // A rebuild's migration had read each write before its marker's place.
        let read = coven_format::write::WriteHeader {
            read_through: place.map_or(record.header.read_through, |place| place.read_through),
            ..record.header.clone()
        };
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
                    database, call, &read, row,
                )?;
                coven_database_base::migration_records::retain_record(
                    database,
                    &record.header,
                    row,
                    bytes,
                )?;
            }
        }
        record.parts.clear();
        if sent {
            crate::local::queue_write::queue(
                database,
                call,
                &schema,
                &record,
                false,
                Default::default(),
            )?;
        } else {
            coven_database_domains::merge::write_commit::retain_original(
                database,
                &record.header,
                coven_merge::Slot::new(record.header.read_through + 1),
            )?;
        }
        crate::migrations::migration_state::refresh(database, call, &schema, &refresh)?;
        if sent {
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
        } else {
            // The write is in no queue that a load folds again: the rows as it
            // left them are the counted ones.
            coven_database_domains::history::published::clear(database)?;
        }
        database.batch("DROP TABLE temp._coven_migration_frozen")?;
        snapshot.drop()?;
        Ok((Some(record.header.position), taken))
    })
}

/// Take out the synced rows of an installation that isn't registered, with
/// their records, once its run is checked: the rebuild of an audience that
/// waits brings its rows as the raise made them, and a load or the slots from
/// the first bring those of an installation that has applied none. So none
/// stays that only this run's migrations made, or that no record names (§18.3,
/// §18.4). Children go first. Each row's file protection goes with it, so that
/// a row that doesn't come back keeps no file.
pub(crate) fn clear_synced_rows(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
) -> Result<(), DbError> {
    let parents_first = crate::snapshots::snapshot_conflicts::parents_first(schema);
    let mut cleared = Vec::new();
    coven_database_domains::apply::removal::applying(database, |database| {
        for name in parents_first.iter().rev() {
            let keys =
                database.query("SELECT key FROM _coven_rows WHERE table_name=?1", [name], |r| {
                    r.get::<_, Vec<u8>>(0)
                })?;
            cleared.extend(keys.into_iter().map(|key| (name.clone(), key)));
            let statement = format!("DELETE FROM main.{}", sqlive::sql::identifier(name));
            coven_database_domains::apply::removal::change_app_rows(database, || {
                Ok(database.execute(&statement, [])?)
            })?;
            coven_database_domains::merge::write_commit::forget(
                database,
                &coven_database_domains::merge::write_commit::StoredRows::InTable(name),
            )?;
        }
        Ok::<_, DbError>(())
    })?;
    let mut released = std::collections::BTreeSet::new();
    for key in cleared {
        released.extend(coven_database_domains::merge::file_protection::refresh(
            database,
            call,
            schema,
            &key,
            &coven_database_domains::merge::file_protection::Merged::new(),
        )?);
    }
    coven_database_domains::merge::file_protection::list_unreferenced(database, released)
}

#[cfg(test)]
#[path = "migration_run_tests.rs"]
mod tests;
