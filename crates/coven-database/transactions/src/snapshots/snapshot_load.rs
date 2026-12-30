//! Install prepared records with row replacement and local replay in one commit.

use crate::snapshots::snapshot_preparation::PreparedSnapshot;
use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, LoadStep};
use coven_database_domains::history::past_changes::PendingStops;
use coven_database_domains::history::snapshot_metadata::SnapshotMetadata;
use coven_database_domains::history::snapshot_metadata::STAGED_WRITES;
use coven_database_domains::staging::snapshot_layout::SnapshotLayout;
use coven_format::snapshot::{section, SnapshotHeader, SnapshotRecord};
use coven_foundation::progress::ProgressReport;
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// A circle installed from this device's own rebuild of it (§18.3).
pub struct Rebuilt<'a> {
    /// The circle.
    pub circle: coven_merge::Audience,
    /// The marker that the rebuild's first step ran under.
    pub marker: coven_merge::WriteId,
    /// How the device journals the raises of its captures.
    pub operation: Option<&'a crate::migrations::migration::MigrationOperation>,
}

/// Load an audience's snapshot and apply what follows it. `inputs` are the
/// prepared snapshots, which `reload` names by their places, and `again` prepares
/// them once more if the load turns a verdict and runs again (§18.5).
pub fn load<'a, P: coven_database_base::PendingValue>(
    database: &mut StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    reload: &crate::SnapshotReload<usize, crate::slots::download_stream::PreparedWrite<'_>>,
    inputs: Vec<PreparedSnapshot<'a>>,
    mut again: impl FnMut() -> Result<Vec<PreparedSnapshot<'a>>, DbError>,
    files: &crate::local::file_write::WriteFiles<'_>,
    progress: &mut ProgressReport<LoadStep>,
    rebuilding: Option<&coven_database_base::snapshot_coverage::Rebuilding>,
    joining: Option<&crate::local::joining_write::JoiningHook>,
    now: std::time::SystemTime,
    rebuilt: Option<&Rebuilt<'_>>,
) -> Result<(), DbError> {
    let mut first = Some(inputs);
    crate::migrations::rebuild_wait::until_settled(|turned| {
        let inputs = match first.take() {
            Some(inputs) => inputs,
            None => again()?,
        };
        load_once::<P>(
            database,
            call,
            before,
            before_call,
            schema,
            reload,
            inputs,
            files,
            progress,
            rebuilding,
            joining,
            now,
            rebuilt,
            turned,
        )
    })
}

/// One run of `load`, with the audiences of `turned` waiting from its start.
fn load_once<P: coven_database_base::PendingValue>(
    database: &mut StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    reload: &crate::SnapshotReload<usize, crate::slots::download_stream::PreparedWrite<'_>>,
    inputs: Vec<PreparedSnapshot<'_>>,
    files: &crate::local::file_write::WriteFiles<'_>,
    progress: &mut ProgressReport<LoadStep>,
    rebuilding: Option<&coven_database_base::snapshot_coverage::Rebuilding>,
    joining: Option<&crate::local::joining_write::JoiningHook>,
    now: std::time::SystemTime,
    rebuilt: Option<&Rebuilt<'_>>,
    turned: &crate::migrations::rebuild_wait::Turned,
) -> Result<(), DbError> {
    // A load's transaction may register this device or end the last wait, and
    // the app's joining write runs in it when it is due (§13.2).
    let registering = crate::local::joining_write::owed(
        database,
        call,
        joining,
        &reload.state,
        schema,
        now,
        files,
    )?;
    crate::local::local_write::stream_registering(database, call, files, registering, |database| {
        let files = &crate::local::file_write::FileWrite::new(database, call, files);
        let crate::SnapshotReload {
            snapshots,
            slots,
            target,
            state,
            reads,
            not_left,
            provider_access,
            cutoffs,
            roles,
            boundaries,
            operation,
            rebuilds,
            member,
            authorship: _,
        } = reload;
        let target = *target;
        // Read before the snapshots install, which record writes that landed.
        let landing = crate::slots::departed_parts::LoadLandings {
            writes: coven_database_domains::sending::upload::unslotted(
                database,
                call.local_device().ok_or(DbError::Invariant {
                    what: "a writer connection observes this device",
                })?,
            )?,
            reads,
        };
        let mut inputs: Vec<_> = inputs.into_iter().map(Some).collect();
        let current = coven_database_base::sequence::applied(database)?;
        if target < current {
            return Err(invalid("reload target precedes committed applied slot"));
        }
        call.set_reset_change(Some(coven_database_base::store_call::ResetChange::Slot(target)));
        let readable = |state: &coven_database_base::StoreState| -> BTreeSet<_> {
            call.local_device()
                .and_then(|device| state.devices.get(&device))
                .map(|device| state.readable_audiences(&device.member).into_iter().collect())
                .unwrap_or_default()
        };
        let read_before =
            readable(&coven_database_domains::store::store_state_tables::read(database)?);
        coven_database_domains::store::store_state_tables::replace(database, state)?;
        coven_database_domains::store::store_state_tables::record_installation(
            database,
            call.local_device()
                .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?,
            *member,
        )?;
        let waited = coven_database_base::reload_gate::reloading_audiences(database)?;
        crate::migrations::rebuild_wait::release(database, call, state, waited)?;
        crate::migrations::rebuild_wait::begin_waits::<P>(database, call, turned)?;
        coven_database_domains::sending::provider_access::adopt::<P>(
            database,
            call,
            provider_access,
        )?;
        if cutoffs.iter().any(|(slot, _)| slot.get() > target) {
            return Err(invalid("cut-off exceeds reload target"));
        }
        coven_database_base::sequence::replace_cutoffs(database, cutoffs.clone())?;
        // A circle that the member has left keeps its rows, so a raise or a
        // reset of it judges nothing that it did not judge before (§15.8).
        let resets =
            crate::slots::write_boundary::replace(database, boundaries.clone(), |audience| {
                match audience {
                    coven_merge::Audience::Store => true,
                    coven_merge::Audience::Circle(circle) => not_left.contains(circle),
                }
            })?;
        if !resets.is_empty() {
            coven_database_base::pending::reset(database)?;
            coven_database_base::reload_gate::forget_failures(database)?;
        }
        // The install ends the own state of the circle that this device rebuilt.
        let made = match rebuilt {
            Some(rebuilt) => {
                coven_database_domains::history::own_states::state(database, &rebuilt.circle)?
                    .and_then(|own| own.made)
            }
            None => None,
        };
        let mut coverage = match rebuilding {
            Some(rebuilding) => {
                coven_database_base::snapshot_coverage::SnapshotCoverage::rebuilding(
                    target,
                    rebuilding.clone(),
                )
            }
            None => coven_database_base::snapshot_coverage::SnapshotCoverage::new(target),
        };
        coven_database_domains::staging::staged_rows::begin(database)?;
        // The rows of an audience that goes on waiting stay as the app reads
        // them.
        let installed: BTreeSet<_> = snapshots
            .iter()
            .filter_map(|source| match source {
                crate::SnapshotSource::Stored { id, .. } => Some(&id.audience),
                crate::SnapshotSource::Empty(audience, _) => Some(audience),
                crate::SnapshotSource::Current(_) | crate::SnapshotSource::Continued(_) => None,
            })
            .collect();
        let waiting: BTreeSet<_> = coven_database_base::reload_gate::reloading_audiences(database)?
            .into_iter()
            .chain(rebuilds.iter().map(crate::Unloaded::audience))
            .filter(|audience| !installed.contains(audience))
            .collect();
        let mut touched =
            coven_database_domains::history::published::restore(database, call, schema, &waiting)?;
        coven_database_domains::history::snapshot_state::create_tables(database)?;
        crate::snapshots::snapshot_install::create_tables(database, schema)?;
        let mut selected = BTreeSet::new();
        let stored = snapshots
            .iter()
            .filter(|source| matches!(source, crate::SnapshotSource::Stored { .. }))
            .count();
        begin_installing(schema, stored, progress);
        let mut installed = Vec::new();
        for source in snapshots {
            match source {
                // The parts of an audience that waits pass unread, as when a
                // slot applies (§18.5).
                crate::SnapshotSource::Current(audience) if waiting.contains(audience) => {
                    coverage.gated(current)?;
                }
                crate::SnapshotSource::Current(audience) => {
                    coverage.loaded(audience.clone(), current)?;
                }
                crate::SnapshotSource::Continued(audience) => {
                    let covers = current
                        .checked_sub(1)
                        .ok_or_else(|| invalid("a load continues a slot that was applied"))?;
                    coverage.loaded(audience.clone(), covers)?;
                }
                crate::SnapshotSource::Stored { id, input } => {
                    if !selected.insert(id.audience.clone()) {
                        return Err(invalid("reload repeats an audience"));
                    }
                    let own = rebuilt.is_some_and(|rebuilt| rebuilt.circle == id.audience);
                    let pending = pending_stops(database, id, own)?;
                    let input = inputs
                        .get_mut(*input)
                        .and_then(Option::take)
                        .ok_or(DbError::Invariant { what: "a load reads each staging once" })?;
                    let header = read(database, call, schema, input, pending, progress)
                        .map_err(|error| refused(id.clone(), error))?;
                    installed.push(id.clone());
                    coven_database_domains::staging::staged_rows::replace(database, &id.audience)?;
                    coverage.loaded(id.audience.clone(), header.through)?;
                    crate::migrations::raise_capture::loaded(
                        database,
                        &id.audience,
                        header.schema_version,
                    )?;
                }
                crate::SnapshotSource::Empty(audience, covers) => {
                    if !selected.insert(audience.clone()) {
                        return Err(invalid("reload repeats an audience"));
                    }
                    coven_database_domains::history::snapshot_state::begin(database, audience)?;
                    coven_database_domains::store::ownership::clear_audience(database, audience)?;
                    coven_database_domains::history::snapshot_evidence::clear_attestations(
                        database, audience,
                    )?;
                    coven_database_domains::staging::staged_rows::replace(database, audience)?;
                    coverage.loaded(audience.clone(), *covers)?;
                }
            }
        }
        for unloaded in rebuilds {
            match unloaded {
                crate::Unloaded::Store { covers, history } => {
                    coverage.gated(*covers)?;
                    for record in history {
                        keep_history(database, record, *covers)?;
                    }
                }
                crate::Unloaded::Circle { covers, .. } => coverage.gated(*covers)?,
            }
        }
        // A published row the reload replaces is read from its snapshot now.
        for audience in &selected {
            database
                .execute("DELETE FROM temp._coven_download_rows WHERE audience=?1", [audience])?;
        }
        coven_database_domains::history::snapshot_state::drop_tables(database)?;
        crate::snapshots::snapshot_writes::apply::<P>(
            database, call, schema, slots, roles, &coverage, &landing, progress,
        )?;
        for audience in &selected {
            coven_database_base::reload_gate::clear_reload(database, audience)?;
            if let Some(device) = call.local_device() {
                coven_database_domains::history::own_states::judge_landed(
                    database, call, device, audience,
                )?;
            }
        }
        // A rebuild's database holds no wait of its own (§18.3).
        if !coverage.is_rebuild() {
            let gated: Vec<_> = rebuilds
                .iter()
                .map(crate::Unloaded::audience)
                .map(|audience| crate::migrations::rebuild_wait::Below {
                    newly_readable: !read_before.contains(&audience),
                    audience,
                })
                .collect();
            crate::migrations::rebuild_wait::begin::<P>(database, call, schema, now, &gated)?;
        }
        if let Some(rebuilt) = rebuilt {
            if !selected.contains(&rebuilt.circle) {
                return Err(invalid("a rebuilt circle is loaded from its rebuild"));
            }
            crate::migrations::raise_capture::capture_rebuilt(
                database,
                call,
                &rebuilt.circle,
                rebuilt.marker,
                made,
                rebuilt.operation,
            )?;
        }
        coven_database_domains::history::own_states::forget_captured(database)?;
        // Each audience's attestations and own state are those the load leaves.
        coven_database_domains::history::authorship::forget_migration_headers(
            database,
            call.local_device()
                .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?,
        )?;
        // The removal rules run only where they can reach; every other
        // installed row shows its merged values (§8.4).
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(database)?;
        touched.extend(crate::snapshots::snapshot_conflicts::rows(database, schema, &deleted)?);
        crate::slots::queued_writes::overlay(
            database,
            call,
            before,
            before_call,
            schema,
            &mut touched,
            crate::slots::queued_writes::Refold::Whole,
            crate::slots::download_stage::Judging::All,
        )?;
        crate::migrations::rebuild_wait::check_verdicts(database, call)?;
        let region = crate::slots::download_stage::rules(
            database,
            call,
            before,
            before_call,
            schema,
            &deleted,
            touched,
            crate::slots::download_stage::Judging::All,
        )?;
        crate::snapshots::snapshot_materialize::reached(database, &region)?;
        let layout = SnapshotLayout::new(schema);
        for id in installed {
            crate::snapshots::snapshot_install::stored_cells(database, &layout, &id.audience)
                .map_err(|error| refused(id, error))?;
        }
        crate::snapshots::snapshot_materialize::materialize(database, schema, &layout, files)?;
        files.retain_rows(
            region.into_iter().map(|row| (row.table, row.key)).collect(),
            &coven_database_domains::merge::file_protection::Merged::new(),
            std::collections::BTreeSet::new(),
        )?;
        crate::snapshots::snapshot_files::list_unnamed(database)?;
        crate::slots::download_stage::finish(database)?;
        crate::snapshots::snapshot_install::drop_tables(database, schema)?;
        coven_database_base::pending::clear_covered_slots(database)?;
        // A reload skips the slots it replaces, and with them any change that
        // named a candidate's path and left it unnamed again, so every
        // candidate counts from the reload's target (§17.10).
        crate::snapshots::file_candidates::count_candidates_from(database, target)?;
        files.before_commit()?;
        if let Some(operation) = operation {
            coven_database_domains::sending::operation::advance(database, operation)?;
        }
        coven_database_domains::sending::operation::end_on_stop(database)?;
        Ok(((), true))
    })
}

/// The failure `error` of the snapshot `snapshot`'s body.
fn refused(snapshot: coven_format::admin::SnapshotId, error: DbError) -> SnapshotError {
    SnapshotError::Body { snapshot, error: Box::new(error), staged: None }
}

/// Begin the `Installing` step for `stored` snapshots, each counting every
/// table once in each of installing's passes, when there are any (§13.4).
pub fn begin_installing(
    schema: &WriteSchema,
    stored: usize,
    progress: &mut ProgressReport<LoadStep>,
) {
    let tables = SnapshotLayout::new(schema).tables.len() as u64;
    let passes = stored as u64 * tables * crate::snapshots::snapshot_install::TABLE_PASSES;
    if passes > 0 {
        progress.begin(LoadStep::Installing, passes);
    }
}

/// What the snapshot `id` may say of stops with no slot: this device's own
/// rebuild keeps them, a raise's snapshot dates them with its raise, and no
/// other snapshot has one (§18.5).
fn pending_stops(
    database: &StoreSql,
    id: &coven_format::admin::SnapshotId,
    rebuilt: bool,
) -> Result<PendingStops, DbError> {
    if rebuilt {
        return Ok(PendingStops::Stay);
    }
    Ok(crate::slots::write_boundary::raised_by(database, id)?
        .map_or(PendingStops::Refused, PendingStops::At))
}

/// Keep `record`, one of the history records of a store snapshot that covers
/// the slots through `covers`.
fn keep_history<E>(
    database: &StoreSql,
    record: &SnapshotRecord<E>,
    covers: u64,
) -> Result<(), DbError> {
    use coven_format::snapshot_rows::KeptSlot;
    let retain = |slot| crate::slots::sequence_apply::retain(database, &slot);
    match record {
        SnapshotRecord::Admin(admin) => retain(KeptSlot::Admin(admin.clone())),
        SnapshotRecord::KeyCopy(original) => retain(KeptSlot::KeyCopy(original.clone())),
        SnapshotRecord::Announcement(original) => retain(KeptSlot::Announcement(original.clone())),
        SnapshotRecord::Claim(claim) => {
            coven_database_base::sequence::note_record(database, claim, covers)
        }
        _ => Err(invalid("a snapshot's history holds another record")),
    }
}

/// Install one staged snapshot's rows, counting each table once in each
/// pass toward the `Installing` step `progress` is on.
pub fn read(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    mut prepared: PreparedSnapshot<'_>,
    pending: PendingStops,
    progress: &mut ProgressReport<LoadStep>,
) -> Result<SnapshotHeader, DbError> {
    let header = prepared.header().clone();
    let expected = &header.id;
    let audience = &expected.audience;
    let layout = SnapshotLayout::new(schema);
    coven_database_domains::history::snapshot_state::begin(database, audience)?;
    coven_database_domains::store::ownership::clear_audience(database, audience)?;
    coven_database_domains::history::snapshot_evidence::clear_attestations(database, audience)?;
    let metadata = SnapshotMetadata::new(database);
    prepared.each(
        &format!("{STAGED_WRITES} ORDER BY device,number"),
        [prepared.staging()],
        |r| metadata.put(&coven_database_domains::history::snapshot_metadata::applied(r)?),
    )?;
    prepared.each(
        &format!(
            "SELECT table_name,column_name FROM {} ORDER BY table_name,column_name",
            prepared.table("columns")
        ),
        [],
        |r| {
            let (table, column): (String, String) = (r.get(0)?, r.get(1)?);
            // A synced column is registered; any other column can be
            // named only by frozen losses, which keep dropped columns.
            let synced = schema.declarations.iter().any(|declaration| declaration.name == table)
                && schema.table(&table).columns.iter().any(|c| c.name == column);
            if !synced {
                coven_database_base::row_queries::frozen_column(database, &table, &column)?;
            }
            database.execute(
                "INSERT INTO temp._coven_snapshot_columns(table_name,column_name) VALUES(?1,?2)",
                params![table, column],
            )?;
            Ok(())
        },
    )?;
    crate::snapshots::snapshot_install::copy_rows(database, schema, &prepared, &layout, progress)?;
    prepared.refuse(section::MERGE)?;
    let rows = header.counts[section::MERGE];
    database.fill_then_index(
        &["_coven_rows", "_coven_cells", "_coven_references"],
        rows,
        |db| {
            crate::snapshots::snapshot_install::persist_rows(db, call, &layout, audience, progress)
        },
    )?;
    let mut loss_state = None;
    prepared.frames(section::LOSS..=section::LOSS, &metadata, |record| match record {
        SnapshotRecord::Loss(loss) => coven_database_domains::history::snapshot_state::loss(
            database,
            call,
            schema,
            loss,
            &metadata,
            &mut loss_state,
        ),
        _ => Err(invalid("staged loss section holds another record")),
    })?;
    prepared.refuse(section::PAST_CHANGE)?;
    crate::snapshots::snapshot_install::past_changes(database, &prepared, audience, pending)?;
    prepared.refuse(section::CREATION)?;
    crate::snapshots::snapshot_install::creations(database, &prepared)?;
    let mut authenticated = Vec::new();
    let mut replaced = BTreeSet::new();
    prepared.frames(section::EVIDENCE..=section::MIGRATION, &metadata, |record| {
        match record {
            SnapshotRecord::Evidence(evidence) => {
                coven_database_domains::history::snapshot_evidence::load(
                    database,
                    call,
                    schema,
                    audience,
                    &evidence,
                    &mut replaced,
                )?;
                authenticated.push(evidence);
            }
            record @ (SnapshotRecord::Admin(_)
            | SnapshotRecord::KeyCopy(_)
            | SnapshotRecord::Announcement(_)
            | SnapshotRecord::Claim(_)) => keep_history(database, &record, header.through)?,
            SnapshotRecord::Migration(migration) => {
                coven_database_domains::history::shared_reads::keep(database, &migration)?
            }
            _ => return Err(invalid("staged history section holds another record")),
        }
        Ok(())
    })?;
    coven_database_domains::history::snapshot_evidence::check(
        database,
        call,
        schema,
        audience,
        header.schema_version,
        &authenticated,
    )?;
    database.batch(
        "DELETE FROM temp._coven_snapshot_writes; DELETE FROM temp._coven_snapshot_columns",
    )?;
    Ok(header)
}
