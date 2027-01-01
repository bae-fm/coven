//! Install prepared records with row replacement and local replay in one commit.

use crate::snapshots::snapshot_install::PendingStops;
use crate::snapshots::snapshot_preparation::{
    PreparedFile, PreparedFiles, PreparedSnapshot, StagedFile, StagedIn,
};
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, LoadStep};
use coven_database_domains::history::snapshot_metadata::{staged_writes, SnapshotMetadata};
use coven_database_domains::staging::snapshot_layout::SnapshotLayout;
use coven_format::snapshot::{section, SnapshotRecord};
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
/// prepared files, which `reload` names by their places and whose records are
/// in `staged`. `records` is the connection that staged them, and `again`
/// prepares them once more if the load turns a verdict and runs again (§18.5).
/// The writer reads an attached staging file itself, into a library with no
/// rows, as the caller judged once it had the writer.
pub fn load<P: coven_database_base::PendingValue>(
    database: &mut StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    reload: &crate::SnapshotReload<usize, crate::slots::download_stream::PreparedWrite<'_>>,
    inputs: Vec<StagedFile>,
    records: &StoreSql,
    staged: StagedIn<'_>,
    mut again: impl FnMut() -> Result<Vec<StagedFile>, DbError>,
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
        let run = || {
            load_once::<P>(
                database,
                call,
                before,
                before_call,
                schema,
                reload,
                inputs,
                records,
                staged,
                files,
                progress,
                rebuilding,
                joining,
                now,
                rebuilt,
                turned,
            )
        };
        match staged {
            // What the run puts beside the staging file goes with this
            // transaction, and the next run begins without it.
            StagedIn::File => {
                // The run commits the library, so its outcome stands however this
                // transaction ends.
                let mut landed = false;
                let ended = records.discarded_transaction(|_| {
                    run()?;
                    landed = true;
                    Ok(())
                });
                match ended {
                    Err(error) if landed => {
                        tracing::warn!(%error, "a load landed; ending its transaction on the staging file failed");
                        Ok(())
                    }
                    ended => ended,
                }
            }
            StagedIn::Temporary | StagedIn::Attached(_) => run(),
        }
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
    inputs: Vec<StagedFile>,
    records: &StoreSql,
    staged: StagedIn<'_>,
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
        #[cfg(any(test, feature = "test-utils"))]
        database.test_point("load began");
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
                crate::SnapshotSource::Stored { audience, .. } => Some(audience),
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
        let layout = SnapshotLayout::new(schema);
        crate::snapshots::snapshot_install::create_tables(database, schema, &layout, staged)?;
        let stagings: Vec<_> = inputs.iter().map(StagedFile::staging).collect();
        // The writer reads an attached file itself.
        let records = if staged.in_place() { database } else { records };
        let mut inputs = PreparedFiles::new(records, staged, &layout, inputs)?;
        let mut selected = BTreeSet::new();
        let stored = snapshots
            .iter()
            .filter(|source| matches!(source, crate::SnapshotSource::Stored { .. }))
            .count();
        begin_installing(&layout, stored, staged, progress);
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
                crate::SnapshotSource::Stored { audience, files } => {
                    if !selected.insert(audience.clone()) {
                        return Err(invalid("reload repeats an audience"));
                    }
                    let places = files.iter().map(|file| file.input);
                    let mut snapshot = inputs.snapshot(audience.clone(), places, &layout)?;
                    let own = rebuilt.is_some_and(|rebuilt| rebuilt.circle == *audience);
                    read(database, call, schema, &layout, &mut snapshot, staged, own, progress)?;
                    coven_database_domains::staging::staged_rows::replace(database, audience)?;
                    coverage.loaded(audience.clone(), snapshot.through())?;
                    // One of them is the raise's own file, or a later one at
                    // the version that it raised the audience to.
                    for file in snapshot.files() {
                        crate::migrations::raise_capture::loaded(
                            database,
                            audience,
                            file.header().schema_version,
                        )?;
                    }
                    installed.push(snapshot);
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
        touched.extend(crate::snapshots::snapshot_conflicts::rows(
            database, schema, staged, &deleted,
        )?);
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
        // A fill that this load uses runs once, in place of its triggers for
        // each row that the rules and the install put in (§16.5).
        let fills = crate::snapshots::snapshot_fills::used(database, schema, staged)?;
        let triggers: Vec<_> = fills.iter().flat_map(|fill| fill.triggers).copied().collect();
        database.without_triggers(&triggers, |database| {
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
            for snapshot in installed {
                let refused = crate::snapshots::snapshot_install::stored_cells(
                    database,
                    &layout,
                    snapshot.audience(),
                )
                .map_err(|error| snapshot.refused(error))?;
                if let Some((table, key)) = refused {
                    return Err(snapshot.files()[snapshot.file_of(&table, &key)?]
                        .refused(invalid("cell values disagree with their schema")));
                }
            }
            crate::snapshots::snapshot_materialize::materialize(
                database, schema, &layout, staged, files,
            )?;
            files.retain_rows(
                region.into_iter().map(|row| (row.table, row.key)).collect(),
                &coven_database_domains::merge::file_protection::Merged::new(),
                std::collections::BTreeSet::new(),
            )?;
            crate::snapshots::snapshot_files::list_unnamed(database)?;
            crate::slots::download_stage::finish(database)?;
            crate::snapshots::snapshot_install::drop_tables(database, &layout, staged, &stagings)?;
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
            coven_database_domains::sql::fills::run_all(database, &fills)?;
            Ok::<_, DbError>(())
        })?;
        files.ran_fills(fills);
        Ok(((), true))
    })
}

/// Begin the `Installing` step for `stored` snapshots, each counting every
/// table once in each of installing's passes, when there are any (§13.4).
fn begin_installing(
    layout: &SnapshotLayout,
    stored: usize,
    staged: StagedIn<'_>,
    progress: &mut ProgressReport<LoadStep>,
) {
    let tables = layout.tables.len() as u64;
    let passes = stored as u64 * tables * crate::snapshots::snapshot_install::table_passes(staged);
    if passes > 0 {
        progress.begin(LoadStep::Installing, passes);
    }
}

/// What the snapshot file `id` may say of stops with no slot: this device's own
/// rebuild keeps them, a raise's snapshot dates them with its raise, and no
/// other snapshot has one (§18.5).
fn pending_stops(
    database: &StoreSql,
    id: &coven_format::admin::SnapshotFileId,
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

/// Install the snapshot that `prepared`'s files are together, counting each
/// table once in each pass toward the `Installing` step `progress` is on.
/// `rebuilt` says that it is this device's own rebuild of a circle.
///
/// Each row's records are in one of the files. Applied writes, columns,
/// evidence and history are the files' together: what two of them have of one
/// write or one slot is the same. The claims and the migration writes are
/// complete in each file, so the one that reaches furthest gives them.
fn read(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    prepared: &mut PreparedSnapshot<'_>,
    staged: StagedIn<'_>,
    rebuilt: bool,
    progress: &mut ProgressReport<LoadStep>,
) -> Result<(), DbError> {
    let audience = &prepared.audience().clone();
    coven_database_domains::history::snapshot_state::begin(database, audience)?;
    coven_database_domains::store::ownership::clear_audience(database, audience)?;
    coven_database_domains::history::snapshot_evidence::clear_attestations(database, audience)?;
    let metadata = SnapshotMetadata::new(database);
    prepared.each_file(|file| {
        file.each(&staged_writes(file.staging()), [], |r| {
            metadata.put(&coven_database_domains::history::snapshot_metadata::applied(r)?)
        })?;
        columns(database, schema, file)?;
        changed_rows(database, file)
    })?;
    if prepared.files().len() > 1 {
        // Each file's writes passed as it staged. These are the others: one
        // that a file has against those that another one has.
        metadata.validate(prepared.through()).map_err(|error| prepared.refused(error))?;
    }
    if !staged.in_place() {
        crate::snapshots::snapshot_install::copy_rows(
            database, schema, prepared, layout, progress,
        )?;
    }
    prepared.each_file(|file| crate::snapshots::snapshot_install::generations(database, file))?;
    prepared.each_file(|file| file.refuse(section::MERGE))?;
    let rows = prepared.files().iter().map(|file| file.header().counts[section::MERGE]).sum();
    database
        .fill_then_index(&["_coven_rows", "_coven_cells", "_coven_references"], rows, |db| {
            crate::snapshots::snapshot_install::persist_rows(
                db, call, layout, audience, staged, progress,
            )
        })
        .map_err(|error| prepared.refused(error))?;
    let mut loss_state = None;
    prepared.each_file(|file| {
        file.losses(&metadata, |loss| {
            coven_database_domains::history::snapshot_state::loss(
                database,
                call,
                schema,
                loss,
                &metadata,
                &mut loss_state,
            )
        })?;
        file.refuse(section::PAST_CHANGE)?;
        let pending = pending_stops(database, &file.header().id, rebuilt)?;
        crate::snapshots::snapshot_install::past_changes(database, file, pending)
    })?;
    coven_database_domains::history::past_changes::install(database, audience)
        .map_err(|error| prepared.refused(error))?;
    prepared.each_file(|file| {
        file.refuse(section::CREATION)?;
        crate::snapshots::snapshot_install::creations(database, file)
    })?;
    let mut evidence = Vec::new();
    let mut replaced = BTreeSet::new();
    // How many of the files are read: the furthest one is the first.
    let mut place = 0;
    prepared.each_file(|file| {
        let through = file.header().through;
        let mut authenticated = Vec::new();
        file.history(&metadata, |record| {
            match record {
                SnapshotRecord::Evidence(record) => {
                    coven_database_domains::history::snapshot_evidence::load(
                        database,
                        call,
                        schema,
                        audience,
                        place,
                        &record,
                        &mut replaced,
                    )?;
                    authenticated.push(record);
                }
                SnapshotRecord::Claim(_) | SnapshotRecord::Migration(_) if place > 0 => {}
                record @ (SnapshotRecord::Admin(_)
                | SnapshotRecord::KeyCopy(_)
                | SnapshotRecord::Announcement(_)
                | SnapshotRecord::Claim(_)) => keep_history(database, &record, through)?,
                SnapshotRecord::Migration(migration) => {
                    coven_database_domains::history::shared_reads::keep(database, &migration)?
                }
                _ => return Err(invalid("staged history section holds another record")),
            }
            Ok(())
        })?;
        place += 1;
        evidence.push(coven_database_domains::history::snapshot_evidence::FileEvidence {
            version: file.header().schema_version,
            records: authenticated,
        });
        Ok(())
    })?;
    coven_database_domains::history::snapshot_evidence::forget_unneeded(
        database, audience, &replaced,
    )?;
    if let Some((at, error)) = coven_database_domains::history::snapshot_evidence::check(
        database,
        call,
        schema,
        audience,
        &evidence,
        |row| prepared.file_of(&row.table, &row.key),
    )
    .map_err(|error| prepared.refused(error))?
    {
        return Err(prepared.files()[at].refused(error));
    }
    database.batch(
        "DELETE FROM temp._coven_snapshot_writes; DELETE FROM temp._coven_snapshot_columns",
    )?;
    Ok(())
}

/// Keep the names of the columns that `file`'s records name.
fn columns(
    database: &StoreSql,
    schema: &WriteSchema,
    file: &PreparedFile<'_>,
) -> Result<(), DbError> {
    file.each(
        &format!(
            "SELECT table_name,column_name FROM {} ORDER BY table_name,column_name",
            file.table("columns")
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
                "INSERT INTO temp._coven_snapshot_columns(table_name,column_name) VALUES(?1,?2) ON CONFLICT DO NOTHING",
                params![table, column],
            )?;
            Ok(())
        },
    )
}

/// Mark each row whose records are from `file`, unless it is a whole one: the
/// next file that this device writes starts at or after the end of the
/// snapshot's whole file, and has to list these rows (§16.1).
fn changed_rows(database: &StoreSql, file: &PreparedFile<'_>) -> Result<(), DbError> {
    let header = file.header();
    if header.after == 0 {
        return Ok(());
    }
    file.each(
        &format!("SELECT table_name,key FROM {} ORDER BY table_name,key", file.table("listed")),
        [],
        |r| {
            coven_database_domains::history::changed_rows::loaded(
                database,
                &header.id.audience,
                &r.get::<_, String>(0)?,
                &r.get::<_, Vec<u8>>(1)?,
                header.through,
            )
        },
    )
}
