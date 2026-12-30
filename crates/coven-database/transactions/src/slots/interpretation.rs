//! The received interpretation of authenticated original changes: each
//! part's direct admission by the selected boundaries and the slot cut-off, then every admitted change's permission and data sources (§9.5,
//! §9.6, §14.1, §18.6, §19.4). Only this interpretation reaches the merge.
use coven_database_base::judgement::ChangeVerdict;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::own_states::Captured;
use coven_database_domains::merge::merge_store::MergeStore;
use coven_format::{
    loss::LossCause,
    write::{OriginalRow, RowChange, WriteDisposition, WriteHeader, WritePart},
    write_sources::ChangeId,
};
use coven_merge::{drop_dependents, Audience, ColumnValue, Operation, Provenance, RowId};
use std::collections::{BTreeMap, BTreeSet};

/// How a whole part is admitted before its changes are judged (§14.1, §18.6,
/// §19.4).
#[derive(Clone, Debug)]
pub enum PartAdmission {
    /// A preceding removal or key replacement refuses the batch.
    Refused,
    /// A kept reset ignores the part, dismissals included, with no loss.
    Ignored(coven_merge::Slot),
    /// A crossed breaking migration explicitly drops old-version writes:
    /// each original change is a frozen schema loss.
    Excluded(u32),
    /// Its changes are judged, then converted to this version if given.
    Judged(Interpretation),
}

/// How admitted original columns reach the local schema.
#[derive(Clone, Debug)]
pub enum Interpretation {
    /// A change read in the current columns.
    Native,
    /// A change that converts from this schema version.
    Convert(u32),
    /// A change this device's migration read, in rows of this breaking
    /// version, or its migration write's own: it converts up to that version,
    /// and takes the names the migrations since gave its columns (§18.5).
    Captured(u32),
}

/// Whether an old part at version `from` counts in rows of version `to`: each
/// breaking step between them has a converter, or there is none.
fn converts(schema: &WriteSchema, from: u32, to: u32) -> bool {
    from >= to || coven_database_base::received_migration::available(&schema.conversions, from, to)
}

/// How a rebuild reads a write that every other device judged in the slot order
/// (§18.3). Empty outside a rebuild.
#[derive(Clone, Debug, Default)]
pub struct Replayed {
    /// The breaking version that a write above the rebuild's version needs: each
    /// of its changes is kept as a frozen lost value.
    pub ahead: Option<u32>,
    /// The rows whose change by this device's write the store refused.
    pub left_out: BTreeSet<RowId>,
    /// Where the rebuild's migration ran, when the write is its marker: what the
    /// migration changed merges in the marker's slot as it merged there.
    pub place: Option<coven_database_domains::merge::merge_store::Place>,
}

/// One write's received interpretation: every opened change's verdict,
/// decided for the whole write before any part merges, since a foreign-key
/// action and its causes can be in different parts (§9.5, §9.6). It admits
/// the write's parts on the connection staging it, under the schema it was
/// judged with.
pub struct Interpreter<'a> {
    database: &'a StoreSql,
    call: &'a StoreCall<'a>,
    schema: &'a WriteSchema,
    header: WriteHeader,
    parts: BTreeMap<Audience, PartAdmission>,
    verdicts: BTreeMap<RowId, ChangeVerdict>,
    left_out: BTreeSet<RowId>,
}

impl<'a> Interpreter<'a> {
    /// Judge every change of the write's parts in `audiences`, whose original
    /// records the caller has staged. This device's migration write can have
    /// records in other audiences too, whose changes it made as it migrated.
    pub fn new(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a WriteSchema,
        header: &WriteHeader,
        audiences: &[Audience],
        replayed: &Replayed,
    ) -> Result<Self, DbError> {
        let ahead = replayed.ahead;
        let mut interpreter = Self {
            database,
            call,
            schema,
            header: header.clone(),
            parts: BTreeMap::new(),
            verdicts: BTreeMap::new(),
            left_out: replayed.left_out.clone(),
        };
        // A write after its cut-off is consumed without effects or losses (§14.1).
        if coven_database_base::sequence::refused(database, header.position)? {
            for audience in audiences {
                interpreter.parts.insert(audience.clone(), PartAdmission::Refused);
            }
            return Ok(interpreter);
        }
        let boundaries = crate::slots::write_boundary::WriteBoundary::judging(database)?;
        let mut migrated = BTreeSet::new();
        for audience in audiences {
            // The part's direct admission before its changes' sources are followed.
            let captured = coven_database_domains::history::own_states::captured(
                database, call, audience, header,
            )?;
            let verdict = crate::slots::write_boundary::WriteBoundary::part_verdict(
                &boundaries,
                header,
                audience,
                coven_database_base::sequence::write_slot(database, header.position)?,
            );
            let judged = match (verdict, captured) {
                (Some(ChangeVerdict::Ignored(entry)), _) => PartAdmission::Ignored(entry),
                (_, Some(Captured::Migration)) => {
                    migrated.insert(audience.clone());
                    PartAdmission::Judged(Interpretation::Captured(header.schema_version))
                }
                (_, Some(Captured::Read(rows)))
                    if !converts(schema, header.schema_version, rows) =>
                {
                    PartAdmission::Excluded(rows)
                }
                (_, Some(Captured::Read(rows))) => {
                    PartAdmission::Judged(Interpretation::Captured(rows))
                }
                _ if header.disposition == WriteDisposition::Migration => {
                    PartAdmission::Judged(Interpretation::Native)
                }
                // Crossed breaking steps need converters; with no breaking steps
                // in range, judge the older-schema part with unchanged values.
                (Some(ChangeVerdict::Excluded(version)), None) => {
                    if converts(schema, header.schema_version, version) {
                        PartAdmission::Judged(Interpretation::Convert(version))
                    } else {
                        PartAdmission::Excluded(version)
                    }
                }
                _ => PartAdmission::Judged(Interpretation::Native),
            };
            // A rebuild can't hold a change above its version, converted or
            // not, so it freezes the part (§18.3). Its own migration marker has
            // no changes to freeze.
            let admission = match (ahead, judged) {
                (
                    Some(version),
                    PartAdmission::Judged(Interpretation::Native | Interpretation::Convert(_)),
                ) if header.disposition != WriteDisposition::Migration => {
                    PartAdmission::Excluded(version)
                }
                (_, admission) => admission,
            };
            interpreter.parts.insert(audience.clone(), admission);
        }
        let judged: BTreeSet<&Audience> = interpreter
            .parts
            .iter()
            .filter(|(_, admission)| matches!(admission, PartAdmission::Judged(_)))
            .map(|(audience, _)| audience)
            .collect();
        // An admitted part's creations are offered before any check decides
        // about its changes (§9.6).
        let mut sources = BTreeMap::new();
        let mut fixed = BTreeMap::new();
        let mut unfounded = BTreeSet::new();
        let authoring = coven_database_domains::judging::judge_view::Authoring::new(
            database,
            call,
            schema,
            header.schema_version,
            MergeStore::from_staged(database, call, &schema.schema),
        )?;
        coven_database_domains::judging::judge::visit_write(database, header, |record| {
            let row = record.row().clone();
            // A record whose values could merge or be kept as lost names no
            // generated column of the schema it was written under (D5).
            if matches!(
                interpreter.parts.get(&row.audience),
                Some(PartAdmission::Judged(_) | PartAdmission::Excluded(_))
            ) && authoring.table(&row.table).is_some_and(|table| {
                coven_database_base::write_schema::names_generated(table, record.record())
            }) {
                return Err(coven_database_base::snapshot_error::invalid(
                    "row names a generated column",
                ));
            }
            match interpreter.parts.get(&row.audience) {
                // coven judges no change of a table that a migration stopped.
                Some(PartAdmission::Judged(_)) if interpreter.stopped(&row)? => (),
                Some(PartAdmission::Judged(_))
                    if interpreter.left_out.contains(&row)
                        && matches!(record, OriginalRow::Change(_)) =>
                {
                    fixed.insert(row, ChangeVerdict::Refused);
                }
                Some(PartAdmission::Judged(_)) => {
                    if let OriginalRow::Change(change) = &record {
                        if let Some(source) = &change.sources.generation {
                            if !coven_database_domains::history::past_changes::standing::founds(
                                database,
                                call,
                                source,
                                change.change.generation,
                            )? {
                                unfounded.insert(source.clone());
                            }
                        }
                        coven_database_domains::store::ownership::offer_change(
                            database, call, header, change,
                        )?;
                    }
                    sources.insert(row, provenance(&record));
                }
                Some(PartAdmission::Excluded(version)) => {
                    fixed.insert(row, ChangeVerdict::Excluded(*version));
                }
                Some(PartAdmission::Ignored(entry)) => {
                    fixed.insert(row, ChangeVerdict::Ignored(*entry));
                }
                Some(PartAdmission::Refused) => {
                    fixed.insert(row, ChangeVerdict::Refused);
                }
                None if header.disposition == WriteDisposition::Migration => (),
                None => {
                    return Err(DbError::Invariant {
                        what: "a write's staged records are of the parts it is judged for",
                    })
                }
            }
            Ok(())
        })?;
        #[cfg(any(test, feature = "test-utils"))]
        for (row, verdict) in &fixed {
            let write = header.position;
            call.decided(ChangeId { write, row: row.clone() }, verdict.clone());
        }
        if judged.is_empty() {
            return Ok(interpreter);
        }
        let judgement = coven_database_domains::judging::judge::judge(
            database,
            call,
            schema,
            coven_database_domains::judging::judge::Originals::Staged {
                database,
                header,
                migrated: &migrated,
            },
        )?;
        interpreter.verdicts =
            verdicts(database, call, header, &judgement, sources, &fixed, unfounded)?;
        #[cfg(any(test, feature = "test-utils"))]
        for (row, verdict) in &interpreter.verdicts {
            let write = header.position;
            call.decided(ChangeId { write, row: row.clone() }, verdict.clone());
        }
        Ok(interpreter)
    }

    /// Admit one opened part's changes, or any slice of them in row order,
    /// under the write's verdicts: frozen losses for changes that do not
    /// apply, and the changes that do, converted where a raise requires it.
    pub fn part(&self, mut part: WritePart) -> Result<Option<WritePart>, DbError> {
        let (database, schema, header) = (self.database, self.schema, &self.header);
        let admission = self
            .parts
            .get(&part.audience)
            .ok_or(DbError::Invariant { what: "an interpreted part was judged with its write" })?;
        if header.disposition == WriteDisposition::Migration
            && !matches!(admission, PartAdmission::Judged(Interpretation::Captured(_)))
        {
            return Ok(None);
        }
        match admission {
            PartAdmission::Refused | PartAdmission::Ignored(_) => Ok(None),
            PartAdmission::Excluded(version) => {
                // Operations alone have no values to keep, and a table that
                // a migration stopped keeps none of a change (§18.3).
                for change in &part.rows {
                    if self.stopped(&change.row)? {
                        continue;
                    }
                    freeze(
                        database,
                        self.call,
                        schema,
                        header,
                        change,
                        LossCause::Excluded { write: header.position, version: *version },
                    )?;
                }
                Ok((!part.dismissals.is_empty()).then(|| WritePart {
                    rows: Vec::new(),
                    executions: Vec::new(),
                    ..part
                }))
            }
            PartAdmission::Judged(converts) => {
                // Verdicts are decided on the original changes; a change that
                // does not apply stays frozen in its original shape and never
                // reaches a converter (E13).
                let mut applied = Vec::new();
                for change in std::mem::take(&mut part.rows) {
                    // A table that a migration stopped is the app's own, so no
                    // change made before merges or reaches a converter (§18.3).
                    if self.stopped(&change.row)? || self.left_out.contains(&change.row) {
                        continue;
                    }
                    let verdict = self.verdict(&change.row)?;
                    let cause = match verdict {
                        ChangeVerdict::NotAuthorized(reason) => LossCause::NotAuthorized {
                            write: header.position,
                            reason: reason.clone(),
                        },
                        ChangeVerdict::Dependent(sources) => LossCause::Dependency {
                            write: header.position,
                            sources: sources.clone(),
                        },
                        ChangeVerdict::Applied | ChangeVerdict::Derived(_) => {
                            applied.push(change);
                            continue;
                        }
                        _ => {
                            return Err(DbError::Invariant {
                                what: "a judged change is applied, dependent or unauthorized",
                            })
                        }
                    };
                    freeze(database, self.call, schema, header, &change, cause)?;
                }
                part.rows = applied;
                match converts {
                    Interpretation::Convert(version) => {
                        coven_database_base::received_migration::convert(
                            &schema.conversions,
                            header.schema_version,
                            *version,
                            &mut part,
                        )?
                    }
                    Interpretation::Captured(rows) => {
                        if header.schema_version < *rows {
                            coven_database_base::received_migration::convert(
                                &schema.conversions,
                                header.schema_version,
                                *rows,
                                &mut part,
                            )?;
                        }
                        crate::migrations::captured_changes::project(
                            database,
                            schema,
                            header.schema_version.max(*rows),
                            &mut part,
                        )?
                    }
                    Interpretation::Native => (),
                }
                if !matches!(converts, Interpretation::Captured(_)) {
                    coven_database_domains::judging::download_checks::part(schema, &part)?;
                }
                Ok(Some(part))
            }
        }
    }

    /// Whether coven leaves `row`'s change out: a breaking migration of this
    /// device stopped syncing the table that `row`'s table is now, after the
    /// change was made. That holds once a later migration syncs the table
    /// again, since the records the change was made against are forgotten. A
    /// device on a release that syncs the table sends such changes, and this
    /// device queued some before it migrated. A change of any other table that
    /// the app doesn't declare is refused with `UndeclaredTable`, so the device
    /// passes none by (§18.3, Lean `receives`). A table that the schema lacks
    /// now, such as a dropped one, is not the app's to declare.
    fn stopped(&self, row: &RowId) -> Result<bool, DbError> {
        let current =
            coven_database_base::transaction_constants::schema_version(self.database, self.call)?;
        let written = self.header.schema_version;
        if coven_database_base::source_names::changed_before_stop(
            self.database,
            written,
            &row.table,
            current,
        )? {
            return Ok(true);
        }
        match coven_database_base::source_names::table(self.database, written, &row.table, current)?
        {
            Some(table) if self.schema.local(&table) => Err(DbError::UndeclaredTable { table }),
            _ => Ok(false),
        }
    }

    /// Whether no verdict is given on `row`'s change: coven would judge or keep
    /// its part's changes, and the change is of a table that a migration stopped
    /// after it was made.
    pub fn unjudged(&self, row: &RowId) -> Result<bool, DbError> {
        Ok(matches!(
            self.parts.get(&row.audience),
            Some(PartAdmission::Judged(_) | PartAdmission::Excluded(_))
        ) && self.stopped(row)?)
    }

    /// Whether `row`'s change is accepted: its part is judged, and nothing
    /// refuses the change.
    pub fn accepts(&self, row: &RowId) -> Result<bool, DbError> {
        Ok(match self.parts.get(&row.audience) {
            Some(PartAdmission::Judged(_)) if self.left_out.contains(row) => false,
            Some(PartAdmission::Judged(converts)) => {
                (self.header.disposition != WriteDisposition::Migration
                    || matches!(converts, Interpretation::Captured(_)))
                    && !self.stopped(row)?
                    && self.verdict(row)?.accepted()
            }
            _ => false,
        })
    }

    /// What the judgement decided for `row`'s change.
    pub fn verdict(&self, row: &RowId) -> Result<&ChangeVerdict, DbError> {
        self.verdicts.get(row).ok_or(DbError::Invariant {
            what: "every judged change was staged before its write was judged",
        })
    }
}

/// A change's data sources in role order (§9.5, Lean `Admission.dependencies`):
/// generation, replaced setters, then the further sources its operations used.
pub fn provenance(record: &OriginalRow) -> Provenance<ChangeId> {
    let (generation, setters) = match record {
        OriginalRow::Change(change) => (
            change.sources.generation.clone(),
            change.sources.setters.values().map(|setter| setter.change.clone()).collect(),
        ),
        OriginalRow::Execution(_) => (None, Vec::new()),
    };
    Provenance {
        generation,
        setters,
        execution: record.record().execution().sources.changes().cloned().collect(),
        causes: Vec::new(),
    }
}

/// Every judged change's verdict (Lean `Admission.guard`): dependence on
/// another write's change that doesn't count first, since a check may have read
/// nothing of such a source, then a failed permission check, then dependence on
/// a change of this write that does not survive. `unfounded` are the sources named
/// for a generation that their rows don't have from them, which don't count.
pub fn verdicts(
    database: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    judgement: &coven_database_base::judgement::Judgement,
    sources: BTreeMap<RowId, Provenance<ChangeId>>,
    fixed: &BTreeMap<RowId, ChangeVerdict>,
    unfounded: BTreeSet<ChangeId>,
) -> Result<BTreeMap<RowId, ChangeVerdict>, DbError> {
    let checked = |row: &RowId| {
        judgement
            .rows
            .get(row)
            .ok_or(DbError::Invariant { what: "every staged change of a write is judged" })
    };
    let change = |row: &RowId| ChangeId { write: header.position, row: row.clone() };
    let mut dropped: BTreeSet<ChangeId> = fixed
        .iter()
        .filter(|(_, verdict)| !verdict.accepted())
        .map(|(row, _)| change(row))
        .chain(unfounded)
        .collect();
    let mut asked = BTreeSet::new();
    let mut judged = BTreeMap::new();
    for (row, mut provenance) in sources {
        let checked = checked(&row)?;
        provenance.causes = checked.causes(header.position);
        if checked.check.is_err() {
            dropped.insert(change(&row));
        }
        for source in provenance.sources() {
            if source.write != header.position
                && asked.insert(source.clone())
                && !coven_database_domains::history::past_changes::standing::counts(
                    database, call, header, source,
                )?
            {
                dropped.insert(source.clone());
            }
        }
        judged.insert(change(&row), provenance);
    }
    drop_dependents(&judged, &mut dropped);
    let mut verdicts = BTreeMap::new();
    for (id, provenance) in judged {
        let checked = checked(&id.row)?;
        let past = provenance
            .sources()
            .any(|source| source.write != header.position && dropped.contains(source));
        let verdict = match &checked.check {
            _ if past => ChangeVerdict::Dependent(provenance.dropped_sources(&dropped)),
            Err(reason) => ChangeVerdict::NotAuthorized(reason.clone()),
            Ok(()) if dropped.contains(&id) => {
                ChangeVerdict::Dependent(provenance.dropped_sources(&dropped))
            }
            Ok(()) if checked.derived => ChangeVerdict::Derived(checked.causes(header.position)),
            Ok(()) => ChangeVerdict::Applied,
        };
        verdicts.insert(id.row, verdict);
    }
    Ok(verdicts)
}

/// Keep one original row change as a frozen loss with its written values:
/// new values for an insert or update, old scalar values for a delete.
pub fn freeze(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    change: &RowChange,
    cause: LossCause,
) -> Result<(), DbError> {
    let values = match &change.change.operation {
        Operation::Insert(values) | Operation::Update(values) => values.clone(),
        Operation::Delete => change
            .old
            .iter()
            .map(|(name, value)| {
                (name.clone(), ColumnValue { value: value.clone(), parents: BTreeMap::new() })
            })
            .collect(),
    };
    let loss = coven_format::loss::Loss {
        row: change.row.clone(),
        generation: change.change.generation,
        frozen: false,
        values: coven_format::loss::LossValues::Row(
            values
                .into_iter()
                .map(|(name, value)| (name, coven_merge::Cell { write: header.position, value }))
                .collect(),
        ),
        cause,
    }
    .freeze();
    coven_database_domains::merge::file_protection::keep_loss(database, call, schema, &loss)
}
