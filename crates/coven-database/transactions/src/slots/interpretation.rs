//! The received interpretation of authenticated original changes: each
//! part's direct admission by the selected boundaries and the slot cut-off, then every admitted change's permission and data sources (§9.5,
//! §9.6, §14.1, §18.6, §19.4). The original changes keep their kept
//! records (format.md D7.3); only this interpretation reaches the merge.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::own_states::Captured;
use coven_format::{
    loss::LossCause,
    snapshot_rows::ChangeVerdict,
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
}

impl<'a> Interpreter<'a> {
    /// Judge every change of the write's parts in `audiences`, whose original
    /// records the caller has staged. Changes in other parts this device
    /// holds keep the verdicts already recorded for them.
    pub fn new(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a WriteSchema,
        header: &WriteHeader,
        audiences: &[Audience],
        ahead: Option<u32>,
    ) -> Result<Self, DbError> {
        let mut interpreter = Self {
            database,
            call,
            schema,
            header: header.clone(),
            parts: BTreeMap::new(),
            verdicts: BTreeMap::new(),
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
        let authoring = coven_database_domains::judging::judge_view::Authoring::new(
            database,
            call,
            schema,
            header.schema_version,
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
                Some(PartAdmission::Judged(_)) => {
                    if let OriginalRow::Change(change) = &record {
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
                None => {
                    let verdict =
                        coven_database_domains::judging::judge::stored(database, header, &row)?;
                    fixed.insert(row, verdict);
                }
            }
            Ok(())
        })?;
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
        interpreter.verdicts = verdicts(database, header, &judgement, sources, &fixed)?;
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
            PartAdmission::Refused => {
                for row in part.records() {
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        row.row(),
                        &ChangeVerdict::Refused,
                    )?;
                }
                Ok(None)
            }
            PartAdmission::Ignored(entry) => {
                for row in part.records() {
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        row.row(),
                        &ChangeVerdict::Ignored(*entry),
                    )?;
                }
                Ok(None)
            }
            PartAdmission::Excluded(version) => {
                // Operations alone have no values to keep.
                for execution in &part.executions {
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        &execution.row,
                        &ChangeVerdict::Excluded(*version),
                    )?;
                }
                for change in &part.rows {
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        &change.row,
                        &ChangeVerdict::Excluded(*version),
                    )?;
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
                for execution in &part.executions {
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        &execution.row,
                        self.verdict(&execution.row)?,
                    )?;
                }
                // Verdicts are decided on the original changes; a change that
                // does not apply stays frozen in its original shape and never
                // reaches a converter (E13).
                let mut applied = Vec::new();
                for change in std::mem::take(&mut part.rows) {
                    let verdict = self.verdict(&change.row)?;
                    coven_database_domains::history::write_sources::admit(
                        database,
                        self.call,
                        header,
                        &change.row,
                        verdict,
                    )?;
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

    /// What the judgement decided for `row`'s change.
    pub fn verdict(&self, row: &RowId) -> Result<&ChangeVerdict, DbError> {
        self.verdicts.get(row).ok_or(DbError::Invariant {
            what: "every judged change was retained before its write was judged",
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

/// Every judged change's verdict (Lean `Admission.guard`): a failed
/// permission check first, then a fixed admission, then dependence on a
/// change that does not survive.
pub fn verdicts(
    database: &StoreSql,
    header: &WriteHeader,
    judgement: &coven_database_base::judgement::Judgement,
    sources: BTreeMap<RowId, Provenance<ChangeId>>,
    fixed: &BTreeMap<RowId, ChangeVerdict>,
) -> Result<BTreeMap<RowId, ChangeVerdict>, DbError> {
    let checked = |row: &RowId| {
        judgement
            .rows
            .get(row)
            .ok_or(DbError::Invariant { what: "every retained change of a write is judged" })
    };
    let change = |row: &RowId| ChangeId { write: header.position, row: row.clone() };
    let mut dropped: BTreeSet<ChangeId> = fixed
        .iter()
        .filter(|(_, verdict)| !verdict.retained())
        .map(|(row, _)| change(row))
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
                && !coven_database_domains::history::write_sources::retained(
                    database, header, source,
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
        let verdict = match &checked.check {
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
