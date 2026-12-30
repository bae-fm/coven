//! The breaking migrations that late writes convert through (§18.5): each
//! step's schemas, names and what it does with an old write.

use crate::migration_names::MigrationMatch;
use crate::schema::Schema;
use crate::{DbError, OldWrites, RowChange};
use coven_format::write::WritePart;
use std::collections::BTreeMap;

/// One breaking migration as a late write converts through it: its schemas,
/// names and what it does with old writes.
pub struct ReceivedMigration {
    /// The schema before the step.
    pub before: Schema,
    /// The schema after it.
    pub after: Schema,
    /// Where each name after it came from.
    pub names: MigrationMatch,
    /// What it does with a late old write.
    pub old_writes: OldWrites,
}

/// The schema a write at `version` was authored under, when a breaking
/// migration since then retained it: additions alone never change an
/// existing table's references, so the next retained one serves.
pub fn authored(steps: &BTreeMap<u32, ReceivedMigration>, version: u32) -> Option<&Schema> {
    steps
        .range((std::ops::Bound::Excluded(version), std::ops::Bound::Unbounded))
        .next()
        .map(|(_, step)| &step.before)
}

/// Every crossed breaking step needs a converter. Only breaking steps are
/// retained; an empty range passes values unchanged, as proved by the queue
/// model's `Chain.additions_pass_unchanged` and `Chain.chain_available_iff`.
pub fn available(steps: &BTreeMap<u32, ReceivedMigration>, from: u32, to: u32) -> bool {
    steps
        .range((std::ops::Bound::Excluded(from), std::ops::Bound::Included(to)))
        .all(|(_, step)| matches!(step.old_writes, OldWrites::Convert(_)))
}

/// Whether a late write at `version` converts: the first breaking step after it
/// has a converter.
pub fn converts(steps: &BTreeMap<u32, ReceivedMigration>, version: u32) -> bool {
    steps
        .range((std::ops::Bound::Excluded(version), std::ops::Bound::Unbounded))
        .next()
        .is_some_and(|(_, step)| matches!(step.old_writes, OldWrites::Convert(_)))
}

/// Convert `part`, written at version `from`, through each breaking step up to
/// `to`.
pub fn convert(
    steps: &BTreeMap<u32, ReceivedMigration>,
    from: u32,
    to: u32,
    part: &mut WritePart,
) -> Result<(), DbError> {
    for (version, step) in
        steps.range((std::ops::Bound::Excluded(from), std::ops::Bound::Included(to)))
    {
        let OldWrites::Convert(conversion) = &step.old_writes else {
            unreachable!("admission checked old-write policies");
        };
        for row in &mut part.rows {
            let mut change = RowChange::read(row, &step.before)?;
            *row = conversion(&mut change)
                .and_then(|()| change.write(&step.after, &step.names))
                .map_err(|error| DbError::ConversionFailed {
                    version: *version,
                    source: Box::new(error),
                })?;
        }
    }
    part.rows.sort_by(|a, b| a.row.cmp(&b.row));
    Ok(())
}
