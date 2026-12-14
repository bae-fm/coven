//! The breaking migrations that late writes convert through (§18.5): each
//! step's schemas, names and what it does with an old write.

use crate::migration_names::MigrationMatch;
use crate::schema::Schema;
use crate::{DbError, OldWrites, RowChange};
use coven_format::write::WritePart;
use std::collections::BTreeMap;

pub(crate) struct ReceivedMigration {
    pub(crate) before: Schema,
    pub(crate) after: Schema,
    pub(crate) names: MigrationMatch,
    pub(crate) old_writes: OldWrites,
}

/// The schema a write at `version` was authored under, when a breaking
/// migration since then retained it: additions alone never change an
/// existing table's references, so the next retained one serves.
pub(crate) fn authored(steps: &BTreeMap<u32, ReceivedMigration>, version: u32) -> Option<&Schema> {
    steps
        .range((std::ops::Bound::Excluded(version), std::ops::Bound::Unbounded))
        .next()
        .map(|(_, step)| &step.before)
}

/// Every crossed breaking step needs a converter. Only breaking steps are
/// retained; an empty range passes values unchanged, as proved by the queue
/// model's `Chain.additions_pass_unchanged` and `Chain.chain_available_iff`.
pub(crate) fn available(steps: &BTreeMap<u32, ReceivedMigration>, from: u32, to: u32) -> bool {
    steps
        .range((std::ops::Bound::Excluded(from), std::ops::Bound::Included(to)))
        .all(|(_, step)| matches!(step.old_writes, OldWrites::Convert(_)))
}

pub(crate) fn convert(
    steps: &BTreeMap<u32, ReceivedMigration>,
    from: u32,
    to: u32,
    part: &mut WritePart,
) -> Result<(), DbError> {
    for (_, step) in steps.range((std::ops::Bound::Excluded(from), std::ops::Bound::Included(to))) {
        let OldWrites::Convert(conversion) = &step.old_writes else {
            unreachable!("admission checked old-write policies");
        };
        for row in &mut part.rows {
            let mut change = RowChange::read(row, &step.before)?;
            conversion(&mut change)?;
            *row = change.write(&step.after, &step.names)?;
        }
    }
    part.rows.sort_by(|a, b| a.row.cmp(&b.row));
    Ok(())
}
