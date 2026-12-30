//! Per-audience starting slots during one atomic reload.
use crate::{snapshot_error::invalid, DbError};
use coven_merge::{Audience, Slot};
use std::collections::{BTreeMap, BTreeSet};
/// What a rebuild's load is told about the app besides its slots.
#[derive(Clone)]
pub struct Rebuilding {
    /// The last slot whose store parts the rebuild reads.
    pub store_through: u64,
    /// The versions of the app's breaking migrations, which the rebuild's
    /// database, at an older version, doesn't know.
    pub breaking: Vec<u32>,
    /// This device's changes of the store that the store refused, which the
    /// rebuild leaves out.
    pub left_out: Vec<coven_format::write_sources::ChangeId>,
}
/// Which slot each audience's loaded snapshot covers, while a load or rebuild
/// runs.
pub struct SnapshotCoverage {
    audiences: BTreeMap<Audience, u64>,
    /// The slot the load applies through.
    pub target: u64,
    /// A rebuild's: what it reads of the store, and the breaking versions a
    /// write above its database's version is kept as a lost value for, not
    /// waited for (§18.3).
    rebuilding: Option<Rebuilding>,
    /// The earliest slot an audience left for its rebuild is counted from: the
    /// slots start after it, though none of that audience's parts are read.
    gated_from: Option<u64>,
}
impl SnapshotCoverage {
    /// The coverage of a load up to slot `target`.
    pub fn new(target: u64) -> Self {
        Self { audiences: BTreeMap::new(), target, rebuilding: None, gated_from: None }
    }
    /// An audience left for its rebuild, whose rows count through `covers`.
    pub fn gated(&mut self, covers: u64) -> Result<(), DbError> {
        if covers > self.target {
            return Err(invalid("snapshot coverage exceeds reload target"));
        }
        self.gated_from = Some(self.gated_from.map_or(covers, |from| from.min(covers)));
        Ok(())
    }
    /// The coverage of a rebuild, which reads the store only through slot
    /// `rebuilding.store_through`: its rows after the store's raise past the
    /// circle's version are rows the circle's version can't hold (§18.3).
    pub fn rebuilding(target: u64, rebuilding: Rebuilding) -> Self {
        Self { rebuilding: Some(rebuilding), ..Self::new(target) }
    }
    /// The breaking version a write at schema `version` above the rebuild's
    /// database needs, which its changes are kept as lost values for: the
    /// newest breaking migration of the app at or below `version`. None for a
    /// load that isn't a rebuild.
    pub fn needed(&self, version: u32) -> Option<u32> {
        let rebuilding = self.rebuilding.as_ref()?;
        rebuilding.breaking.iter().copied().filter(|breaking| *breaking <= version).max()
    }
    /// The rows whose change by `write` a rebuild leaves out.
    pub fn left_out(&self, write: coven_merge::WriteId) -> BTreeSet<coven_merge::RowId> {
        self.rebuilding
            .iter()
            .flat_map(|rebuilding| &rebuilding.left_out)
            .filter(|change| change.write == write)
            .map(|change| change.row.clone())
            .collect()
    }
    /// Whether an audience's snapshot covers slots before the target.
    pub fn is_rebuild(&self) -> bool {
        self.rebuilding.is_some()
    }
    /// Record that `audience`'s snapshot covers slot `covers`.
    pub fn loaded(&mut self, audience: Audience, covers: u64) -> Result<(), DbError> {
        if covers > self.target {
            return Err(invalid("snapshot coverage exceeds reload target"));
        }
        if self.audiences.insert(audience, covers).is_some() {
            return Err(invalid("reload repeats an audience"));
        }
        Ok(())
    }
    /// The first slot to apply after the loaded snapshots.
    pub fn first(&self) -> Result<u64, DbError> {
        self.audiences
            .values()
            .copied()
            .chain(self.gated_from)
            .min()
            .ok_or_else(|| invalid("reload has no audiences"))
    }
    /// Whether `slot` is still to apply to `audience`.
    pub fn needs(&self, audience: &Audience, slot: Slot) -> bool {
        if *audience == Audience::Store
            && self.rebuilding.as_ref().is_some_and(|r| slot.get() > r.store_through)
        {
            return false;
        }
        self.audiences.get(audience).is_some_and(|covers| *covers < slot.get())
    }
}
