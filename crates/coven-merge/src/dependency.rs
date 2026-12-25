//! The original sources a row change consumed, and the rule that drops a
//! change which used a dropped change's data (§9.5, D5).

use std::collections::{BTreeMap, BTreeSet};

/// The changes one row change used, in role order: the generation source
/// first, then each replaced setter in the authored column order, then the
/// sources its operations used beyond those, then its foreign-key causes in
/// execution order. A source that fills several roles appears once per role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provenance<C> {
    /// The change that established the generation this change advanced.
    pub generation: Option<C>,
    /// The change that set each cell this change replaced.
    pub setters: Vec<C>,
    /// The generation source and replaced setters its operations used that
    /// the net change does not already name (D5 `Execution`).
    pub execution: Vec<C>,
    /// The direct changes and intermediate actions in the same write whose
    /// foreign-key actions produced this change (§9.6).
    pub causes: Vec<C>,
}

impl<C> Provenance<C> {
    /// Every source, in role order, keeping repeats.
    pub fn sources(&self) -> impl Iterator<Item = &C> {
        self.generation.iter().chain(&self.setters).chain(&self.execution).chain(&self.causes)
    }

    /// The sources that are in `dropped`, in role order, keeping repeats
    /// (Lean `DataDependency.droppedSources`).
    pub fn dropped_sources(&self, dropped: &BTreeSet<C>) -> Vec<C>
    where
        C: Ord + Clone,
    {
        self.sources().filter(|source| dropped.contains(source)).cloned().collect()
    }
}

/// Add to `dropped` each of `changes` that used a dropped change's data. The
/// result is a least closure, so a cycle without a dropped source drops
/// nothing.
pub fn drop_dependents<C: Ord + Clone>(
    changes: &BTreeMap<C, Provenance<C>>,
    dropped: &mut BTreeSet<C>,
) {
    loop {
        let mut grew = false;
        for (change, provenance) in changes {
            if !dropped.contains(change) && provenance.sources().any(|s| dropped.contains(s)) {
                dropped.insert(change.clone());
                grew = true;
            }
        }
        if !grew {
            break;
        }
    }
}

#[cfg(test)]
#[path = "dependency_tests.rs"]
mod tests;
