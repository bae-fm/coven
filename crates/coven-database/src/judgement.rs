//! What judging a write's row changes found (§9.6, D5).

use coven_format::loss::AuthorizationFailure;
use coven_format::write_sources::ChangeId;
use coven_merge::RowId;
use std::collections::BTreeMap;

/// One row change's permission check (Lean `Admission.check`) and, for its
/// foreign-key actions, the changes that caused them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    /// Whether the change passes, and why not.
    pub(crate) check: Result<(), AuthorizationFailure>,
    /// For each foreign-key action on the row, in execution order, its own
    /// sequence and the steps that caused it: its root direct change, then
    /// each intermediate action down to its parent, by row and sequence.
    pub(crate) actions: Vec<(u32, Vec<(RowId, u32)>)>,
    /// Whether foreign-key actions alone changed the row.
    pub(crate) derived: bool,
}

impl Checked {
    /// Every action's causes in execution order, as changes of `write`.
    pub(crate) fn causes(&self, write: coven_merge::WriteId) -> Vec<ChangeId> {
        self.actions
            .iter()
            .flat_map(|(_, chain)| chain)
            .map(|(row, _)| ChangeId { write, row: row.clone() })
            .collect()
    }
}

/// Every opened row change's check.
#[derive(Clone)]
pub(crate) struct Judgement {
    pub(crate) rows: BTreeMap<RowId, Checked>,
}
