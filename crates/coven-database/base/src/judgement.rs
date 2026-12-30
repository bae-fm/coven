//! What judging a write's row changes found (§9.5, §9.6, D5).

use coven_format::loss::AuthorizationFailure;
use coven_format::write_sources::ChangeId;
use coven_merge::{RowId, Slot};
use std::collections::BTreeMap;

/// What this device decided of one row change of a write (§9.5, §14.1, §18.6,
/// §19.4), independently of the losses it leaves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeVerdict {
    /// It entered the merge.
    Applied,
    /// It entered the merge as the exact foreign-key effect of these changes
    /// in its own write: each action's root and intermediate causes, in
    /// execution order (§9.6).
    Derived(Vec<ChangeId>),
    /// It used data that does not survive: these sources, in role order.
    Dependent(Vec<ChangeId>),
    /// It lacked permission: it directly changed another member's owned row,
    /// or was not the exact foreign-key effect of authorized changes (§9.6).
    NotAuthorized(AuthorizationFailure),
    /// A breaking change to this schema version excluded its part (§18.6).
    Excluded(u32),
    /// A kept reset ignored its part: it had not read that entry (§19.4).
    Ignored(Slot),
    /// An earlier removal or credential replacement cut off this write.
    Refused,
}

impl ChangeVerdict {
    /// Whether the change was accepted, so that later changes can build on it.
    pub fn accepted(&self) -> bool {
        matches!(self, Self::Applied | Self::Derived(_))
    }
}

/// One row change's permission check (Lean `Admission.check`) and, for its
/// foreign-key actions, the changes that caused them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checked {
    /// Whether the change passes, and why not.
    pub check: Result<(), AuthorizationFailure>,
    /// For each foreign-key action on the row, in execution order, its own
    /// sequence and the steps that caused it: its root direct change, then
    /// each intermediate action down to its parent, by row and sequence.
    pub actions: Vec<(u32, Vec<(RowId, u32)>)>,
    /// Whether foreign-key actions alone changed the row.
    pub derived: bool,
}

impl Checked {
    /// Every action's causes in execution order, as changes of `write`.
    pub fn causes(&self, write: coven_merge::WriteId) -> Vec<ChangeId> {
        self.actions
            .iter()
            .flat_map(|(_, chain)| chain)
            .map(|(row, _)| ChangeId { write, row: row.clone() })
            .collect()
    }
}

/// Every opened row change's check.
#[derive(Clone)]
pub struct Judgement {
    /// Each row change's check, by row.
    pub rows: BTreeMap<RowId, Checked>,
}
