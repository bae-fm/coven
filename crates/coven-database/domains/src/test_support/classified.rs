//! A queued write's steps by row and the causes its judgement found, for a
//! test of how a write's foreign-key actions are told from direct changes.

use super::AppStore;
use coven_database_base::judgement::Judgement;
use coven_format::write::{Step, WriteRecord};
use coven_merge::RowId;
use std::collections::BTreeMap;

/// A queued write's steps by row, and the cause its judgement found for each
/// foreign-key action, by the action's row and sequence. Every other step is
/// direct (§9.6).
pub struct Classified {
    /// Each row's steps.
    pub steps: BTreeMap<RowId, Vec<Step>>,
    /// The cause of each action, by the action's row and sequence.
    pub causes: BTreeMap<(RowId, u32), (RowId, u32)>,
}

impl Classified {
    /// The write `record` and its `judgement`.
    pub fn of((record, judgement): (WriteRecord, Judgement)) -> Self {
        let steps = record
            .parts
            .iter()
            .flat_map(|part| part.records())
            .map(|r| (r.row().clone(), r.execution().steps.clone()))
            .collect();
        let causes = judgement
            .rows
            .iter()
            .flat_map(|(row, checked)| {
                checked.actions.iter().map(move |(sequence, chain)| {
                    ((row.clone(), *sequence), chain.last().unwrap().clone())
                })
            })
            .collect();
        Self { steps, causes }
    }

    /// The last write `store` queued or refused.
    pub fn last(store: &AppStore) -> Self {
        Self::of(store.on_writer(|_, call| call.take_judged().unwrap()))
    }

    /// Each of the row's steps' cause, or `None` for a direct step.
    pub fn origin(&self, row: &RowId) -> Vec<Option<(RowId, u32)>> {
        self.steps[row]
            .iter()
            .map(|step| self.causes.get(&(row.clone(), step.sequence)).cloned())
            .collect()
    }
}
