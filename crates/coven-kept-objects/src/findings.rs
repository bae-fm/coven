//! What this computer has found wrong with the person's originals since the
//! store opened (§20.3). In memory: an opening makes the findings again.

use crate::object::{CheckedChunk, KeptObject};
use coven_format::path::ObjectPath;
use coven_foundation::files::OriginalProblem;
use std::collections::BTreeMap;
use std::path::PathBuf;
use tokio::sync::watch;

/// What is wrong with one original. A check ends only the finding of its own
/// kind: one of the size and time says nothing of a chunk whose bytes failed,
/// which stays found until a read of that chunk matches.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Finding {
    original: PathBuf,
    /// By its opening, its size and its modification time.
    facts: Option<OriginalProblem>,
    /// By the bytes of each of these chunks.
    chunks: BTreeMap<u64, OriginalProblem>,
}

/// An object whose original this computer can't serve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnavailableObject {
    /// The object made from it.
    pub object: ObjectPath,
    /// Where the original was when it was staged.
    pub original: PathBuf,
    /// What is wrong with it.
    pub problem: OriginalProblem,
}

/// The findings of one open store.
pub(crate) struct Findings(watch::Sender<Found>);

/// What was found until now.
#[derive(Default)]
struct Found {
    by_object: BTreeMap<ObjectPath, Finding>,
    /// The store closed, which ends each watch.
    closed: bool,
}

impl Findings {
    pub(crate) fn new() -> Self {
        Self(watch::Sender::new(Found::default()))
    }

    /// A check of the size and time of `object`'s original found `facts`.
    pub(crate) fn checked_facts(&self, object: &KeptObject, facts: Option<OriginalProblem>) {
        self.change(object, |finding| finding.facts = facts);
    }

    /// Reads of chunks of `object`'s original found what `chunks` says.
    pub(crate) fn checked_chunks(&self, object: &KeptObject, chunks: Vec<CheckedChunk>) {
        self.change(object, |finding| {
            for chunk in chunks {
                match chunk.problem {
                    Some(problem) => finding.chunks.insert(chunk.index, problem),
                    None => finding.chunks.remove(&chunk.index),
                };
            }
        });
    }

    fn change(&self, object: &KeptObject, change: impl FnOnce(&mut Finding)) {
        let Some(original) = object.original() else { return };
        self.0.send_if_modified(|found| {
            let findings = &mut found.by_object;
            let before = findings.get(object.path());
            let mut finding = before.cloned().unwrap_or_else(|| Finding {
                original: original.path.clone(),
                facts: None,
                chunks: BTreeMap::new(),
            });
            change(&mut finding);
            let problem = finding.facts.is_some() || !finding.chunks.is_empty();
            if before == problem.then_some(&finding) {
                return false;
            }
            if problem {
                findings.insert(object.path().clone(), finding);
            } else {
                findings.remove(object.path());
            }
            true
        });
    }

    /// The object at `path` is gone, and what was found of its original.
    pub(crate) fn forget(&self, path: &ObjectPath) {
        self.0.send_if_modified(|found| found.by_object.remove(path).is_some());
    }

    /// Whether anything is found wrong with the original of `path`.
    pub(crate) fn has(&self, path: &ObjectPath) -> bool {
        self.0.borrow().by_object.contains_key(path)
    }

    /// The chunks of the original of `path` that failed.
    pub(crate) fn failed_chunks(&self, path: &ObjectPath) -> Vec<u64> {
        let found = self.0.borrow();
        found
            .by_object
            .get(path)
            .map(|finding| finding.chunks.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Each original with a problem, by its path.
    pub(crate) fn unavailable(&self) -> Vec<UnavailableObject> {
        let found = self.0.borrow();
        let mut unavailable: Vec<_> = found
            .by_object
            .iter()
            .filter_map(|(object, finding)| {
                let problem = finding.facts.or_else(|| finding.chunks.values().next().copied())?;
                let original = finding.original.clone();
                Some(UnavailableObject { object: object.clone(), original, problem })
            })
            .collect();
        unavailable.sort_by(|a, b| a.original.cmp(&b.original));
        unavailable
    }

    pub(crate) fn watch(&self) -> OriginalProblemWatch {
        OriginalProblemWatch { found: self.0.subscribe() }
    }

    /// The store closed: each watch ends.
    pub(crate) fn close(&self) {
        self.0.send_modify(|found| found.closed = true);
    }
}

/// Tells when the list of unavailable originals changes.
pub struct OriginalProblemWatch {
    found: watch::Receiver<Found>,
}

impl OriginalProblemWatch {
    /// Wait until the list differs from when this watch was made or last
    /// returned: false once the store closes.
    pub async fn changed(&mut self) -> bool {
        if self.found.borrow().closed {
            return false;
        }
        self.found.changed().await.is_ok() && !self.found.borrow_and_update().closed
    }
}

impl std::fmt::Debug for OriginalProblemWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginalProblemWatch").finish_non_exhaustive()
    }
}
