//! What a rebuild of a circle below the store's version reads from storage
//! (§16.6, §18.3; `Retention.RebuildKept`, `CircleRaise.rebuilt_body_from_kept`).

use crate::history::History;
use coven_format::{
    admin::SnapshotId,
    sequence::{Purpose, SnapshotAnnouncement},
};
use coven_merge::{Audience, Slot};
use std::collections::BTreeSet;

/// The store history one circle's rebuild starts from and replays.
pub struct RebuildRead {
    /// The store's newest ordinary announcement at a version of at most the
    /// circle's: its slot and coverage. None when history holds none, when
    /// the rebuild starts empty and `first` stays at the first slot.
    pub snapshot: Option<(Slot, u64)>,
    /// The bodies of the store's raises and resets after the snapshot's
    /// coverage. A rebuild of several steps goes on from the body of the raise
    /// to the version that a step reached.
    pub replay: Vec<SnapshotId>,
}

impl RebuildRead {
    /// The first kept slot may be no later than this: the slot after the
    /// snapshot's coverage, or the first slot with none.
    pub fn cap(&self) -> Slot {
        match self.snapshot {
            Some((_, covers)) => Slot::new(covers + 1).expect("a slot follows a coverage"),
            None => Slot::FIRST,
        }
    }
}

/// The snapshots one circle's rebuild loads, and how far it reads the store.
pub struct RebuildStarts {
    /// The circle's newest snapshot covering at most the input slot; None
    /// when the circle starts empty, and always for the store's own rebuild.
    pub circle: Option<SnapshotAnnouncement>,
    /// The store's newest snapshot, ordinary or the replayed body of a reset,
    /// at a version of at most the circle's, covering at most `store_through`
    /// and the input slot; None when the store starts empty.
    pub store: Option<SnapshotAnnouncement>,
    /// The last slot whose store parts the rebuild's first step reads: the slot
    /// before the store's raise past the circle's version (§16.6, §18.3).
    pub store_through: u64,
}

impl History {
    /// The last slot at which the store's rows can be at breaking `version`: the
    /// one before the store's first raise past it. A raise's number counts additions
    /// too, so it is past `version` when one of the app's `breaking` versions is
    /// between them.
    pub fn store_through(&self, version: u32, breaking: &[u32]) -> u64 {
        let past = |number: u32| breaking.iter().any(|next| version < *next && *next <= number);
        self.boundaries
            .iter()
            .filter_map(|coverage| match &coverage.boundary {
                coven_database::Boundary::SchemaChange(raise)
                    if raise.snapshot.audience == Audience::Store && past(raise.number) =>
                {
                    Some(raise.entry.get() - 1)
                }
                _ => None,
            })
            .min()
            .unwrap_or(u64::MAX)
    }

    /// The newest raise or reset of the store to breaking `version` before slot
    /// `before`, whose body has the store's rows at that version. A rebuild
    /// whose step reached `version` goes on from it (§18.3).
    pub fn store_body(
        &self,
        version: u32,
        breaking: &[u32],
        before: Slot,
    ) -> Option<SnapshotAnnouncement> {
        let through = before.get() - 1;
        self.announcements
            .iter()
            .filter(|(_, announcement)| {
                announcement.snapshot.audience == Audience::Store
                    && announcement.purpose != Purpose::Ordinary
                    && announcement.breaking_version == version
                    && announcement.covers <= through
                    && self
                        .usable_at(announcement, through.min(self.store_through(version, breaking)))
            })
            .max_by_key(|(slot, announcement)| (announcement.covers, **slot))
            .map(|(_, announcement)| announcement.clone())
    }

    /// What the rebuild of `audience`, at breaking `version`, loads to reach the
    /// end of slot `input`, the one before its first marker's. `breaking` has the
    /// versions of the app's breaking migrations.
    pub fn rebuild_starts(
        &self,
        audience: &Audience,
        version: u32,
        breaking: &[u32],
        input: u64,
    ) -> RebuildStarts {
        let store_through = self.store_through(version, breaking);
        let newest = |audience: &Audience, through: u64| {
            self.announcements
                .iter()
                .filter(|(_, announcement)| {
                    announcement.snapshot.audience == *audience
                        && announcement.covers <= through
                        && announcement.breaking_version <= version
                        && self.usable_at(announcement, through)
                })
                .max_by_key(|(slot, announcement)| (announcement.covers, **slot))
                .map(|(_, announcement)| announcement.clone())
        };
        RebuildStarts {
            // The store's own rebuild has only the store's start.
            circle: (*audience != Audience::Store).then(|| newest(audience, input)).flatten(),
            store: newest(&Audience::Store, store_through.min(input)),
            store_through,
        }
    }

    /// Each circle that isn't deleted and is below the store's version, with
    /// what a member who starts reading it rebuilds it from.
    pub fn rebuild_reads(&self) -> Vec<RebuildRead> {
        let store = self.state.reached(&Audience::Store);
        let mut reads = Vec::new();
        for circle in self.state.circles.keys().copied() {
            let audience = Audience::Circle(circle);
            let version = self.state.reached(&audience);
            if self.state.circle_deletions.contains_key(&circle) || version >= store {
                continue;
            }
            let snapshot = self
                .announcements
                .iter()
                .rev()
                .filter(|(_, announcement)| {
                    announcement.snapshot.audience == Audience::Store
                        && announcement.purpose == Purpose::Ordinary
                        && announcement.breaking_version <= version
                })
                .map(|(slot, announcement)| (*slot, announcement.covers))
                .next();
            let after = snapshot.map_or(0, |(_, covers)| covers);
            let replay = self
                .boundaries
                .iter()
                .filter(|coverage| {
                    coverage.boundary.snapshot().audience == Audience::Store
                        && coverage.boundary.entry().get() > after
                })
                .map(|coverage| coverage.boundary.snapshot().clone())
                .collect();
            reads.push(RebuildRead { snapshot, replay });
        }
        reads
    }

    /// The announcements rebuilds start from, which are never forgotten.
    pub(crate) fn rebuild_announcements(&self) -> BTreeSet<Slot> {
        self.rebuild_reads().into_iter().filter_map(|read| read.snapshot.map(|s| s.0)).collect()
    }
}

#[cfg(test)]
#[path = "history_rebuild_tests.rs"]
mod tests;
