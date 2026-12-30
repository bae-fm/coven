//! Authenticated inputs installed at one fixed store slot.
use crate::{BoundaryCoverage, IncomingSlot};
use coven_database_base::StoreState;
use coven_database_domains::OperationUpdate;
use coven_format::admin::{MemberRole, SnapshotFileId, StoreChange};
use coven_foundation::id_source::{CircleId, MemberId};
use coven_merge::{Audience, Slot};
use std::collections::BTreeSet;

/// A member's role, and whether they are removed, from slot `slot` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RoleChange {
    /// The slot of the entry that made it.
    pub slot: Slot,
    /// The member.
    pub member: MemberId,
    /// Their role after it.
    pub role: MemberRole,
    /// Whether they are removed after it.
    pub removed: bool,
}

/// One of the files that a stored snapshot is made of.
pub struct SnapshotInput<R> {
    /// Expected object identity.
    pub id: SnapshotFileId,
    /// Its staged records, from a body that authenticated (§16.2).
    pub input: R,
}

/// One readable audience's starting prefix.
pub enum SnapshotSource<R> {
    /// A stored snapshot selected from authenticated history.
    Stored {
        /// The audience whose snapshot it is.
        audience: Audience,
        /// Its files, in the order in which its announcement names them. They
        /// cover each slot through the snapshot's coverage together.
        files: Vec<SnapshotInput<R>>,
    },
    /// History starts empty after the slot given: slot zero, or a floor's `at`
    /// for a circle the floor leaves unnamed because it holds no part (§16.4).
    Empty(Audience, u64),
    /// Preserve this audience's committed prefix and apply only subsequent slots.
    Current(Audience),
    /// As `Current`, for an audience that has only the first writes of the
    /// applied slot: the reload's slots start with the rest of that slot. A
    /// rebuild migrates between two writes of one slot (§18.3).
    Continued(Audience),
}

impl<R> SnapshotSource<R> {
    /// The stored snapshot that is the one file `id`, staged as `input`.
    pub fn file(id: SnapshotFileId, input: R) -> Self {
        Self::Stored { audience: id.audience.clone(), files: vec![SnapshotInput { id, input }] }
    }
}

/// An audience that a load leaves for its rebuild. `covers` is the slot its
/// rows are counted through: the coverage of the snapshot the load leaves
/// unloaded.
pub enum Unloaded {
    /// The store, whose floor snapshot the load doesn't stage.
    Store {
        /// The slot the store's rows count through.
        covers: u64,
        /// What the snapshot records of its history: its admin, key-copy and
        /// announcement slots and its claims. The load keeps them as it keeps
        /// a staged snapshot's, so that history can be read again after a
        /// reopen (§18.3). Empty where the load keeps the store's history
        /// already.
        history: Vec<coven_format::snapshot::SnapshotRecord>,
    },
    /// A circle.
    Circle {
        /// The circle.
        circle: coven_foundation::id_source::CircleId,
        /// The slot the circle's rows count through.
        covers: u64,
    },
}

impl Unloaded {
    /// The audience left unloaded.
    pub fn audience(&self) -> Audience {
        match self {
            Self::Store { .. } => Audience::Store,
            Self::Circle { circle, .. } => Audience::Circle(*circle),
        }
    }
}

/// Complete checked input for an atomic reload. Sync derives the administrative
/// projection from the original signed history carried by the store snapshot
/// and retained slots. Each readable audience reaches `target` before commit.
pub struct SnapshotReload<R, W> {
    /// The role changes through the target, in slot order: each replayed write
    /// is judged by its author's role just before its slot (§9.6).
    pub roles: Vec<RoleChange>,
    /// Starting snapshot or empty prefix for every readable audience.
    pub snapshots: Vec<SnapshotSource<R>>,
    /// Consecutive slots after the earliest snapshot through the fixed target.
    pub slots: Vec<IncomingSlot<W>>,
    /// Greatest selected coverage or required applied slot when loading began.
    pub target: u64,
    /// Authenticated membership and keys at the target.
    pub state: StoreState,
    /// The circles that the member reads by the latest history the load has,
    /// which can be past the target. The load loads no other circle: the member
    /// has left it, or it is deleted (§15.8).
    pub reads: BTreeSet<CircleId>,
    /// The circles that the member hasn't left by that history: those in
    /// `reads`, and the deleted ones that it was in until their deletion. The
    /// load realizes the raises and resets of these alone.
    pub not_left: BTreeSet<CircleId>,
    /// Provider work required by the authenticated state at the fixed target.
    pub provider_access: Vec<coven_database_domains::ProviderAccessChange>,
    /// Counted admin changes introducing cut-offs, including compacted history.
    pub cutoffs: Vec<(Slot, StoreChange)>,
    /// Activated schema and reset snapshot coverage at the target.
    pub boundaries: Vec<BoundaryCoverage>,
    /// Initiating operation's transition committed with the rows.
    pub operation: Option<OperationUpdate>,
    /// Audiences the slots made readable, or the floor holds, below this
    /// device's breaking version, which have no start here: each is gated and
    /// waits for its rebuild. One in the device's own state waits under the
    /// markers that it has, and one that the device starts to read, or that a
    /// reset replaced, under a marker queued for it once the device is registered
    /// (§18.3).
    pub rebuilds: Vec<Unloaded>,
    /// The member the installation that loads is for.
    pub member: coven_foundation::id_source::MemberId,
    /// Authentication of the snapshots' evidence.
    pub authorship: std::sync::Arc<dyn coven_database_domains::Authorship>,
}
