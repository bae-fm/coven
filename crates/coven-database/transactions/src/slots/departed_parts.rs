//! What a write of this device brings into the circles that its member has left,
//! once it lands (coven.md §15.8). No slot's part of such a circle is opened, so
//! the device merges those changes from its own record of the queued write, in
//! the transaction that moves it past the write's slot.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::DbError;
use coven_database_domains::sending::upload;
use coven_database_domains::store::store_state_tables;
use coven_format::{dismissal::WriteFrame, write::WriteHeader, write_stream::PartHeader};
use coven_foundation::id_source::{CircleId, MemberId};
use coven_merge::{Audience, WriteId};
use std::collections::BTreeSet;

/// A queued write of this device that lands in the transaction under way, and
/// the circles that its member reads there.
pub struct Departed {
    write: WriteId,
    reads: BTreeSet<CircleId>,
}

impl Departed {
    /// The landing of `write`, a queued write of this device, whose member reads
    /// the circles `reads`.
    pub fn of(write: WriteId, reads: BTreeSet<CircleId>) -> Self {
        Self { write, reads }
    }

    /// The landing of `write`, which lands now in the next slot, `member`'s,
    /// and hasn't landed before: none unless it is this device's and still
    /// waits in the queue. The current tables say which circles the member
    /// reads.
    pub fn in_the_next_slot(
        db: &StoreSql,
        call: &StoreCall<'_>,
        write: WriteId,
        member: MemberId,
    ) -> Result<Option<Self>, DbError> {
        if call.local_device() != Some(write.device) || upload::queued(db, write)?.is_none() {
            return Ok(None);
        }
        Ok(Some(Self::of(write, store_state_tables::read(db)?.readable_circles(&member))))
    }

    /// The write that lands.
    pub fn write(&self) -> WriteId {
        self.write
    }

    /// Whether `audience` is a circle that the member doesn't read: one it has
    /// left, or a deleted one.
    pub fn from(&self, audience: &Audience) -> bool {
        match audience {
            Audience::Store => false,
            Audience::Circle(circle) => !self.reads.contains(circle),
        }
    }

    /// The write's parts in those circles, in header order.
    pub fn parts<'a>(&'a self, header: &'a [PartHeader]) -> impl Iterator<Item = &'a Audience> {
        header.iter().map(|part| &part.audience).filter(|audience| self.from(audience))
    }
}

/// This device's queued writes that land in a load, and the circles that its
/// member reads there.
pub struct LoadLandings<'a> {
    /// The queued writes that had not landed before the load, which its
    /// snapshots may already record.
    pub writes: BTreeSet<WriteId>,
    /// The circles that the load can load.
    pub reads: &'a BTreeSet<CircleId>,
}

impl LoadLandings<'_> {
    /// The landing of `write`, if it is one of those.
    pub fn departed(&self, write: WriteId) -> Option<Departed> {
        self.writes.contains(&write).then(|| Departed::of(write, self.reads.clone()))
    }
}

/// Hand each frame of the landing write's parts in the circles that `departed`
/// names to `consume`, from the queued record.
pub fn read(
    db: &StoreSql,
    departed: &Departed,
    consume: &mut dyn FnMut(&WriteHeader, &Audience, WriteFrame) -> Result<(), DbError>,
) -> Result<(), DbError> {
    let record = upload::record(db, departed.write)?
        .ok_or(DbError::Invariant { what: "a landing write is still queued" })?;
    for (part, bytes) in record.parts {
        if !departed.from(&part.audience) {
            continue;
        }
        let audience = part.audience.clone();
        upload::part_frames::<DbError>(part, bytes, |frame| {
            consume(&record.header.header, &audience, frame)
        })?;
    }
    Ok(())
}
