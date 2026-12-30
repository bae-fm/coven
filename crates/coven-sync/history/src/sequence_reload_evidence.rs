//! What a reload reads is checked against history and announcements before
//! it is trusted: the floor, and a snapshot's signed prefix.

use super::*;

impl SequenceHistory {
    /// Authenticate `floor` against `history`, which holds the slots
    /// through `through`. The device that wrote the floor may have applied
    /// slots past it, such as the announcement that won the slot a claim
    /// attempted: a copy of the history, with a copy of the keyring, reads
    /// the kept slots through the floor's `at` first, and both copies are
    /// dropped once the floor is checked (§5.1, §16.4).
    pub async fn authenticate_floor_from(
        &self,
        floor: &FloorObject,
        history: &History,
        through: u64,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if floor.header.at <= through {
            return self.authenticate_floor(floor, history, ring, member).await;
        }
        let mut later = history.clone();
        let mut tentative = ring.clone();
        let read = self
            .advance_history(&mut later, None, through, floor.header.at, &mut tentative, member)
            .await?;
        if let Advanced::Missing(slot) = read {
            return Err(self.damaged_slot(slot));
        }
        self.authenticate_floor(floor, &later, &mut tentative, member).await
    }

    /// Check `floor`'s signer and copies against `history`.
    pub async fn authenticate_floor(
        &self,
        floor: &FloorObject,
        history: &History,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        for copy in &floor.copies {
            if copy.slot.get() > floor.header.at {
                return Err(coven_sync_base::write_object::wrong_identity(&ObjectPath::floor(
                    self.store(),
                )));
            }
            snapshot_object::open_routing(copy, self.store(), ring, member)?;
            slot_object::open_bounded(copy.object.clone(), &self.path(copy.slot), ring, history)?;
        }
        let required = history.introduced_through(floor.header.at);
        let mut included = std::collections::BTreeSet::new();
        let mut previous = None;
        for original in &floor.announcements {
            let received = slot_object::open_bounded(
                original.object.clone(),
                &self.path(original.slot),
                ring,
                history,
            )?;
            let SlotBody::Bounded { frame: SlotFrame::Announcement(announcement), .. } =
                received.into_parts().1
            else {
                unreachable!("floor format requires announcements");
            };
            let audience = &announcement.audience;
            if previous.as_ref().is_some_and(|prior| prior >= audience)
                || (previous.is_none() && *audience != Audience::Store)
                || announcement.covers < floor.header.first.get() - 1
                || history.announcements.get(&original.slot) != Some(&announcement)
                || !history.usable_at(&announcement, floor.header.at)
            {
                return Err(coven_sync_base::write_object::wrong_identity(&ObjectPath::floor(
                    self.store(),
                )));
            }
            included.insert(audience.clone());
            previous = Some(audience.clone());
        }
        // The floor names every audience that holds a part or has a snapshot
        // (§16.4). Parts are visible only to the writer's applied slots, so a
        // reader checks what it can: nothing named outside the introduced
        // audiences, and none left out that has an announced snapshot.
        let skipped_snapshot = required.difference(&included).any(|audience| {
            history.announcements.iter().any(|(slot, announced)| {
                slot.get() <= floor.header.at && announced.audience == *audience
            })
        });
        if !included.is_subset(&required) || skipped_snapshot {
            return Err(coven_sync_base::write_object::wrong_identity(&ObjectPath::floor(
                self.store(),
            )));
        }
        floor.authenticate(history)?;
        self.database.forget_slot_inputs_below(floor.header.first).await?;
        Ok(())
    }

    /// The signed prefix of a snapshot's file, checked against its announcement.
    pub async fn snapshot_prefix(
        &self,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
    ) -> Result<SnapshotObject, SyncError> {
        let path = snapshot_object::path(self.store(), &announcement.id(file))?;
        let object =
            SnapshotObject::read_prefix(&self.database, self.storage.as_ref(), &path).await?;
        object.check_announced(self.storage.as_ref(), announcement, file).await?;
        Ok(object)
    }
}

#[cfg(test)]
#[path = "sequence_reload_evidence_tests.rs"]
mod tests;
