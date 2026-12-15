//! The sequence part's test support.

use super::Parts;
use crate::sequence_sync::Sequence;
use coven_crypto::StoreKeyring;
use coven_storage::StorageFailure;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_objects::history::History;

impl Sequence {
    /// The steps of `SequenceSync::pass` that this part and the parts below
    /// it run, in the pass's order.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        Parts {
            history: &self.history,
            sequence: Some(self),
            operations: None,
            keys: None,
            invites: None,
            retention: None,
        }
        .pass()
        .await
    }

    /// Decide this device's slot 1 in its database, as creating the store
    /// does, and rebuild the session from the applied slots as opening does.
    /// Slot 1 makes the creator's private circle, named "Private", whose
    /// first key joins `ring` in this device's custody; it returns that
    /// circle as slot 1 records it.
    pub async fn decide_creation(
        &self,
        name: &str,
        device_name: &str,
        circles: Vec<crate::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        let member = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let circle = crate::NewCircle {
            circle: coven_foundation::id_source::CircleId(self.history.ids.new_id()),
            name: "Private".into(),
            key: coven_foundation::id_source::KeyId(self.history.ids.new_id()),
        };
        let mut ring = ring.clone();
        ring.insert_circle_key(coven_crypto::CircleKey::generate(circle.circle, circle.key)?)?;
        self.history.keys.persist(&ring)?;
        let recorded =
            circle.clone().recorded(&ring, self.history.database.breaking_version().await?)?;
        crate::decide_creation(
            &self.history.database,
            crate::Creation {
                store: self.history.store(),
                name: name.into(),
                device: self.history.device,
                device_name: device_name.into(),
                member: &member,
                person: "Ana".into(),
                circle,
                circles,
                ring: &ring,
            },
        )
        .await?;
        let originals = self.history.database.original_slots().await?;
        let identity = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.history.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let history = History::restore(&originals, self.history.store(), &mut ring, &identity)?;
        let mut session = self.history.lock().await;
        session.applied(history, self.history.database.applied_slot().await?);
        Ok(recorded)
    }
}
