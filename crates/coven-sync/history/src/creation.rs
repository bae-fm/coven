//! A store's slot 1, decided when the store is created (§10.3).

use crate::sequence_history::key_copies::{admission_prefix, required_copies};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{ClaimAttempt, ClaimWork, NewOperation, StoreDatabase};
use coven_format::{
    admin::StoreChange,
    path::ObjectPath,
    sequence::{SlotFrame, SlotHeader},
};
use coven_foundation::id_source::{CircleId, DeviceId, KeyId, StoreId};
use coven_merge::Slot;
use coven_sync_base::{PendingRecord, SyncError};
use coven_sync_objects::{history::History, slot_object};
use std::io::Cursor;
use std::sync::{Arc, Mutex};

/// A circle slot 1 makes, whose first key `ring` holds.
#[derive(Clone, Debug)]
pub struct NewCircle {
    /// The circle's id.
    pub circle: CircleId,
    /// The circle's name.
    pub name: String,
    /// The circle's first key.
    pub key: KeyId,
}

impl NewCircle {
    pub(crate) fn recorded(
        self,
        ring: &StoreKeyring,
        breaking_version: u32,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        Ok(coven_format::admin::NewCircle {
            key_hash: ring.circle_key(self.circle, self.key)?.hash(),
            circle: self.circle,
            name: self.name,
            breaking_version,
            key: self.key,
        })
    }
}

/// What slot 1 sets up: the store, its first admin with her join facts, her
/// first device, the first store key and the circles' first keys `ring`
/// holds.
pub struct Creation<'a> {
    /// The new store's id.
    pub store: StoreId,
    /// The store's name.
    pub name: String,
    /// This installation's device id.
    pub device: DeviceId,
    /// The name of this installation, the first admin's first device.
    pub device_name: String,
    /// The first admin, who signs slot 1.
    pub member: &'a MemberIdentity,
    /// The creator's name, which her devices' joining write reads (§13.2).
    pub person: String,
    /// The creator's private circle, whose only member she is.
    pub circle: NewCircle,
    /// The circles the creator's first write asks for, each with the
    /// creator as its first member.
    pub circles: Vec<NewCircle>,
    /// The custody ring holding the first store key and each circle's first
    /// key, and no other.
    pub ring: &'a StoreKeyring,
}

/// Seal slot 1, journal its exact bytes as this device's attempt at it with
/// the operation that sends it, and apply it, all in `database`. The store is
/// not published yet, so no other device can claim slot 1 first; setup
/// later sends these bytes (§10.3). The creator's copy of each key slot 1
/// introduces rides in its clear prefix, as an admission's copies do (§12.1).
/// Applying slot 1 runs the app's joining write for the creator's device, as
/// an admission's application does for a joiner's (§13.2).
///
/// `journal` makes the operation's row from the change slot 1 carries: the
/// operations part journals the request that sends it, and the parts below
/// that journal nothing of their own.
pub async fn decide_creation(
    database: &StoreDatabase,
    creation: Creation<'_>,
    journal: impl FnOnce(&StoreChange) -> Result<NewOperation, SyncError>,
) -> Result<(), SyncError> {
    let Creation { store, name, device, device_name, member, person, circle, circles, ring } =
        creation;
    let breaking_version = database.breaking_version().await?;
    let made = |new: NewCircle| new.recorded(ring, breaking_version);
    let circle = made(circle)?;
    let circles = circles.into_iter().map(made).collect::<Result<Vec<_>, _>>()?;
    let key =
        ring.store_key_ids().next().ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
    let change = StoreChange::CreateStore {
        store,
        name,
        admin: member.keys().public_keys(),
        key,
        key_hash: ring.store_key(key)?.hash(),
        device_name,
        person,
        circle,
        circles,
    };
    let history = History::default();
    let copies = required_copies(&history, ring, &change, member.member());
    let id = database.start_operation(journal(&change)?).await?;
    let path = ObjectPath::slot(store, Slot::FIRST.into());
    let frame = SlotFrame::Admin(change);
    let sealed = Arc::new(Mutex::new(None));
    let kept = sealed.clone();
    let (held, author, claimed) = (ring.clone(), member.clone(), path.clone());
    database
        .begin_claim(ClaimWork::Operation(id), move |claim| {
            let header = SlotHeader { device, claim, author: author.member(), after: 0 };
            let plaintext = frame.encode(&header, &claimed)?.len();
            let prefix = admission_prefix(&held, &claimed, key, copies, None, plaintext)??;
            let bytes =
                slot_object::seal_bounded(&claimed, &header, &frame, prefix, &held, &author)?;
            *kept.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(bytes.clone());
            Ok::<_, SyncError>(ClaimAttempt {
                membership: None,
                path: claimed.clone(),
                bytes: Cursor::new(bytes),
            })
        })
        .await?;
    let bytes = sealed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .ok_or(coven_database::DbError::Invariant { what: "slot 1 was sealed" })?;
    let mut history = History::default();
    let received = slot_object::open_bounded(bytes, &path, ring, &history)?;
    let incoming = history.consume(received, member.member());
    let applied = database
        .apply_slot::<PendingRecord, _, _>(incoming, member.member(), history.writers(), || Ok(()))
        .await
        .map_err(|error| coven_sync_base::write_object::database_failure(&path, error))?;
    match applied {
        coven_database::ApplyOutcome::Applied => Ok(()),
        _ => Err(coven_database::DbError::Invariant { what: "slot 1 applies whole" }.into()),
    }
}

#[cfg(test)]
#[path = "creation_tests.rs"]
pub(crate) mod tests;
