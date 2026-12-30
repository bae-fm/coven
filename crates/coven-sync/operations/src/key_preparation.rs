//! The key an operation prepares in custody before its first step: the
//! journal names it, and custody holds it only once the history accepts the
//! entry that introduces it (§12.4).
use crate::{
    operations_facet::sequence_operations::{
        OperationProgress, OperationStep, Request, SequenceOperation,
    },
    Operations,
};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::OperationRecord;
use coven_format::admin::StoreChange;
use coven_foundation::id_source::{CircleId, KeyId, MemberId};
use coven_merge::Audience;
use coven_sync_base::SyncError;
use coven_sync_history::OperationState;
use coven_sync_history::{next_slot, Session};
use serde::{Deserialize, Serialize};

/// The journal names material in custody; it never carries the material (§12.4).
#[derive(Clone, Serialize, Deserialize)]
pub enum KeyPreparation {
    /// A new circle and its first key, made before its entry.
    Circle {
        /// The circle.
        circle: CircleId,
        /// The circle's name.
        name: String,
        /// The key.
        key: KeyId,
    },
    /// A new key for an audience.
    Rotation {
        /// The audience whose key changes.
        #[serde(with = "coven_sync_base::pending_encoding::audience")]
        audience: Audience,
        /// The key.
        key: KeyId,
    },
    /// Removing `member` from `circle` with the circle's replacement key
    /// (§15.8): the removal entry introduces it.
    CircleRemoval {
        /// The circle.
        circle: CircleId,
        /// The member the key replaces for.
        member: MemberId,
        /// The key.
        key: KeyId,
    },
}

impl KeyPreparation {
    pub(crate) fn kind(&self) -> coven_sync_base::OperationKind {
        match self {
            Self::Circle { .. } => coven_sync_base::OperationKind::CreateCircle,
            Self::Rotation { .. } => coven_sync_base::OperationKind::RotateKey,
            Self::CircleRemoval { .. } => coven_sync_base::OperationKind::RemoveCircleMember,
        }
    }
}

impl SequenceOperation {
    /// Making a circle with its first key, before its first step: the pass
    /// keeps the key in custody, then claims its copy and its introduction.
    pub fn circle(circle: CircleId, name: String, key: KeyId) -> Self {
        Self {
            request: Request::Key(KeyPreparation::Circle { circle, name, key }),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }
}

impl SequenceOperation {
    /// Removing a circle member with the circle's new key, before its first
    /// step: the pass keeps the key in custody, then claims its copies for the
    /// members who stay and the removal that introduces it.
    pub fn circle_removal(circle: CircleId, member: MemberId, key: KeyId) -> Self {
        Self {
            request: Request::Key(KeyPreparation::CircleRemoval { circle, member, key }),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }
}

impl Operations {
    pub(crate) async fn prepare_audience_key(
        &self,
        session: &Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        record: &OperationRecord,
        target: KeyPreparation,
    ) -> Result<(), SyncError> {
        let (audience, key) = match &target {
            KeyPreparation::Circle { circle, key, .. } => (Audience::Circle(*circle), *key),
            KeyPreparation::Rotation { audience, key } => (audience.clone(), *key),
            KeyPreparation::CircleRemoval { circle, key, .. } => (Audience::Circle(*circle), *key),
        };
        let mut prepared = ring.clone();
        // A crash after custody committed but before the journal advanced
        // reuses that exact key. Before custody committed, nothing used it (§12.4).
        let hash = match audience {
            Audience::Store => {
                if !prepared.store_key_ids().any(|id| id == key) {
                    prepared.insert_store_key(coven_crypto::StoreKey::generate(key)?)?;
                }
                prepared.store_key(key)?.hash()
            }
            Audience::Circle(circle) => {
                if !prepared.circle_key_ids(circle).any(|id| id == key) {
                    prepared.insert_circle_key(coven_crypto::CircleKey::generate(circle, key)?)?;
                }
                prepared.circle_key(circle, key)?.hash()
            }
        };
        let change = match target {
            // The entry records the version this app's newest breaking
            // migration reached; the circle starts at it or at the store's,
            // whichever is later (§15.5).
            KeyPreparation::Circle { circle, name, key } => StoreChange::CreateCircle {
                circle,
                name,
                key,
                key_hash: hash,
                breaking_version: self.database.breaking_version().await?,
            },
            KeyPreparation::Rotation { audience, key } => {
                StoreChange::RotateKey { audience, key, key_hash: hash }
            }
            KeyPreparation::CircleRemoval { circle, member, key } => {
                StoreChange::RemoveCircleMember { circle, member, key, key_hash: hash }
            }
        };
        let progress = match session.history().validate(
            &coven_format::sequence::SlotHeader {
                device: self.device,
                claim: 1,
                author: member.member(),
                after: session.through(),
            },
            next_slot(session.through())?,
            &change,
        ) {
            Ok(_) => {
                self.keys.persist(&prepared)?;
                *ring = prepared;
                OperationProgress::Running(OperationStep::Preparing)
            }
            Err(reason) => OperationProgress::Undo { step: OperationStep::Preparing, reason },
        };
        self.database
            .advance_operation(
                SequenceOperation { request: Request::Change(change), progress }.update(record)?,
            )
            .await?;
        Ok(())
    }
}
