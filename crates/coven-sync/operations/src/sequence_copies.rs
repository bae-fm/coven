//! Key copies sent beside an operation's entry, in an admission's slot and on
//! their own (§12.1, §13.2).

use crate::{operations_facet::sequence_operations::Request, Operations};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_format::{
    admin::StoreChange,
    sealed_key::{CopyBox, KeyCopyPrefix},
};
use coven_merge::Audience;
use coven_sync_base::SyncError;
use coven_sync_history::Session;
use serde::{Deserialize, Serialize};

/// An approved join request's admission, as its operation journals it: the
/// entry, and the member's own copy of the circle key it introduces, exactly
/// as the request carried it, so the one claim, and every retry of it, sends
/// the bytes the request held (§13.2). The approving device never holds that
/// key.
#[derive(Clone, Serialize, Deserialize)]
pub struct ApprovedAdmission {
    #[serde(with = "change")]
    pub(crate) change: StoreChange,
    #[serde(with = "route")]
    own_routing: KeyCopyPrefix,
    own_sealed: Vec<u8>,
}

impl ApprovedAdmission {
    /// An admission of `change` with the member's own box `own`.
    pub fn new(change: StoreChange, own: CopyBox) -> Self {
        Self { change, own_routing: own.routing, own_sealed: own.sealed }
    }

    /// The member's own circle box.
    pub(crate) fn own(&self) -> CopyBox {
        CopyBox { routing: self.own_routing.clone(), sealed: self.own_sealed.clone() }
    }
}

pub(super) mod change {
    use super::*;
    pub(crate) fn serialize<S: serde::Serializer>(
        value: &StoreChange,
        output: S,
    ) -> Result<S::Ok, S::Error> {
        value.encode().map_err(serde::ser::Error::custom)?.serialize(output)
    }
    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        input: D,
    ) -> Result<StoreChange, D::Error> {
        StoreChange::decode(&Vec::<u8>::deserialize(input)?).map_err(serde::de::Error::custom)
    }
}

pub(super) mod route {
    use super::*;
    pub(crate) fn serialize<S: serde::Serializer>(
        value: &KeyCopyPrefix,
        output: S,
    ) -> Result<S::Ok, S::Error> {
        (&value.audience.to_string(), value.key, value.member, value.sealing.as_bytes())
            .serialize(output)
    }
    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        input: D,
    ) -> Result<KeyCopyPrefix, D::Error> {
        let (audience, key, member, sealing): (String, _, _, [u8; 32]) =
            Deserialize::deserialize(input)?;
        let audience: Audience = audience.parse().map_err(serde::de::Error::custom)?;
        Ok(KeyCopyPrefix {
            audience,
            key,
            member,
            sealing: coven_crypto::SealingKey::from_bytes(sealing),
        })
    }
}

impl Operations {
    /// Admit a member as an approved join request does, with the member's
    /// own copy of the circle key the entry introduces, for a test that
    /// admits without a join: the pair `admitting` returns.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn administer_admission(
        &self,
        (change, own): (StoreChange, CopyBox),
    ) -> Result<(), SyncError> {
        self.submit(crate::operations_facet::sequence_operations::Request::Admission(
            ApprovedAdmission::new(change, own),
        ))
        .await
        .map(drop)
    }

    /// Send the older keys this device's member holds to the current members
    /// of those keys' audiences whose current sealing key has no copy of
    /// them, each as an operation of its own (§12.1). Another member's device
    /// may send the same copy meanwhile; two copies of one key to one member
    /// are harmless, so no device waits for another.
    pub async fn send_owed_copies(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        for route in session.history().owed_copies(ring, member.member()) {
            let sends =
                |request: &Request| matches!(request, Request::Copy(owed) if *owed == route);
            // A journaled copy resumes under its own backoff.
            if self.journaled(&sends).await?.is_some() {
                continue;
            }
            let result = self
                .start_request(session, ring, member, Request::Copy(route.clone()), "key copy")
                .await
                .map(drop);
            self.own_work(result, &sends).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sequence_copies_tests.rs"]
mod tests;
