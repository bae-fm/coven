//! Historical verification of the original write headers carried by snapshots.

use crate::history::History;
use coven_crypto::{AuthorshipHasher, StoreKeyring};
use coven_database::{AttestingRaise, Authorship, DbError, SnapshotError};
use coven_format::{
    admin::SnapshotFileId, authorship::WriteEvidence, sealed_write::WriteObjectPrefix,
    write_stream::WriteHeaderFrame,
};
use coven_foundation::id_source::{KeyId, StoreId};
use coven_merge::Audience;

/// Checks a snapshot's write evidence against the sequence's history.
pub struct SnapshotAuthorship {
    /// The store the writes belong to.
    pub store: StoreId,
    /// The history that names each write's signer.
    pub history: History,
    /// The keys that open each write's header.
    pub ring: StoreKeyring,
    /// The snapshot a rebuild on this device wrote, which no announcement
    /// names, with what it attests.
    pub rebuilt: Option<(SnapshotFileId, AttestingRaise)>,
}
impl SnapshotAuthorship {
    /// The derived keys of `audience`'s key `key`, if this device holds it.
    pub(crate) fn key(
        &self,
        audience: &Audience,
        key: KeyId,
    ) -> Result<coven_crypto::DerivedKeys, DbError> {
        coven_sync_base::write_seal::held(&self.ring, audience, key)
            .map(|held| held.derive())
            .ok_or_else(|| SnapshotError::KeyUnavailable { audience: audience.clone(), key }.into())
    }
}
impl Authorship for SnapshotAuthorship {
    fn header(&self, evidence: &WriteEvidence) -> Result<WriteHeaderFrame, DbError> {
        let prefix = WriteObjectPrefix::decode(&evidence.prefix)?;
        let identity = coven_format::writes_slot::identity(self.store, evidence.write)?;
        let sealed = WriteObjectPrefix::header_chunk(&evidence.header)?;
        let plaintext = self
            .key(&Audience::Store, prefix.store_key)?
            .open_object_chunk(&identity, &evidence.prefix, 0, 0, sealed)
            .map_err(SnapshotError::Unauthentic)?;
        let header = WriteHeaderFrame::decode(&plaintext)?;
        // The history refuses a signer only as not authorized to write
        // every part the header names.
        let signer =
            self.history.write_signer(&header).map_err(|_refused| SnapshotError::Unauthorized)?;
        signer
            .verify_write_header(
                &identity,
                &evidence.prefix,
                &evidence.header,
                &evidence.roots,
                &coven_crypto::Signature::from_bytes(evidence.signature),
            )
            .map_err(SnapshotError::Unauthentic)?;
        Ok(header)
    }
    fn hasher(&self, audience: &Audience, key: KeyId) -> Result<AuthorshipHasher, DbError> {
        Ok(self.key(audience, key)?.authorship_hasher())
    }
    fn raise(&self, snapshot: &SnapshotFileId) -> Result<Option<AttestingRaise>, DbError> {
        match &self.rebuilt {
            Some((rebuilt, raise)) if rebuilt == snapshot => Ok(Some(*raise)),
            _ => self.history.attesting_raise(snapshot),
        }
    }
}
