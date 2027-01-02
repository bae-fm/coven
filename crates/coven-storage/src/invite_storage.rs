//! Provider admission and credentials carried together inside an invite code.

use crate::{CloudProvider, S3Credentials, StorageError, StorageFailure, StorageInvitation};
use coven_crypto::{SecretBytes, Signature};
use coven_format::code_fields::{pack, FieldReader};
use coven_foundation::id_source::MemberId;

/// The storage part of format.md D13's invitation. Account credentials are
/// never shared; S3 credentials are the key created specifically for this invite.
#[derive(Clone)]
pub enum InviteStorage {
    /// The recipient signs in to their own provider account.
    Account(StorageInvitation),
    /// The recipient uses the key made for them in the provider console.
    S3 {
        /// The store location to open.
        invitation: StorageInvitation,
        /// The invited member's own key.
        credentials: S3Credentials,
    },
    /// The computer or the storage service that keeps the store lets the
    /// recipient place a request by the statement of the code's maker.
    Kept {
        /// Who keeps the store.
        invitation: StorageInvitation,
        /// The member who made the invite.
        maker: MemberId,
        /// The signature of the maker's [`coven_crypto::CodeStatement`].
        signature: Signature,
    },
}

impl InviteStorage {
    /// Pack the invitation and, on S3, the member's key, or, for a
    /// computer or a storage service that keeps the store, its maker's statement (format.md D13), in
    /// zeroizing storage. An invitation without what its provider needs, or
    /// with another provider's, is refused.
    pub fn encode(&self) -> Result<SecretBytes, StorageError> {
        let (invitation, credentials) = match self {
            Self::Account(invitation) | Self::Kept { invitation, .. } => (invitation, None),
            Self::S3 { invitation, credentials } => (invitation, Some(credentials)),
        };
        let kept = invitation.location().provider().judges_devices();
        if kept != matches!(self, Self::Kept { .. }) {
            return Err(StorageFailure::InvalidConfiguration.with_source(
                "an invite to a store that a computer or a storage service keeps carries its maker's statement; no other invite does",
            ));
        }
        if (invitation.location().provider() == CloudProvider::S3) != credentials.is_some() {
            return Err(StorageFailure::InvalidConfiguration
                .with_source("an S3 invite carries the member's key; no other invite does"));
        }
        let shared = matches!(
            invitation.location().provider(),
            CloudProvider::Dropbox | CloudProvider::OneDrive
        );
        if shared != invitation.account().is_some() {
            return Err(StorageFailure::InvalidConfiguration.with_source(
                "a Dropbox or OneDrive invite names the account it was shared with; no other does",
            ));
        }
        if let Some(credentials) = credentials {
            credentials.validate()?;
        }
        Ok(pack(|out| {
            invitation.pack(out)?;
            match self {
                Self::Account(_) => Ok(()),
                Self::S3 { credentials, .. } => credentials.pack(out),
                Self::Kept { maker, signature, .. } => {
                    out.bytes(maker.0.as_bytes())?;
                    out.bytes(signature.as_bytes())
                }
            }
        })?)
    }
    /// Decode a packed payload after checking the enclosing invitation: the
    /// location's provider says what follows it.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let mut input = FieldReader::new(bytes)?;
        let invitation = StorageInvitation::unpack(&mut input)?;
        let storage = match invitation.location().provider() {
            CloudProvider::S3 => {
                Self::S3 { invitation, credentials: S3Credentials::unpack(&mut input)? }
            }
            CloudProvider::Dropbox | CloudProvider::OneDrive | CloudProvider::CloudKit => {
                Self::Account(invitation)
            }
            CloudProvider::OwnComputer | CloudProvider::StorageService => Self::Kept {
                invitation,
                maker: MemberId(uuid::Uuid::from_bytes(input.bytes()?)),
                signature: Signature::from_bytes(input.bytes()?),
            },
        };
        input.finish()?;
        Ok(storage)
    }
}

#[cfg(test)]
#[path = "invite_storage_tests.rs"]
mod tests;
