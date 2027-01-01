//! Checked code metadata used by bootstrap (E10).

use coven_format::codes::{InviteAdmits, InviteCode, PairingCode, RestoreCode};
use coven_foundation::id_source::{MemberId, StoreId};
use coven_storage::{
    CloudProvider, InviteStorage, OAuthAccess, RestoreStorage, SharedWith, StorageConfig,
};

/// The three codes that can open a store on a new device.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeKind {
    /// This person's member id and current private pair, store id and
    /// storage location, and on S3 perhaps their key.
    Restore,
    /// A one-time request carrying the chosen member id, initial key,
    /// inviting writer and its published key-copy number; approval is required.
    Invite,
    /// A one-time request from the person's own new device, to a device of
    /// theirs that shows the code; it holds no keys and approval is required.
    Pairing,
}

/// Code metadata safe for presentation before opening the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeInfo {
    /// A restore code reveals no store name before loading.
    Restore(CodeMetadata),
    /// An invite carries the store's name captured when the admin made it
    /// and whether it admits a new person or a member's new keys.
    Invite(InviteInfo),
    /// A pairing code reveals no name either, and holds no keys.
    Pairing(PairingInfo),
}

impl CodeInfo {
    /// The store id, member and provider facts carried by every kind of code.
    pub fn metadata(&self) -> &CodeMetadata {
        match self {
            Self::Restore(metadata)
            | Self::Invite(InviteInfo { metadata, .. })
            | Self::Pairing(PairingInfo { metadata, .. }) => metadata,
        }
    }
}

/// What a pairing code tells before connecting (§13.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairingInfo {
    /// The person's own member id, and the sign-in the new device needs.
    pub metadata: CodeMetadata,
    /// When the pairing ends, by the showing device's clock, to the second:
    /// the new device sends no first request after it.
    pub expires_at: std::time::SystemTime,
}

/// What an invite code tells before connecting: as typed or scanned, and as a
/// join under way saved it (§13.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InviteInfo {
    /// The code's shared metadata, including the sign-in the join needs.
    pub metadata: CodeMetadata,
    /// The store name at invitation creation.
    pub store_name: String,
    /// The inviting admin's name, as their app gave it when it made the
    /// invite, for the joining person's screens to say whom to tell the code
    /// and whom they wait for (§13.2).
    pub inviter: String,
    /// Whether the invite admits a new person, whose join request carries the
    /// name they type, or a member's new keys, whose carries none.
    pub admits: InviteAdmits,
    /// When the invite ends, by the inviting device's clock, to the second:
    /// the joining device sends no first request after it (§13.2).
    pub expires_at: std::time::SystemTime,
    /// On Dropbox and OneDrive, the account the inviting device shared the
    /// folder with: the app can name it before anything connects, and the
    /// join refuses a sign-in to another account (§13.2). None on S3 and
    /// CloudKit.
    pub shared_with: Option<coven_storage::SharedWith>,
}

/// Store, member and provider facts shared by every code kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeMetadata {
    /// The shared store's identity.
    pub store_id: StoreId,
    /// The stable member id every kind of code fixes: the restoring or
    /// pairing person's own, or the one the invite's admin chose (§13).
    pub member: MemberId,
    /// The storage provider.
    pub cloud_provider: CloudProvider,
    /// The code's provider location and account label, without credentials or share tokens.
    pub location: StorageConfig,
    /// The sign-in required by this code; S3 and CloudKit do not use OAuth.
    pub oauth_access: Option<OAuthAccess>,
    /// Whether the code carries an S3 key, so the device asks for none: an S3
    /// invite always does, and so does an S3 pairing's QR code. No restore
    /// code a person sees does (§13.1).
    pub carries_s3_key: bool,
}

/// A malformed code or one intended for the other operation.
#[derive(Clone, Debug, thiserror::Error)]
pub enum CodeError {
    /// Encoding, checksum or provider payload validation failed.
    #[error("invalid restore, invite or pairing code")]
    Invalid,
    /// A valid code names the other operation.
    #[error("expected {expected:?} code, received {actual:?}")]
    WrongKind {
        /// The requested kind.
        expected: CodeKind,
        /// The actual kind.
        actual: CodeKind,
    },
    /// A valid code names another store than the one it is used for: a
    /// restore code for a store being restored in place, or an invite code
    /// saved for another store's join.
    #[error("code is for store {actual}, not {expected}")]
    WrongStore {
        /// The store the code is used for.
        expected: StoreId,
        /// The store the code names.
        actual: StoreId,
    },
    /// A join's person is not the one its invite admits: a name for an
    /// invite that admits a member's new keys, or none for a new person's.
    #[error("invite admits {expected:?}, but the join is for {actual:?}")]
    WrongJoiner {
        /// Who the invite admits.
        expected: InviteAdmits,
        /// Who the join named.
        actual: InviteAdmits,
    },
}

impl CodeError {
    /// A code naming `actual` can be used only for the `expected` store.
    pub fn require_store(expected: StoreId, actual: StoreId) -> Result<(), Self> {
        if actual == expected {
            Ok(())
        } else {
            Err(Self::WrongStore { expected, actual })
        }
    }
}

/// Decode and validate the complete code before returning public metadata.
pub fn decode_code_info(code: &str) -> Result<CodeInfo, CodeError> {
    let (code, location, carries_s3_key, shared_with) = decode(code)?;
    let metadata = |store_id, member| CodeMetadata {
        store_id,
        member,
        cloud_provider: location.provider(),
        oauth_access: location.oauth_access(),
        location,
        carries_s3_key,
    };
    Ok(match code {
        DecodedCode::Restore(code) => CodeInfo::Restore(metadata(code.store, code.member)),
        DecodedCode::Invite(code) => CodeInfo::Invite(InviteInfo {
            metadata: metadata(code.store, code.member),
            store_name: code.name,
            inviter: code.inviter,
            admits: code.admits,
            expires_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(code.expires_at),
            shared_with,
        }),
        DecodedCode::Pairing(code) => CodeInfo::Pairing(PairingInfo {
            metadata: metadata(code.store, code.member),
            expires_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(code.expires_at),
        }),
    })
}

/// A restore code's metadata, or `WrongKind` for an invite or pairing code
/// and `Invalid` for one that doesn't decode.
pub fn decode_restore_info(code: &str) -> Result<CodeMetadata, CodeError> {
    match decode_code_info(code)? {
        CodeInfo::Restore(metadata) => Ok(metadata),
        CodeInfo::Invite(_) => wrong_kind(CodeKind::Restore, CodeKind::Invite),
        CodeInfo::Pairing(_) => wrong_kind(CodeKind::Restore, CodeKind::Pairing),
    }
}

/// What an invite code tells, read before any sign-in: the app signs in with
/// its `metadata.oauth_access`, then calls `join_with_invite`. Refuses the
/// code as that call would: `WrongKind` for a restore or pairing code,
/// `Invalid` for one that doesn't decode.
pub fn decode_invite_info(code: &str) -> Result<InviteInfo, CodeError> {
    match decode_code_info(code)? {
        CodeInfo::Invite(info) => Ok(info),
        CodeInfo::Restore(_) => wrong_kind(CodeKind::Invite, CodeKind::Restore),
        CodeInfo::Pairing(_) => wrong_kind(CodeKind::Invite, CodeKind::Pairing),
    }
}

/// What a pairing code tells, read before any sign-in: the app signs in with
/// its `metadata.oauth_access`, then calls `join_with_pairing`. Refuses the
/// code as that call would: `WrongKind` for a restore or invite code,
/// `Invalid` for one that doesn't decode.
pub fn decode_pairing_info(code: &str) -> Result<PairingInfo, CodeError> {
    match decode_code_info(code)? {
        CodeInfo::Pairing(info) => Ok(info),
        CodeInfo::Restore(_) => wrong_kind(CodeKind::Pairing, CodeKind::Restore),
        CodeInfo::Invite(_) => wrong_kind(CodeKind::Pairing, CodeKind::Invite),
    }
}

/// Decode a restore code for bootstrap, preserving a
/// valid wrong-kind distinction. Its storage part has already been validated.
pub fn read_restore_code(code: &str) -> Result<RestoreCode, CodeError> {
    decode_restore(code).map(|(code, _)| code)
}

/// The sign-in a restore of `store` in place from `code` needs, `None` on S3
/// and CloudKit, read before any sign-in: the app signs in with it, then
/// calls `CovenBuilder::restore_device`. Refuses the code as that call
/// would: `WrongKind` for an invite or pairing code, `WrongStore` for
/// another store's restore code, `Invalid` for one that doesn't decode.
pub fn restore_sign_in(store: StoreId, code: &str) -> Result<Option<OAuthAccess>, CodeError> {
    let (code, location) = decode_restore(code)?;
    CodeError::require_store(store, code.store)?;
    Ok(location.oauth_access())
}

/// A restore code and the storage location it names, or `WrongKind` for
/// another kind of code.
fn decode_restore(code: &str) -> Result<(RestoreCode, StorageConfig), CodeError> {
    match decode(code)? {
        (DecodedCode::Restore(code), location, ..) => Ok((code, location)),
        (DecodedCode::Invite(_), ..) => wrong_kind(CodeKind::Restore, CodeKind::Invite),
        (DecodedCode::Pairing(_), ..) => wrong_kind(CodeKind::Restore, CodeKind::Pairing),
    }
}

/// Decode an invitation for the joining side after validating provider admission.
pub fn read_invite_code(code: &str) -> Result<InviteCode, CodeError> {
    match decode(code)?.0 {
        DecodedCode::Invite(code) => Ok(code),
        DecodedCode::Restore(_) => wrong_kind(CodeKind::Invite, CodeKind::Restore),
        DecodedCode::Pairing(_) => wrong_kind(CodeKind::Invite, CodeKind::Pairing),
    }
}

/// Decode a pairing code for the new device after validating provider admission.
pub fn read_pairing_code(code: &str) -> Result<PairingCode, CodeError> {
    match decode(code)?.0 {
        DecodedCode::Pairing(code) => Ok(code),
        DecodedCode::Restore(_) => wrong_kind(CodeKind::Pairing, CodeKind::Restore),
        DecodedCode::Invite(_) => wrong_kind(CodeKind::Pairing, CodeKind::Invite),
    }
}

fn wrong_kind<T>(expected: CodeKind, actual: CodeKind) -> Result<T, CodeError> {
    Err(CodeError::WrongKind { expected, actual })
}

enum DecodedCode {
    Restore(RestoreCode),
    Invite(InviteCode),
    Pairing(PairingCode),
}

#[expect(
    clippy::map_err_ignore,
    reason = "a code that does not decode is Invalid, whichever field failed"
)]
fn decode(text: &str) -> Result<(DecodedCode, StorageConfig, bool, Option<SharedWith>), CodeError> {
    if text.starts_with(RestoreCode::TEXT_PREFIX) {
        let code = RestoreCode::from_text(text).map_err(|_| CodeError::Invalid)?;
        let storage =
            RestoreStorage::decode(code.storage.as_bytes()).map_err(|_| CodeError::Invalid)?;
        let carries_s3_key = storage.s3_key().is_some();
        Ok((DecodedCode::Restore(code), storage.location, carries_s3_key, None))
    } else if text.starts_with(InviteCode::TEXT_PREFIX) {
        let code = InviteCode::from_text(text).map_err(|_| CodeError::Invalid)?;
        // Decoding checks that an S3 invite, and only one, carries a whole key.
        let (invitation, carries_s3_key) =
            match InviteStorage::decode(code.storage.as_bytes()).map_err(|_| CodeError::Invalid)? {
                InviteStorage::Account(invitation) => (invitation, false),
                InviteStorage::OwnComputer { invitation, .. } => (invitation, false),
                InviteStorage::S3 { invitation, .. } => (invitation, true),
            };
        Ok((
            DecodedCode::Invite(code),
            invitation.location().clone(),
            carries_s3_key,
            invitation.account().cloned(),
        ))
    } else if text.starts_with(PairingCode::TEXT_PREFIX) {
        let code = PairingCode::from_text(text).map_err(|_| CodeError::Invalid)?;
        let storage =
            RestoreStorage::decode(code.storage.as_bytes()).map_err(|_| CodeError::Invalid)?;
        let carries_s3_key = storage.s3_key().is_some();
        Ok((DecodedCode::Pairing(code), storage.location, carries_s3_key, None))
    } else {
        Err(CodeError::Invalid)
    }
}

#[cfg(test)]
#[path = "codes_tests.rs"]
mod tests;
