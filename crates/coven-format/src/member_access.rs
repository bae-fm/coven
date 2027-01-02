//! The storage account carried by member additions and access updates (format.md D6).

use crate::wire::{Decoder, Encoder, Wire};
use crate::Error;
use serde::{Deserialize, Serialize};

/// The longest account or key id member access carries (D6).
pub(crate) const MAX_TEXT: usize = 1024;

/// How a member reaches the store's storage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberAccess {
    /// The member's provider account email.
    ProviderAccount(String),
    /// A member's S3 key, made in the provider's console.
    S3AccessKey {
        /// Public identifier; never the secret access key.
        access_key_id: String,
    },
    /// The member reaches the storage on the computer that keeps the store:
    /// no account and no key stands for them (§20.2).
    KeepingComputer {
        /// The computer's public key, which is the store's location.
        key: coven_crypto::ComputerKey,
    },
    /// The member reaches the storage service that keeps the store by their
    /// pair: no account and no key stands for them (§20.11).
    StorageService,
}

/// `MemberAccess::from_columns` returns this error when a row holds both an
/// account and an S3 key id: a member's access holds only one of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a member's access holds an account or an S3 key id, not both")]
pub struct BothAccesses;

impl MemberAccess {
    /// The access the `account` and `access_key_id` columns of a
    /// `coven_members` row hold, from the columns themselves or from the
    /// text a JSON object of them holds (api.md E4): `None` when both are
    /// NULL, as for the store's creator until Set up storage records theirs,
    /// and for a member of a store that a computer or a storage service keeps.
    pub fn from_columns(
        account: Option<String>,
        access_key_id: Option<String>,
    ) -> Result<Option<Self>, BothAccesses> {
        match (account, access_key_id) {
            (None, None) => Ok(None),
            (Some(account), None) => Ok(Some(Self::ProviderAccount(account))),
            (None, Some(access_key_id)) => Ok(Some(Self::S3AccessKey { access_key_id })),
            (Some(_), Some(_)) => Err(BothAccesses),
        }
    }

    /// Whether both name the same credential: one account, compared without
    /// case or surrounding space, one S3 key id, or the one computer or
    /// storage service that keeps the store.
    pub fn same_credential(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::ProviderAccount(a), Self::ProviderAccount(b)) => Self::same_account(a, b),
            (Self::S3AccessKey { access_key_id: a }, Self::S3AccessKey { access_key_id: b }) => {
                a == b
            }
            (Self::KeepingComputer { key: a }, Self::KeepingComputer { key: b }) => a == b,
            (Self::StorageService, Self::StorageService) => true,
            _ => false,
        }
    }

    /// Whether two provider accounts are one: without case or surrounding space.
    pub fn same_account(a: &str, b: &str) -> bool {
        a.trim().eq_ignore_ascii_case(b.trim())
    }

    /// An account in the one spelling its equal spellings share: trimmed and
    /// lowercase.
    pub fn normalized_account(account: &str) -> String {
        account.trim().to_ascii_lowercase()
    }

    /// Whether both are the same kind of access: provider accounts, S3 keys,
    /// the computer that keeps the store, or the storage service that does.
    pub fn same_kind(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::ProviderAccount(_), Self::ProviderAccount(_))
                | (Self::S3AccessKey { .. }, Self::S3AccessKey { .. })
                | (Self::KeepingComputer { .. }, Self::KeepingComputer { .. })
                | (Self::StorageService, Self::StorageService)
        )
    }
}

fn get_text(input: &mut Decoder<'_>) -> Result<String, Error> {
    crate::wire::get_text(input, MAX_TEXT, "member access")
}

impl Wire for MemberAccess {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        match self {
            Self::ProviderAccount(account) => {
                crate::error::bound(account.len(), MAX_TEXT, "member access")?;
                0u8.put(out)?;
                account.put(out)
            }
            Self::S3AccessKey { access_key_id } => {
                crate::error::bound(access_key_id.len(), MAX_TEXT, "member access")?;
                1u8.put(out)?;
                access_key_id.put(out)
            }
            Self::KeepingComputer { key } => {
                2u8.put(out)?;
                key.put(out)
            }
            Self::StorageService => 3u8.put(out),
        }
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        match u8::get(input)? {
            0 => Ok(Self::ProviderAccount(get_text(input)?)),
            1 => Ok(Self::S3AccessKey { access_key_id: get_text(input)? }),
            2 => Ok(Self::KeepingComputer { key: Wire::get(input)? }),
            3 => Ok(Self::StorageService),
            tag => Err(Error::UnknownTag { field: "member access", tag }),
        }
    }
}

#[cfg(test)]
#[path = "member_access_tests.rs"]
mod tests;
