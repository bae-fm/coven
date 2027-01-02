use coven_crypto::SecretBytes;
use coven_crypto::SecretText;
use coven_format::code_fields::{FieldReader, FieldWriter};
use serde::{Deserialize, Serialize};

/// This member's S3 credentials, made by an admin in the provider console (§20.10).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Credentials {
    /// The public access key id the admin reads or deletes in the provider console.
    pub access_key_id: String,
    /// The corresponding secret key.
    pub secret_access_key: SecretText,
}

impl S3Credentials {
    /// Encode the key as it is saved beside a saved restore code (§13.1).
    pub fn encode(&self) -> Result<SecretBytes, crate::StorageError> {
        self.validate()?;
        crate::secret_json::encode(self)
    }

    /// Read a key saved beside a saved restore code.
    pub fn decode(bytes: &[u8]) -> Result<Self, crate::StorageError> {
        let keys: Self = crate::secret_json::decode(bytes)?;
        keys.validate()?;
        Ok(keys)
    }

    /// Pack the key into a code's storage part (format.md D13): the key id,
    /// then the secret, each a `text`.
    pub(crate) fn pack(&self, out: &mut FieldWriter) -> Result<(), coven_format::Error> {
        out.text(&self.access_key_id)?;
        out.text(self.secret_access_key.as_str())
    }

    /// Read a key packed by [`Self::pack`]; an empty id or secret is refused.
    pub(crate) fn unpack(input: &mut FieldReader<'_>) -> Result<Self, crate::StorageError> {
        let keys = Self {
            access_key_id: input.text("access key id")?,
            secret_access_key: input.secret_text("secret access key")?,
        };
        keys.validate()?;
        Ok(keys)
    }

    /// Refuse a key whose id or secret is empty: S3 needs both.
    pub fn validate(&self) -> Result<(), crate::StorageError> {
        if self.access_key_id.is_empty() || self.secret_access_key.as_str().is_empty() {
            return Err(crate::StorageFailure::InvalidConfiguration
                .with_source("S3 requires an access key id and secret"));
        }
        Ok(())
    }
}

/// Device sign-in tokens exchanged between provider code and credential custody.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OAuthTokens {
    /// The app client that issued these tokens; refresh must use this client.
    pub client_id: String,
    /// Access confirmed by the provider's token response.
    pub access: crate::OAuthAccess,
    /// The token authorizing requests.
    pub access_token: SecretText,
    /// The token used to obtain a new access token, when issued. The access
    /// token has no local expiry: it is used until the provider rejects it (§20.2).
    pub refresh_token: Option<SecretText>,
}

/// Device credentials committed separately from provider settings.
#[derive(Clone, Serialize, Deserialize)]
pub enum StorageCredentials {
    /// A member's manually created S3 key.
    S3(S3Credentials),
    /// A device's own provider sign-in.
    OAuth(OAuthTokens),
    /// CloudKit uses the Apple account through the built-in native adapter.
    CloudKit,
    /// What this device has for a store that a computer keeps.
    OwnComputer(OwnComputerAccess),
    /// The access pair with which this device signs its requests to a storage
    /// service.
    StorageService(coven_crypto::AccessKeys),
}

/// What a device has for a store that a computer keeps (§20.2).
#[derive(Clone, Serialize, Deserialize)]
pub enum OwnComputerAccess {
    /// This device is the computer that keeps the store: it has the pair
    /// whose public half is the store's location.
    Keeping(coven_crypto::ComputerKeys),
    /// Another device, which connects to that computer with this access pair.
    Elsewhere(coven_crypto::AccessKeys),
}

impl OwnComputerAccess {
    /// This device's access to the store kept at `key`, from the credentials
    /// that its custody has for the store: none before the device made its
    /// access pair.
    pub fn held(
        custody: Option<StorageCredentials>,
        key: &coven_crypto::ComputerKey,
    ) -> Option<Self> {
        match custody {
            Some(StorageCredentials::OwnComputer(Self::Keeping(keys))) => {
                (keys.public() == *key).then_some(Self::Keeping(keys))
            }
            Some(StorageCredentials::OwnComputer(elsewhere)) => Some(elsewhere),
            _ => None,
        }
    }
}

impl StorageCredentials {
    /// Encode for the facade to seal or place in key custody, never in settings.
    pub fn encode(&self) -> Result<SecretBytes, crate::StorageError> {
        crate::secret_json::encode(self)
    }
    /// Decode credentials obtained from device custody.
    pub fn decode(bytes: &[u8]) -> Result<Self, crate::StorageError> {
        crate::secret_json::decode(bytes)
    }
}

#[cfg(test)]
#[path = "credentials_tests.rs"]
mod tests;
