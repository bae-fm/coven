//! The storage part of a restore code and of a pairing code (format.md D13).

use crate::{CloudProvider, S3Credentials, StorageConfig, StorageError, StorageFailure};
use coven_crypto::{SecretBytes, Signature};
use coven_format::code_fields::{pack, FieldReader};

/// What a restore code or a pairing code tells a new device about storage:
/// the store's location, and what the code gives the device to reach it with
/// (§13.1). Never OAuth tokens or a share token.
#[derive(Clone)]
pub struct RestoreStorage {
    /// The store's location.
    pub location: StorageConfig,
    /// What goes with the location.
    pub grant: CodeGrant,
}

/// What a code gives a device to reach the store's location with.
#[derive(Clone)]
pub enum CodeGrant {
    /// Nothing: the device signs in, is given a key, or is let in by its
    /// member's pair.
    Nothing,
    /// At an S3 location, the member's key, when the person's own device gives
    /// the one it holds.
    S3Key(S3Credentials),
    /// Where a computer or a storage service keeps the store, the signature of a
    /// pairing code's [`coven_crypto::CodeStatement`].
    Statement(Signature),
}

impl RestoreStorage {
    /// The location with no key: what the code a person writes down, and the
    /// copy saved for the person's next devices, carry (§13.1).
    pub fn location_only(location: StorageConfig) -> Self {
        Self::with_s3_key(location, None)
    }

    /// An S3 location with the member's key, when their own device gives it.
    pub fn with_s3_key(location: StorageConfig, s3_key: Option<S3Credentials>) -> Self {
        Self { location, grant: s3_key.map_or(CodeGrant::Nothing, CodeGrant::S3Key) }
    }

    /// The S3 key that the code carries.
    pub fn s3_key(&self) -> Option<&S3Credentials> {
        match &self.grant {
            CodeGrant::S3Key(key) => Some(key),
            CodeGrant::Nothing | CodeGrant::Statement(_) => None,
        }
    }

    /// Pack the location and then, on S3, whether a key follows and the key,
    /// or, for a computer or a storage service that keeps the store, whether a signature follows
    /// and the signature (format.md D13), in zeroizing storage.
    pub fn encode(&self) -> Result<SecretBytes, StorageError> {
        self.location.validate()?;
        let provider = self.location.provider();
        match (&self.grant, provider) {
            (CodeGrant::Nothing, _) => {}
            (CodeGrant::Statement(_), provider) if provider.judges_devices() => {}
            (CodeGrant::S3Key(key), CloudProvider::S3) => key.validate()?,
            (CodeGrant::S3Key(_) | CodeGrant::Statement(_), _) => {
                return Err(StorageFailure::InvalidConfiguration
                    .with_source("the code's location doesn't take what the code gives with it"))
            }
        }
        Ok(pack(|out| {
            self.location.pack(out)?;
            match &self.grant {
                CodeGrant::S3Key(key) => out.option(Some(key), |out, key| key.pack(out)),
                CodeGrant::Statement(signature) => {
                    out.option(Some(signature), |out, signature| out.bytes(signature.as_bytes()))
                }
                // The other locations have no room for a grant.
                CodeGrant::Nothing => match provider {
                    CloudProvider::S3
                    | CloudProvider::OwnComputer
                    | CloudProvider::StorageService => out.option(None::<()>, |_, ()| Ok(())),
                    CloudProvider::Dropbox | CloudProvider::OneDrive | CloudProvider::CloudKit => {
                        Ok(())
                    }
                },
            }
        })?)
    }

    /// Decode a packed payload, checking the location and any key.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let mut input = FieldReader::new(bytes)?;
        let location = StorageConfig::unpack(&mut input)?;
        let grant = match location.provider() {
            CloudProvider::S3 => input.option(S3Credentials::unpack)?.map(CodeGrant::S3Key),
            CloudProvider::OwnComputer | CloudProvider::StorageService => input
                .option(|input| input.bytes().map(Signature::from_bytes))?
                .map(CodeGrant::Statement),
            CloudProvider::Dropbox | CloudProvider::OneDrive | CloudProvider::CloudKit => None,
        }
        .unwrap_or(CodeGrant::Nothing);
        input.finish()?;
        Ok(Self { location, grant })
    }
}

#[cfg(test)]
#[path = "restore_storage_tests.rs"]
mod tests;
