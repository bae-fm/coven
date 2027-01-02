//! The configured location and device credentials used to construct a provider.

use crate::{
    CloudProvider, OwnComputerAccess, StorageConfig, StorageCredentials, StorageError,
    StorageFailure,
};
use coven_crypto::ComputerKey;

/// Connection data used between coven crates; credentials never enter restore codes.
#[derive(Clone)]
pub struct ConnectionCredentials {
    /// The shared store's location.
    pub location: StorageConfig,
    /// Credentials for this member, never persisted in public settings.
    pub credentials: StorageCredentials,
}

impl ConnectionCredentials {
    /// The key of the computer that keeps the store, where that is another one
    /// than this.
    pub fn another_computer(&self) -> Option<ComputerKey> {
        match (&self.location, &self.credentials) {
            (
                StorageConfig::OwnComputer { key, .. },
                StorageCredentials::OwnComputer(OwnComputerAccess::Elsewhere(_)),
            ) => Some(*key),
            _ => None,
        }
    }

    /// Validate both location and credential kind before encoding or connecting.
    pub fn validate(&self) -> Result<(), StorageError> {
        self.location.validate()?;
        match (self.location.provider(), &self.credentials) {
            (CloudProvider::S3, StorageCredentials::S3(keys)) => keys.validate(),
            (
                CloudProvider::Dropbox | CloudProvider::OneDrive,
                StorageCredentials::OAuth(tokens),
            ) if !tokens.access_token.as_str().is_empty() && !tokens.client_id.is_empty() => {
                let required = self.location.oauth_access().expect("OAuth location");
                if tokens.access == required {
                    Ok(())
                } else {
                    Err(StorageFailure::AccessNotGranted { required }.into())
                }
            }
            (CloudProvider::CloudKit, StorageCredentials::CloudKit)
            | (CloudProvider::StorageService, StorageCredentials::StorageService(_)) => Ok(()),
            (CloudProvider::OwnComputer, StorageCredentials::OwnComputer(access)) => {
                match (access, &self.location) {
                    (OwnComputerAccess::Keeping(keys), StorageConfig::OwnComputer { key, .. })
                        if keys.public() != *key =>
                    {
                        Err(StorageFailure::InvalidConfiguration
                            .with_source("the key pair is another computer's"))
                    }
                    _ => Ok(()),
                }
            }
            _ => Err(StorageFailure::InvalidConfiguration
                .with_source("credentials do not match provider")),
        }
    }
}
