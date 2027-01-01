//! Resolve the storage credentials a restore uses before it starts.

use super::*;
use coven_crypto::AccessKeys;

/// The credentials for the `storage` of a restore code of `store`. On S3 the
/// key is the one the code carries, or else the one supplied beside it; a
/// code that carries a key takes no second one. For a store that a computer
/// keeps, they are this device's pair (`own_computer_access`).
pub(super) fn restore_connection(
    builder: &CovenBuilder,
    store: StoreId,
    storage: RestoreStorage,
    s3_credentials: Option<S3Credentials>,
) -> Result<(ConnectionCredentials, Option<Arc<SessionSignIn>>), BootstrapError> {
    let carried = storage.s3_key().cloned();
    let location = storage.location;
    let s3_credentials = match (carried, s3_credentials) {
        (Some(_), Some(_)) => {
            return Err(SyncError::from(
                StorageFailure::InvalidConfiguration
                    .with_source("the restore code carries its own S3 key"),
            )
            .into())
        }
        (carried, supplied) => carried.or(supplied),
    };
    let credentials = match (location.provider(), s3_credentials) {
        (CloudProvider::S3, Some(keys)) => StorageCredentials::S3(keys),
        (CloudProvider::S3, None) => {
            return Err(SyncError::from(
                StorageFailure::InvalidConfiguration
                    .with_source("S3 restore requires an access key"),
            )
            .into())
        }
        (_, Some(_)) => {
            return Err(SyncError::from(
                StorageFailure::InvalidConfiguration
                    .with_source("S3 credentials cannot restore another provider"),
            )
            .into())
        }
        (CloudProvider::CloudKit, None) => StorageCredentials::CloudKit,
        (CloudProvider::OwnComputer, None) => {
            StorageCredentials::OwnComputer(own_computer_access(builder, store, &location)?)
        }
        (CloudProvider::Dropbox | CloudProvider::OneDrive, None) => {
            let (data, held) = held_connection(builder, location)?;
            return Ok((data, Some(held)));
        }
    };
    let data = ConnectionCredentials { location, credentials };
    data.validate().map_err(SyncError::from)?;
    Ok((data, None))
}

/// This device's access to `store`, which the computer that `location` names
/// keeps: the pair in this device's custody, or a new access pair. The
/// computer binds no access pair to a device: each connection's statements
/// name the pair it proves (§12.3). A call that ends before it publishes the
/// store keeps no pair.
pub(super) fn own_computer_access(
    builder: &CovenBuilder,
    store: StoreId,
    location: &StorageConfig,
) -> Result<OwnComputerAccess, BootstrapError> {
    let StorageConfig::OwnComputer { key, .. } = location else {
        unreachable!("the location's provider is a computer")
    };
    let held = StoreKeychain::new(builder.keychain()?, store)
        .storage_credentials()?
        .map(|bytes| StorageCredentials::decode(bytes.as_bytes()).map_err(SyncError::from))
        .transpose()?;
    Ok(match OwnComputerAccess::held(held, key) {
        Some(access) => access,
        None => OwnComputerAccess::Elsewhere(AccessKeys::generate().map_err(SyncError::from)?),
    })
}
