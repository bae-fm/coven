//! One registered service: independent entries for each store, and the
//! device secrets that belong to no store (E1, E11).

use super::app_secrets::{self, SecretsOwner};
use super::platform::NativeKeychain;
use super::{KeyError, KeyMaterial, PersonRestoreCode};
use crate::{MaterialError, MemberIdentity, SecretBytes, SecretText, StoreKeyring};
use coven_foundation::id_source::{DeviceId, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use std::{
    marker::PhantomData,
    sync::{Arc, Mutex},
};

fn validate_service(name: &str) -> Result<(), KeyError> {
    if name.is_empty() || name.contains('\0') {
        return Err(KeyError::InvalidServiceName);
    }
    Ok(())
}

const DEVICE_ID_ENTRY: &str = "device-id";
const CREDENTIALS_ENTRY: &str = "storage-credentials";
const INVITE_CODE_ENTRY: &str = "invite-code";
const SETUP_CREDENTIALS_ENTRY: &str = "setup-credentials";
const DROPBOX_FOLDER_CREDENTIALS_ENTRY: &str = "dropbox-folder-credentials";
const RESTORE_RECORD_ENTRY: &str = "restore-record";
const REPLACEMENT_RECORD_ENTRY: &str = "replacement-record";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum EntryScope {
    /// This device's own entries, which never leave it.
    DeviceOnly,
    /// The person's entries, which reach their next devices: iCloud Keychain
    /// carries them to every device on the person's Apple account, and Block
    /// Store gives an Android phone's to a phone set up from it.
    Person,
}

pub(crate) trait KeychainBackend: std::any::Any + Send + Sync {
    fn read(
        &self,
        scope: EntryScope,
        service: &str,
        account: &str,
    ) -> Result<Option<SecretBytes>, KeyError>;
    fn write(
        &self,
        scope: EntryScope,
        service: &str,
        account: &str,
        bytes: &[u8],
    ) -> Result<(), KeyError>;
    fn delete(&self, scope: EntryScope, service: &str, account: &str) -> Result<(), KeyError>;
    fn person_restore_codes(&self, service: &str) -> Result<Vec<(StoreId, SecretBytes)>, KeyError>;
    /// Every keychain group's copy of one person entry.
    fn person_copies(&self, service: &str, account: &str) -> Result<Vec<SecretBytes>, KeyError>;
    /// Leave exactly one copy of a person entry, holding `bytes`: write the
    /// first group's copy, or a new entry when there is none, then delete the
    /// other groups' copies. A failure part way leaves more than one copy.
    fn replace_person_entry(
        &self,
        service: &str,
        account: &str,
        bytes: &[u8],
    ) -> Result<(), KeyError>;
    fn supports_person_entries(&self) -> bool;
    /// The most bytes a person entry's value may take, or `None` when the
    /// backend sets no limit a restore code could reach.
    fn person_value_limit(&self, service: &str, account: &str) -> Option<usize>;
    /// Whether each write of a person entry chooses again whether it goes to
    /// a cloud backup, as Block Store's does.
    fn person_backup_follows_writes(&self) -> bool;
}

/// The OS keychain capability, constructed only at a composition root.
/// It never exposes native entries or its underlying credential store.
pub struct Keychain {
    name: String,
    backend: Box<dyn KeychainBackend>,
    /// Serializes updates of the app's secret name lists (D.6).
    secret_names: Mutex<()>,
}

impl Keychain {
    /// The OS keychain, every key and secret kept under the service `name`
    /// (E1). Call only at a composition root, then inject it; no key is read
    /// here.
    pub fn native(name: impl Into<String>) -> Result<Arc<Self>, KeyError> {
        let name = name.into();
        validate_service(&name)?;
        Ok(Arc::new(Self {
            name,
            backend: Box::new(NativeKeychain::new()?),
            secret_names: Mutex::new(()),
        }))
    }

    /// List this service's saved restore codes without knowing any store ids,
    /// one per store, ordered by store id (§13.1). Apple searches iCloud
    /// Keychain by service; account prefixes are filtered locally because its
    /// keyring API supports exact matches only. Results are limited to the
    /// app's accessible keychain groups; a store more than one of them holds
    /// an entry for is `PersonRestoreCode::Ambiguous`. Block Store gives every
    /// entry the app keeps, and only this service's restore codes are kept. Any read failure fails
    /// the entire call; a missing or unreadable code is never silently omitted.
    /// Keychains with neither iCloud Keychain nor Block Store return `KeyError::Unsupported`.
    pub fn person_restore_codes(&self) -> Result<Vec<(StoreId, PersonRestoreCode)>, KeyError> {
        Ok(by_store(self.backend.person_restore_codes(&self.name)?))
    }

    /// Whether this backend keeps the person's entries: iCloud Keychain on
    /// Apple, Block Store on an Android phone with Google Play services, and
    /// the memory backend on every test platform.
    pub(super) fn supports_person_entries(&self) -> bool {
        self.backend.supports_person_entries()
    }

    /// Whether each write of a person entry chooses again whether it goes to
    /// a cloud backup (§13.1).
    pub(super) fn person_backup_follows_writes(&self) -> bool {
        self.backend.person_backup_follows_writes()
    }

    /// The most bytes the person entry `account` may hold (§13.1).
    pub(super) fn person_value_limit(&self, account: &str) -> Option<usize> {
        self.backend.person_value_limit(&self.name, account)
    }

    /// This device's secret `name`, which belongs to no store, or `None` if
    /// it was never set (E11). A second store on this device reads the same
    /// secret; deleting a store leaves it.
    pub fn device_secret(&self, name: &str) -> Result<Option<String>, KeyError> {
        app_secrets::read(self, SecretsOwner::Device, name)
    }

    /// Keep `value` as this device's secret `name`, in a device-only entry
    /// with no store in its account, under the same access policy as coven's
    /// keys (E11). Coven records the name in this device's secret list before
    /// writing the value, so `delete_device_secrets` finds it; a failure
    /// between the two may leave an extra name, and retrying is safe.
    pub fn set_device_secret(&self, name: &str, value: &str) -> Result<(), KeyError> {
        app_secrets::change(self, SecretsOwner::Device, name, Some(value))
    }

    /// Delete every listed device secret, then the list, without decoding a
    /// value: an app's reset of this device (E11). Absent entries succeed,
    /// so retrying after a failure finishes.
    pub fn delete_device_secrets(&self) -> Result<(), KeyError> {
        app_secrets::delete_all(self, SecretsOwner::Device)
    }

    /// Run `change` on the app's secret name lists, one change at a time in
    /// this process (D.6).
    pub(super) fn changing_secret_names<T>(&self, change: impl FnOnce() -> T) -> T {
        let _guard = lock_unpoisoned(&self.secret_names);
        change()
    }

    pub(super) fn read(
        &self,
        scope: EntryScope,
        account: &str,
    ) -> Result<Option<SecretBytes>, KeyError> {
        self.backend.read(scope, &self.name, account)
    }

    pub(super) fn write(
        &self,
        scope: EntryScope,
        account: &str,
        bytes: &[u8],
    ) -> Result<(), KeyError> {
        self.backend.write(scope, &self.name, account, bytes)
    }

    pub(super) fn delete(&self, scope: EntryScope, account: &str) -> Result<(), KeyError> {
        self.backend.delete(scope, &self.name, account)
    }

    pub(super) fn person_copies(&self, account: &str) -> Result<Vec<SecretBytes>, KeyError> {
        self.backend.person_copies(&self.name, account)
    }

    pub(super) fn replace_person_entry(&self, account: &str, bytes: &[u8]) -> Result<(), KeyError> {
        self.backend.replace_person_entry(&self.name, account, bytes)
    }
}

impl std::fmt::Debug for Keychain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Keychain([REDACTED])")
    }
}

/// One store's entries kept on this device only: its device id, store and
/// member keys, provider credentials, the invite code of a join under way,
/// the record of a restore or a replacement under way and the app's host
/// secrets (§12.4, §13.1, §13.2, §19.3). They
/// never leave the device, so deleting them reaches no other device of the
/// person. Every read, write and deletion here uses the device-only scope; the
/// person's entries belong to [`PersonEntries`](super::PersonEntries).
pub struct StoreKeychain {
    keychain: Arc<Keychain>,
    store: StoreId,
}

impl StoreKeychain {
    /// Bind the injected keychain to one store without reading a key (E1).
    pub fn new(keychain: Arc<Keychain>, store: StoreId) -> Self {
        Self { keychain, store }
    }

    fn account(&self, name: &str) -> String {
        account(name, self.store)
    }
    fn read(&self, name: &str) -> Result<Option<SecretBytes>, KeyError> {
        self.keychain.read(EntryScope::DeviceOnly, &self.account(name))
    }
    fn write(&self, name: &str, bytes: &[u8]) -> Result<(), KeyError> {
        self.keychain.write(EntryScope::DeviceOnly, &self.account(name), bytes)
    }
    fn remove(&self, name: &str) -> Result<(), KeyError> {
        self.keychain.delete(EntryScope::DeviceOnly, &self.account(name))
    }

    /// The installation id, in a device-only entry a backup doesn't carry to
    /// another device (§19.3). Reading it does not unlock any member or store
    /// key.
    #[expect(clippy::map_err_ignore, reason = "a stored device id fails only by not being 8 bytes")]
    pub fn device_id(&self) -> Result<Option<DeviceId>, KeyError> {
        self.read(DEVICE_ID_ENTRY)?
            .map(|bytes| {
                let bytes: [u8; 8] =
                    bytes.as_bytes().try_into().map_err(|_| KeyError::DeviceIdEncoding)?;
                Ok(DeviceId(u64::from_be_bytes(bytes)))
            })
            .transpose()
    }

    /// Keep the installation id in this device's non-restored keychain scope.
    pub fn set_device_id(&self, device: DeviceId) -> Result<(), KeyError> {
        self.write(DEVICE_ID_ENTRY, &device.0.to_be_bytes())
    }

    /// Remove an unpublished installation's entry after creation failed.
    pub fn delete_device_id(&self) -> Result<(), KeyError> {
        self.remove(DEVICE_ID_ENTRY)
    }

    /// Provider-encoded credentials. Public storage settings never contain them.
    pub fn storage_credentials(&self) -> Result<Option<SecretBytes>, KeyError> {
        self.read(CREDENTIALS_ENTRY)
    }

    /// Commit provider-encoded credentials in this device's keychain scope.
    pub fn set_storage_credentials(&self, bytes: &SecretBytes) -> Result<(), KeyError> {
        self.write(CREDENTIALS_ENTRY, bytes.as_bytes())
    }

    /// Remove this device's provider credentials; an absent entry succeeds.
    pub fn delete_storage_credentials(&self) -> Result<(), KeyError> {
        self.remove(CREDENTIALS_ENTRY)
    }

    /// The credentials a storage setup under way connects with, kept apart
    /// from the committed ones until it finishes, so undoing it leaves those
    /// as they were (§11.6, §20.8).
    pub fn setup_credentials(&self) -> Result<Option<SecretBytes>, KeyError> {
        self.read(SETUP_CREDENTIALS_ENTRY)
    }

    /// Keep the credentials of a storage setup about to write to storage.
    pub fn set_setup_credentials(&self, bytes: &SecretBytes) -> Result<(), KeyError> {
        self.write(SETUP_CREDENTIALS_ENTRY, bytes.as_bytes())
    }

    /// Remove a finished, undone or stopped setup's credentials; an absent entry
    /// succeeds.
    pub fn delete_setup_credentials(&self) -> Result<(), KeyError> {
        self.remove(SETUP_CREDENTIALS_ENTRY)
    }

    /// The sign-in that follows the sharing jobs of new Dropbox folders,
    /// kept while Dropbox runs one, so the next open can follow it (§20.3).
    pub fn dropbox_folder_credentials(&self) -> Result<Option<SecretBytes>, KeyError> {
        self.read(DROPBOX_FOLDER_CREDENTIALS_ENTRY)
    }

    /// Keep the sign-in that follows a Dropbox sharing job.
    pub fn set_dropbox_folder_credentials(&self, bytes: &SecretBytes) -> Result<(), KeyError> {
        self.write(DROPBOX_FOLDER_CREDENTIALS_ENTRY, bytes.as_bytes())
    }

    /// Remove that sign-in; an absent entry succeeds.
    pub fn delete_dropbox_folder_credentials(&self) -> Result<(), KeyError> {
        self.remove(DROPBOX_FOLDER_CREDENTIALS_ENTRY)
    }

    /// The invite code of a join under way for this store on this device:
    /// its saved request is encrypted with the code's secret, so resuming
    /// needs the code (§13.2). It is never synced.
    #[expect(
        clippy::map_err_ignore,
        reason = "a saved invite code fails only by not being UTF-8, which Encoding names"
    )]
    pub fn invite_code(&self) -> Result<Option<SecretText>, KeyError> {
        self.read(INVITE_CODE_ENTRY)?
            .map(|bytes| {
                std::str::from_utf8(bytes.as_bytes())
                    .map(|code| SecretText::new(code.to_owned()))
                    .map_err(|_| MaterialError::Encoding.into())
            })
            .transpose()
    }

    /// Keep a join's invite code until the join ends.
    pub fn set_invite_code(&self, code: &SecretText) -> Result<(), KeyError> {
        self.write(INVITE_CODE_ENTRY, code.as_str().as_bytes())
    }

    /// Remove a join's invite code once the join has ended; an absent entry
    /// succeeds.
    pub fn delete_invite_code(&self) -> Result<(), KeyError> {
        self.remove(INVITE_CODE_ENTRY)
    }

    /// The record of a restore under way for this store on this device: the
    /// restore code it loads with and the name it registers the device
    /// under. A restore past its registration finishes from it, so the app
    /// can resume it without the code (§13.1). It is never synced.
    pub fn restore_record(&self) -> Result<Option<(SecretText, String)>, KeyError> {
        self.read_code_record(RESTORE_RECORD_ENTRY)
    }

    /// Keep a restore's record from before it registers the device until the
    /// restore ends: the code, which holds no NUL, then a NUL, then the
    /// device's name.
    pub fn set_restore_record(&self, code: &SecretText, device_name: &str) -> Result<(), KeyError> {
        self.write_code_record(RESTORE_RECORD_ENTRY, code, device_name)
    }

    /// Remove a restore's record once the restore has ended; an absent entry
    /// succeeds.
    pub fn delete_restore_record(&self) -> Result<(), KeyError> {
        self.remove(RESTORE_RECORD_ENTRY)
    }

    /// What a replacement of this device's installation under way keeps to
    /// finish (§19.3): the restore code it loads with and the name it
    /// registers the fresh device under. A replacement past its record
    /// resumes from it with nothing from the app. It is never synced.
    pub fn replacement_record(&self) -> Result<Option<(SecretText, String)>, KeyError> {
        self.read_code_record(REPLACEMENT_RECORD_ENTRY)
    }

    /// Keep a replacement's code and device name from before it registers the
    /// fresh device until it is published or ends, as a restore's record is
    /// kept.
    pub fn set_replacement_record(
        &self,
        code: &SecretText,
        device_name: &str,
    ) -> Result<(), KeyError> {
        self.write_code_record(REPLACEMENT_RECORD_ENTRY, code, device_name)
    }

    /// Remove a replacement's record once it has been published or has ended;
    /// an absent entry succeeds.
    pub fn delete_replacement_record(&self) -> Result<(), KeyError> {
        self.remove(REPLACEMENT_RECORD_ENTRY)
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "a code record fails only by its layout, which Encoding names"
    )]
    fn read_code_record(&self, entry: &str) -> Result<Option<(SecretText, String)>, KeyError> {
        self.read(entry)?
            .map(|bytes| {
                let text = std::str::from_utf8(bytes.as_bytes())
                    .map_err(|_| KeyError::from(MaterialError::Encoding))?;
                let (code, name) = text.split_once('\0').ok_or(MaterialError::Encoding)?;
                Ok((SecretText::new(code.to_owned()), name.to_owned()))
            })
            .transpose()
    }

    fn write_code_record(
        &self,
        entry: &str,
        code: &SecretText,
        device_name: &str,
    ) -> Result<(), KeyError> {
        if code.as_str().contains('\0') {
            return Err(MaterialError::Encoding.into());
        }
        let record = SecretText::new(format!("{}\0{device_name}", code.as_str()));
        self.write(entry, record.as_str().as_bytes())
    }

    /// Remove this device's entries for the store, including all recorded host
    /// secrets, without opening the database or decoding the values. Delete
    /// listed secrets before the list, then coven's other entries. The person's
    /// restore code and S3 key stay: they serve the person's next devices
    /// (§13.1), and so do this device's own secrets, which belong to no store.
    /// The caller holds the store's deletion lock; repeating after a failure
    /// is safe, including absent listed entries.
    pub fn delete_device_entries(&self) -> Result<(), KeyError> {
        app_secrets::delete_all(&self.keychain, self.secrets())?;
        for name in [
            StoreKeyring::ENTRY,
            MemberIdentity::ENTRY,
            DEVICE_ID_ENTRY,
            CREDENTIALS_ENTRY,
            SETUP_CREDENTIALS_ENTRY,
            DROPBOX_FOLDER_CREDENTIALS_ENTRY,
            INVITE_CODE_ENTRY,
            RESTORE_RECORD_ENTRY,
            REPLACEMENT_RECORD_ENTRY,
        ] {
            self.remove(name)?;
        }
        Ok(())
    }

    fn secrets(&self) -> SecretsOwner {
        SecretsOwner::Store(self.store)
    }

    /// Records the name in a device-only keychain list before writing the value
    /// to its own entry. Arbitrary names are encoded into native account names;
    /// each value retains the platform's per-entry size limit. A failed write
    /// may leave an extra name, so deletion can always find every saved secret.
    /// The caller holds the store's writer lock; this capability serializes updates.
    pub fn set_host_secret(&self, name: &str, value: &str) -> Result<(), KeyError> {
        app_secrets::change(&self.keychain, self.secrets(), name, Some(value))
    }

    /// The app secret, or `None` if it was never set (E11).
    pub fn host_secret(&self, name: &str) -> Result<Option<String>, KeyError> {
        app_secrets::read(&self.keychain, self.secrets(), name)
    }

    /// Removes the secret before its recorded name (E11); absent entries succeed.
    /// Failure can leave an extra name; retrying is safe. The caller holds the
    /// store's writer lock.
    pub fn delete_host_secret(&self, name: &str) -> Result<(), KeyError> {
        app_secrets::change(&self.keychain, self.secrets(), name, None)
    }
}

impl std::fmt::Debug for StoreKeychain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoreKeychain([REDACTED])")
    }
}

/// The account of one store's entry `name`, in device-only and person
/// entries alike: `<name>:<store>`.
pub(super) fn account(name: &str, store: StoreId) -> String {
    format!("{name}:{store}")
}

/// OS keychain custody for `StoreKeyring` or `MemberIdentity`, built at a composition root.
pub struct KeyringCustody<T> {
    keychain: Arc<StoreKeychain>,
    material: PhantomData<fn() -> T>,
}

impl<T> KeyringCustody<T> {
    /// Retain the injected store keychain; construction reads no key (E1).
    pub fn new(keychain: Arc<StoreKeychain>) -> Self {
        Self { keychain, material: PhantomData }
    }
    pub(crate) fn read(&self, name: &str) -> Result<Option<SecretBytes>, KeyError> {
        self.keychain.read(name)
    }
    pub(crate) fn write(&self, name: &str, bytes: &[u8]) -> Result<(), KeyError> {
        self.keychain.write(name, bytes)
    }
    pub(crate) fn remove(&self, name: &str) -> Result<(), KeyError> {
        self.keychain.remove(name)
    }
}

impl<T> std::fmt::Debug for KeyringCustody<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeyringCustody([REDACTED])")
    }
}

/// Group the restore codes a search found by store, ordered by store id. A
/// store found more than once is ambiguous: no copy is the store's code.
fn by_store(codes: Vec<(StoreId, SecretBytes)>) -> Vec<(StoreId, PersonRestoreCode)> {
    let mut stores = std::collections::BTreeMap::new();
    for (store, code) in codes {
        stores
            .entry(store)
            .and_modify(|found| {
                tracing::warn!(%store, "more than one keychain group holds a restore code");
                *found = PersonRestoreCode::Ambiguous;
            })
            .or_insert(PersonRestoreCode::Saved(code));
    }
    stores.into_iter().collect()
}

#[cfg(test)]
#[path = "keychain_tests.rs"]
mod tests;

#[cfg(any(test, feature = "in-memory-keychain"))]
#[path = "keychain_test_utils.rs"]
mod test_utils;
#[cfg(any(test, feature = "in-memory-keychain"))]
pub use test_utils::{KeychainEntries, StoreDeviceEntries};
