//! The person's restore code as iCloud Keychain or Block Store saves it, with
//! the store's name and, where a computer keeps the store, that computer's
//! address list, as their devices last saw them (§13.1).

use coven_crypto::{
    custody::{KeyError, PersonEntries, PersonRestoreCode, RestoreCodeChange},
    ComputerKey, MaterialError, MemberIdentity, SecretBytes,
};
use coven_database::StoreState;
use coven_format::codes::{KeychainRestoreCode, RestoreCode};
use coven_foundation::id_source::StoreId;
use coven_merge::Slot;
use coven_storage::{AddressList, RestoreStorage, StorageConfig, StorageError};
use coven_sync_base::SyncError;

/// This member's restore code from the applied `state`: their stable id and
/// the held pair it binds now, the store id and `storage` (§13.1).
pub fn member_code(
    state: &coven_database::StoreState,
    identity: &MemberIdentity,
    storage: &RestoreStorage,
) -> Result<RestoreCode, SyncError> {
    let store = state.store.as_ref().ok_or(SyncError::NoStorage)?;
    let current = state
        .active_member(&identity.member())
        .ok_or(SyncError::Removed(coven_database::Removal::Member))?
        .keys;
    // A kept self-replacement's candidate is current before custody
    // installs it; a retired pair never is.
    let selected = identity
        .activate(&current)
        .ok_or_else(|| SyncError::keys_replaced(state, identity.member()))?;
    Ok(RestoreCode {
        store: store.id,
        member: identity.member(),
        member_keys: selected.keys().clone(),
        storage: storage.encode()?,
    })
}

/// The store's name as this device has it, and the slot that set it: 1 for
/// creation, otherwise the rename's. Of two names, the later slot's is newer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedName {
    /// The store's name.
    pub name: String,
    /// The slot that set it.
    pub named_at: Slot,
}

impl SavedName {
    /// The name in `store`'s identity, as its applied state holds it.
    pub fn of(store: &coven_database::StoreIdentity) -> Self {
        Self { name: store.name.clone(), named_at: store.named_at }
    }
}

/// Save `code`, with this device's name or the entry's when that is newer
/// (§13.1). The code is this device's to save; an entry it can't read, or
/// one for another store, is replaced.
pub fn save(person: &PersonEntries, code: &RestoreCode, name: &SavedName) -> Result<(), SyncError> {
    person.change_restore_code(|saved| {
        let newer = match saved {
            Some(PersonRestoreCode::Saved(bytes)) => {
                KeychainRestoreCode::from_bytes(bytes.as_bytes()).ok()
            }
            None | Some(PersonRestoreCode::Ambiguous) => None,
        }
        .filter(|saved| saved.code.store == code.store && saved.named_at > name.named_at);
        let (label, named_at) = match &newer {
            Some(saved) => (saved.name.as_str(), saved.named_at),
            None => (name.name.as_str(), name.named_at),
        };
        Ok::<_, SyncError>(RestoreCodeChange::Write(encode(person, label, named_at, code)?))
    })
}

/// Rewrite the entry's name when `name` is newer, keeping the code the entry
/// holds: only setup, joining, restoring, resetting and member-key replacement
/// save a code over a readable one (§13.1). An absent entry stays absent, so a
/// forgotten entry stays forgotten.
///
/// This device has the store open, so it holds the store's current code and
/// name. An entry it can't read (another format, another store's code, or a
/// copy in more than one keychain group) is replaced with `current`'s code
/// under `name`, as one copy. When `current` gives no code, because this
/// device's keys were replaced, the store has no location, or the member was
/// removed, the entry stays as it is. A keychain failure fails the call.
pub fn follow_name<E: From<KeyError>>(
    person: &PersonEntries,
    name: &SavedName,
    current: impl FnOnce() -> Result<Option<RestoreCode>, E>,
) -> Result<(), E> {
    if !person.supported() {
        return Ok(());
    }
    person.change_restore_code(|saved| {
        let read = match saved {
            None => return Ok(RestoreCodeChange::Keep),
            Some(PersonRestoreCode::Saved(bytes)) => {
                read_saved_code(person.store(), bytes.as_bytes())
            }
            Some(PersonRestoreCode::Ambiguous) => Err(UnreadableSavedCode::Ambiguous),
        };
        let saved = match read {
            Ok((saved, _)) => saved,
            Err(reason) => {
                let Some(code) = current()? else {
                    tracing::warn!(
                        ?reason,
                        "keeping an unreadable saved restore code: this device holds no current code"
                    );
                    return Ok(RestoreCodeChange::Keep);
                };
                tracing::warn!(?reason, "replacing an unreadable saved restore code");
                let bytes = encode(person, &name.name, name.named_at, &code)?;
                return Ok(RestoreCodeChange::Write(bytes));
            }
        };
        if saved.named_at >= name.named_at {
            return Ok(RestoreCodeChange::Keep);
        }
        tracing::debug!(
            from = saved.named_at.get(),
            to = name.named_at.get(),
            "rewriting the saved restore code's store name"
        );
        let bytes = with_name(person, &name.name, name.named_at, &saved.code)?;
        Ok(RestoreCodeChange::Write(bytes))
    })
}

/// Rewrite the address list in the entry's code when `list`, which the
/// computer with the key `computer` told, takes the place of the entry's
/// (§13.1). The entry keeps its name and its code's member keys, which another
/// device can have replaced since this one last synced. An absent entry stays
/// absent, and so does one that this device can't read or that names another
/// computer: [`follow_name`] replaces the unreadable one as the store opens.
pub fn follow_addresses(
    person: &PersonEntries,
    computer: ComputerKey,
    list: &AddressList,
) -> Result<(), SyncError> {
    if !person.supported() {
        return Ok(());
    }
    person.change_restore_code(|saved| {
        let Some(PersonRestoreCode::Saved(bytes)) = saved else {
            return Ok(RestoreCodeChange::Keep);
        };
        // The reading logs why an entry can't be read.
        let Ok((saved, location)) = read_saved_code(person.store(), bytes.as_bytes()) else {
            return Ok(RestoreCodeChange::Keep);
        };
        let StorageConfig::OwnComputer { key, addresses } = location else {
            return Ok(RestoreCodeChange::Keep);
        };
        if key != computer || addresses.is_some_and(|known| !list.replaces(&known)) {
            return Ok(RestoreCodeChange::Keep);
        }
        let location = StorageConfig::OwnComputer { key, addresses: Some(list.clone()) };
        let storage = RestoreStorage::location_only(location).encode()?;
        let code = RestoreCode { storage, ..saved.code };
        let rewritten = encode(person, &saved.name, saved.named_at, &code)?;
        if rewritten.as_bytes() == bytes.as_bytes() {
            // The entry has no room for more of the list.
            return Ok(RestoreCodeChange::Keep);
        }
        tracing::debug!(number = list.number(), "rewriting the saved restore code's addresses");
        Ok(RestoreCodeChange::Write(rewritten))
    })
}

/// The address list in the entry's code, where the entry names the computer with
/// the key `computer` and has one. None for an entry that is absent or that this
/// device can't read.
pub fn saved_addresses(
    person: &PersonEntries,
    computer: ComputerKey,
) -> Result<Option<AddressList>, SyncError> {
    let mut saved = None;
    if person.supported() {
        person.change_restore_code(|entry| {
            if let Some(PersonRestoreCode::Saved(bytes)) = entry {
                saved = match read_saved_code(person.store(), bytes.as_bytes()) {
                    Ok((_, StorageConfig::OwnComputer { key, addresses })) if key == computer => {
                        addresses
                    }
                    // The reading logs why an entry can't be read.
                    _ => None,
                };
            }
            Ok::<_, SyncError>(RestoreCodeChange::Keep)
        })?;
    }
    Ok(saved)
}

/// The code a device with the store open saves in place of an unreadable
/// entry (§13.1), or `None` when it holds no current code: the store has no
/// location or identity, custody holds no member pair, the member was
/// removed, or another device replaced the keys this device holds.
pub fn replacement_code(
    state: &StoreState,
    identity: Option<&MemberIdentity>,
    location: Option<&StorageConfig>,
) -> Result<Option<RestoreCode>, SyncError> {
    let (Some(identity), Some(location)) = (identity, location) else {
        return Ok(None);
    };
    let storage = RestoreStorage::location_only(location.clone());
    match member_code(state, identity, &storage) {
        Ok(code) => Ok(Some(code)),
        Err(
            SyncError::NoStorage | SyncError::Removed(_) | SyncError::MemberKeysReplaced { .. },
        ) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Why a saved entry can't be restored from. Listing shows it, with its
/// store id, so the person can forget it (§13.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnreadableSavedCode {
    /// Not a saved restore code coven reads: saved in another format, such as
    /// a bare restore code from before entries carried the store's name, or
    /// damaged. Includes a code whose storage part doesn't decode or
    /// carries an S3 key.
    Format,
    /// The code of another store than the one its account names.
    OtherStore,
    /// More than one of the app's keychain groups holds an entry for the
    /// store, so reading it by store id could give either.
    Ambiguous,
}

/// Read a saved entry for `store`, and its code's location.
pub fn read_saved_code(
    store: StoreId,
    bytes: &[u8],
) -> Result<(KeychainRestoreCode, StorageConfig), UnreadableSavedCode> {
    let saved = KeychainRestoreCode::from_bytes(bytes).map_err(|error| {
        tracing::warn!(%store, %error, "saved restore code does not decode");
        UnreadableSavedCode::Format
    })?;
    if saved.code.store != store {
        tracing::warn!(%store, other = %saved.code.store, "saved restore code names another store");
        return Err(UnreadableSavedCode::OtherStore);
    }
    let storage = RestoreStorage::decode(saved.code.storage.as_bytes()).map_err(|error| {
        tracing::warn!(%store, %error, "saved restore code's location does not decode");
        UnreadableSavedCode::Format
    })?;
    // The S3 key is its own entry beside the code, which carries none.
    if storage.s3_key().is_some() {
        tracing::warn!(%store, "saved restore code carries an S3 key");
        return Err(UnreadableSavedCode::Format);
    }
    Ok((saved, storage.location))
}

/// `code` with the shorter address list of a code that a person sees, or
/// `None` where its location has none to shorten.
fn with_short_list(code: &RestoreCode) -> Result<Option<RestoreCode>, StorageError> {
    let location = RestoreStorage::decode(code.storage.as_bytes())?.location;
    let short = location.for_code();
    if short == location {
        return Ok(None);
    }
    Ok(Some(RestoreCode {
        store: code.store,
        member: code.member,
        member_keys: code.member_keys.clone(),
        storage: RestoreStorage::location_only(short).encode()?,
    }))
}

/// The most bytes that one character of a name takes. An entry keeps room for
/// them, so a later name needs no change of its code.
const ONE_CHARACTER: usize = 4;

/// An entry with these parts, whatever its length.
#[expect(
    clippy::map_err_ignore,
    reason = "the encoder fails only on a name past its bound, on a storage part that no location packs to, or on memory: Encoding"
)]
fn entry(name: &str, named_at: Slot, code: &RestoreCode) -> Result<SecretBytes, KeyError> {
    let bytes = KeychainRestoreCode::encode(name, named_at, code)
        .map_err(|_| KeyError::from(MaterialError::Encoding))?;
    Ok(SecretBytes::new(bytes.to_vec()))
}

/// The saved entry's bytes for `code` under `name`. Where the keychain limits
/// an entry, as Block Store does, the address list of a computer that keeps the
/// store leaves out what a code for a person leaves out, and then the name is
/// shortened.
#[expect(
    clippy::map_err_ignore,
    reason = "the code's own storage part decodes, and its shorter one packs: Encoding"
)]
fn encode(
    person: &PersonEntries,
    name: &str,
    named_at: Slot,
    code: &RestoreCode,
) -> Result<SecretBytes, KeyError> {
    let whole = entry(name, named_at, code)?;
    let Some(limit) = person.restore_code_limit() else { return Ok(whole) };
    if whole.as_bytes().len() + ONE_CHARACTER.saturating_sub(name.len()) <= limit {
        return Ok(whole);
    }
    let short = with_short_list(code).map_err(|_| KeyError::from(MaterialError::Encoding))?;
    with_name(person, name, named_at, short.as_ref().unwrap_or(code))
}

/// The saved entry's bytes for `code`, as it is, under `name`. Where the
/// keychain limits an entry, a name too long to fit is saved shortened, cut at
/// a character boundary: the name only labels the entry, and restore finds the
/// store by its id (§13.1). A code that doesn't fit even with a one-character
/// name fails with `SavedEntryTooLarge`.
fn with_name(
    person: &PersonEntries,
    name: &str,
    named_at: Slot,
    code: &RestoreCode,
) -> Result<SecretBytes, KeyError> {
    let whole = entry(name, named_at, code)?;
    let length = whole.as_bytes().len();
    let Some(limit) = person.restore_code_limit().filter(|limit| length > *limit) else {
        return Ok(whole);
    };
    let room = limit.checked_sub(length - name.len()).ok_or(KeyError::SavedEntryTooLarge)?;
    let shortened = &name[..name.floor_char_boundary(room)];
    if shortened.is_empty() {
        return Err(KeyError::SavedEntryTooLarge);
    }
    tracing::info!(
        from = name.len(),
        to = shortened.len(),
        "saving the store's name shortened to fit the entry"
    );
    entry(shortened, named_at, code)
}

#[cfg(test)]
#[path = "saved_code_tests.rs"]
mod tests;
