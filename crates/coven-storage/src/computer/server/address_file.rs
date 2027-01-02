//! The file in the store's storage folder with the address list that this
//! computer tells (Appendix E.13): a restart, a reset and a restore in place
//! go on from its number.

use crate::computer::AddressList;
use crate::providers::own_computer_error;
use crate::transfer::with_cleanup;
use crate::{StorageError, StorageFailure};
use coven_foundation::files::{KeptStorage, KeptStorageError};
use coven_foundation::id_source::IdSourceRef;
use coven_foundation::task::blocking_completing;

const NAME: &str = ".coven-addresses";

/// More bytes than any list takes as JSON.
const LONGEST: u64 = 64 * 1024;

/// The highest number of a list that this computer takes from a device. Adding
/// one per change never reaches it, and above it there are as many numbers
/// left: no device can use them up by what it says.
const HIGHEST_KNOWN: u64 = u64::MAX / 2;

/// The list to tell where the app gives what `given` says: the saved one while
/// it says the same, and otherwise `given` with the next number. Where a device
/// that has `known` would drop that list, as after the folder was restored from
/// a backup, the list has the number after `known`'s (`SavedName.outnumber`).
/// A list that isn't the saved one is saved before this returns it.
pub(super) async fn numbered(
    storage: &KeptStorage,
    ids: &IdSourceRef,
    given: AddressList,
    known: Option<AddressList>,
) -> Result<AddressList, StorageError> {
    let (storage, staged) = (storage.clone(), ids.new_id().to_string());
    let bugs = storage.bugs().clone();
    blocking_completing("save the computer's address list", bugs, move || {
        let saved = saved_addresses(&storage)?;
        let mut list = match &saved {
            Some(saved) if saved.says_what(&given) => saved.clone(),
            Some(saved) => given.numbered(saved.number() + 1),
            None => given.numbered(1),
        };
        if let Some(known) = known.filter(|known| known.number() <= HIGHEST_KNOWN) {
            if !list.is_heard_over(&known) {
                list = list.numbered(known.number() + 1);
            }
        }
        if saved.as_ref() != Some(&list) {
            write(&storage, &staged, &list)?;
            tracing::info!(number = list.number(), "this computer saved its address list");
        }
        Ok(list)
    })
    .await
    .unwrap_or_else(|failed| Err(failed.into()))
}

/// The saved list. One that can't be read is a failure: it shows a damaged
/// folder, which the person hears of.
pub(crate) fn saved_addresses(storage: &KeptStorage) -> Result<Option<AddressList>, StorageError> {
    let Some(file) = storage.with_files(|files| files.open(NAME))? else {
        return Ok(None);
    };
    let damaged = |source: Box<dyn std::error::Error + Send + Sync>| {
        own_computer_error(StorageFailure::Protocol, source)
    };
    if file.size() > LONGEST {
        return Err(damaged("the computer's address list is longer than any is".into()));
    }
    let bytes = file.read_at(0, file.size() as usize).map_err(KeptStorageError::Read)?;
    serde_json::from_slice(&bytes).map(Some).map_err(|error| damaged(error.into()))
}

fn write(storage: &KeptStorage, staged: &str, list: &AddressList) -> Result<(), StorageError> {
    let bytes = serde_json::to_vec(list)
        .map_err(|error| own_computer_error(StorageFailure::Encoding, error))?;
    let file = storage.with_files(|files| files.stage(staged))?;
    let written = storage.write_at(&file, 0, &bytes).and_then(|()| storage.flush_file(&file));
    if let Err(error) = written {
        return with_cleanup(Err(error.into()), file.discard().map_err(StorageError::from));
    }
    Ok(storage.with_files(|files| files.publish_over(file, NAME))?)
}
