use super::*;
use coven_foundation::id_source::{KeyId, StoreId};
use coven_merge::Audience;
use coven_storage::ObjectPath;

use coven_sync::{DamagedObject, PendingRecord, PendingSubject, Refusal};
use std::num::NonZeroU64;

/// A slot whose key this computer lacks, on the first reading that meets it.
fn lacks_key() -> SyncError {
    SyncError::KeyUnavailable { audience: Audience::Store, key: KeyId(uuid::Uuid::from_u128(1)) }
}

/// `error`, or the record of the blocked slot that a later reading gives.
fn check(error: SyncError, expected: bool) {
    let slot = NonZeroU64::new(3).unwrap();
    let record = PendingRecord {
        subject: PendingSubject::Slot(slot.into()),
        reason: error.pending_reason(CloudProvider::OwnComputer),
        cause: None,
    };
    assert_eq!(halts(&error), expected, "{error:?}");
    assert_eq!(halts(&SyncError::Pending(Box::new(record))), expected, "{error:?}");
}

/// A slot that waits for its key's copy, or that no device can read, halts the
/// computer there. It goes on serving.
#[test]
fn a_slot_that_cannot_be_applied_halts_the_reading() {
    check(lacks_key(), true);
    let store = StoreId(uuid::Uuid::from_u128(2));
    let path = ObjectPath::slot(store, NonZeroU64::new(3).unwrap());
    let failure = Refusal::Parse { cause: None };
    check(SyncError::Damaged(DamagedObject { path: path.as_str().into(), failure }), true);
}

/// A folder that can't be read, and a record that can't be kept, fail the
/// reading.
#[test]
fn a_disk_that_fails_halts_nothing() {
    check(SyncError::Storage(StorageFailure::File.into()), false);
    check(SyncError::NoStorage, false);
    check(SyncError::cleanup(lacks_key(), SyncError::NoStorage), false);
}
