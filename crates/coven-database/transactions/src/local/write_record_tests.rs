use super::*;
use crate::test_support::AppStore;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_merge::Timestamp;
use std::time::UNIX_EPOCH;

#[test]
fn exhausted_write_numbers_return_an_error_before_timestamp_exhaustion() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)",
    );
    store.in_write(|db, call, _| {
        let device = DeviceId(41);
        // Starting at timestamp zero permits one more timestamp than the
        // positive write-number representation has identities.
        let latest = Timestamp::new(Timestamp::MAX_MILLISECONDS, u16::MAX - 1, device).unwrap();
        let timestamp = coven_format::merge_fields::encode_timestamp(&latest).unwrap();
        coven_database_domains::merge::write_commit::record_write(
            db,
            &timestamp,
            u64::MAX,
            0,
            None,
        );
        let error = changed(db, call, device, UNIX_EPOCH, BTreeMap::new()).unwrap_err();
        assert!(matches!(error, DbError::WriteNumberExhausted));
    });
}
