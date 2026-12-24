use super::*;
use crate::test_support::coven_connection;

#[test]
fn queued_value_errors_preserve_full_width_lengths() {
    let directory = tempfile::tempdir().unwrap();
    let db = coven_connection(&directory.path().join("store.db"));
    db.set_value_limit(4096);
    assert_eq!(check_value_length(&db, "write plaintext", 4096).unwrap(), 4096);
    for length in [4097, u64::from(u32::MAX) + 1, u64::MAX] {
        let error = check_value_length(&db, "write plaintext", length).unwrap_err();
        let DbError::TooLarge { field, actual, maximum } = error else {
            panic!("expected TooLarge, got {error:?}");
        };
        assert_eq!(field, "write plaintext");
        assert_eq!(actual, length);
        assert_eq!(maximum, 4096u64);
    }
}
