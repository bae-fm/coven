use crate::DbError;

/// A stored cooldown end the clock can't name is a stored fact that doesn't
/// decode (§19.3), as a stored `last_synced` is.
#[test]
fn a_stored_cooldown_end_before_the_epoch_is_damaged_database() {
    assert!(matches!(crate::stored_time(-1), Err(DbError::DamagedDatabase)));
}
