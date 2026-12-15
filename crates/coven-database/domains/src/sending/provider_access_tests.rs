use crate::sql::connection_setup::tests::coven_tables;
use coven_database_base::DbError;

/// §19.3: a stored access record naming a target with no request is
/// damage, not a query error.
#[test]
fn a_stored_access_record_with_a_target_but_no_request_is_damaged_database() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    sql.batch(
        "INSERT INTO _coven_provider_access(account,intended,granted)
         VALUES('account@example.com',1,0)",
    )
    .unwrap();
    super::damage_target_without_request(&sql);
    let read = super::read(&sql, "account@example.com");
    assert!(matches!(read, Err(DbError::DamagedDatabase)), "{:?}", read.map(|_| ()));
}
