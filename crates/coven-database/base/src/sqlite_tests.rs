use super::*;

/// A new database at `path` holding coven's tables and the app's `schema`,
/// on a connection judged by coven's policy, for a test of one module.
pub(crate) fn app_connection(path: &std::path::Path, schema: &str) -> crate::sqlite::StoreSql {
    let mut connection = coven_tables(path, &[]);
    // In one transaction, so the file is synced once and not once a statement.
    connection.transaction(|db| Ok::<_, crate::DbError>(db.batch(schema)?)).unwrap();
    connection
}

/// A new database at `path` holding coven's tables, on a connection judged by
/// coven's policy for the synced `tables`: a copy of the one the test process
/// makes once.
pub(crate) fn coven_tables(
    path: &std::path::Path,
    tables: &[crate::SyncedTable],
) -> crate::sqlite::StoreSql {
    static MADE: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    let made = MADE.get_or_init(|| {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store.db");
        let mut connection = policy_connection(&path, &[]);
        connection
            .transaction(|db| {
                Ok::<_, crate::DbError>(db.batch(&crate::internal_schema::initial_schema())?)
            })
            .unwrap();
        connection.close().unwrap();
        std::fs::read(path).unwrap()
    });
    std::fs::write(path, made).unwrap();
    policy_connection(path, tables)
}

/// The database at `path`, new and empty when there is none, on a connection
/// judged by coven's policy for the synced `tables`, with the functions the
/// policy's judging calls.
fn policy_connection(
    path: &std::path::Path,
    tables: &[crate::SyncedTable],
) -> crate::sqlite::StoreSql {
    crate::sqlite::StoreSql::open(
        path,
        false,
        crate::app_policy::CovenPolicy::new(tables),
        &crate::SqliteSettings::default(),
        &|setup, policy| policy.register_functions(setup),
    )
    .unwrap()
}

/// A sum past `u64::MAX` carries the running total and the term that did not
/// fit; a sum that fits is the sum.
#[test]
fn add_total_names_the_terms_that_overflow() {
    assert_eq!(add_total("bytes", u64::MAX - 3, 3).unwrap(), u64::MAX);
    let error = add_total("bytes", u64::MAX - 3, 4).unwrap_err();
    assert!(matches!(
        error,
        DbError::TotalTooLarge { field: "bytes", total, addend: 4 } if total == u64::MAX - 3
    ));
}
