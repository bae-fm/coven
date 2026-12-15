use crate::sql::connection_setup::tests::coven_tables;
use coven_database_base::{DbError, Namespace, Provenance, SchemaError};

#[test]
fn a_namespace_declared_twice_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let mut sql = coven_tables(&directory.path().join("store.db"));
    let error = super::declare_budgets(
        &mut sql,
        &[
            Namespace::new("files", Provenance::AppProvided, 1),
            Namespace::new("files", Provenance::UserProvided, 2),
        ],
    )
    .unwrap_err();
    assert!(
        matches!(&error, DbError::Schema(SchemaError::DuplicateNamespace { namespace }) if namespace == "files"),
        "{error:?}"
    );
}
