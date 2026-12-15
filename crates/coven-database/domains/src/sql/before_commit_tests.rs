use super::BeforeCommits;
use crate::sql::connection_setup::tests::coven_tables;
use coven_database_base::{DbError, SchemaError};

/// Registering a function that follows `followed`, beside a notes table, is
/// refused with `expected`.
fn refuses_registration(followed: &[&str], expected: SchemaError) {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    sql.batch("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)").unwrap();
    let mut registrations = BeforeCommits::default();
    registrations.register(followed, Box::new(|_| Ok(())));
    let error = super::validate(&sql, &registrations).expect_err("the registration is refused");
    assert!(matches!(&error, DbError::Schema(found) if *found == expected), "{error:?}");
}

#[test]
fn before_commit_registration_requires_a_table() {
    refuses_registration(&[], SchemaError::BeforeCommitNoTables);
}

#[test]
fn before_commit_registration_refuses_an_empty_name() {
    refuses_registration(&[""], SchemaError::BeforeCommitTable { table: "".into() });
}

#[test]
fn before_commit_registration_refuses_an_unknown_table() {
    refuses_registration(&["note"], SchemaError::BeforeCommitTable { table: "note".into() });
}

#[test]
fn before_commit_registration_refuses_a_qualified_name() {
    refuses_registration(
        &["main.notes"],
        SchemaError::BeforeCommitTable { table: "main.notes".into() },
    );
}
