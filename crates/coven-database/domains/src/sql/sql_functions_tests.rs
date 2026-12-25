use super::{Determinism, SqlFunctions};
use coven_database_base::{app_policy::CovenPolicy, sqlite::StoreSql, DbError, SqliteSettings};

/// Why a connection refuses to register `functions`.
fn refused(functions: SqlFunctions) -> DbError {
    let directory = tempfile::tempdir().unwrap();
    let opened = StoreSql::open(
        &directory.path().join("store.db"),
        false,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&functions, None),
    );
    DbError::from(opened.err().expect("the registration is refused"))
}

/// `functions` with a collation `name` that orders text by its bytes.
fn collated(functions: SqlFunctions, name: &'static str) -> SqlFunctions {
    functions.collation(name, 1, |left: &str, right: &str| left.cmp(right))
}

fn sqlites_collation_is_refused(name: &'static str) {
    match refused(collated(SqlFunctions::default(), name)) {
        DbError::ReservedCollation { name: refused } => assert_eq!(refused, name),
        error => panic!("{name}: expected ReservedCollation, received {error:?}"),
    }
}

coven_foundation::test_cases! {
    test;
    sqlites_collation_is_refused;
    the_collation_name_binary_is_refused("BINARY");
    the_collation_name_nocase_is_refused("nocase");
    the_collation_name_rtrim_is_refused("Rtrim");
}

#[test]
fn a_repeated_collation_name_is_refused() {
    match refused(collated(collated(SqlFunctions::default(), "reversed"), "REVERSED")) {
        DbError::DuplicateCollation { name } => assert_eq!(name, "REVERSED"),
        error => panic!("expected DuplicateCollation, received {error:?}"),
    }
}

/// `functions` with a function `name` that gives its text back.
fn named(functions: SqlFunctions, name: &'static str) -> SqlFunctions {
    functions.scalar(name, 1, Determinism::Deterministic { version: 1 }, |arguments| {
        arguments.get::<String>(0)
    })
}

fn a_taken_function_name_is_refused(name: &'static str) {
    match refused(named(SqlFunctions::default(), name)) {
        DbError::ReservedFunction { name: refused } => assert_eq!(refused, name),
        error => panic!("{name}: expected ReservedFunction, received {error:?}"),
    }
}

coven_foundation::test_cases! {
    test;
    a_taken_function_name_is_refused;
    a_function_named_as_sqlites_own_is_refused("lower");
    a_function_named_as_sqlites_own_in_capitals_is_refused("LIKE");
    a_function_named_as_an_extensions_is_refused("json_extract");
    a_function_named_as_covens_own_is_refused("coven_applying");
    a_function_named_as_covens_internal_one_is_refused("_coven_loss_order");
    a_function_named_with_covens_prefix_is_refused("coven_title");
    a_function_named_with_covens_internal_prefix_is_refused("_Coven_title");
}

#[test]
fn a_repeated_function_name_is_refused() {
    match refused(named(named(SqlFunctions::default(), "fold"), "FOLD")) {
        DbError::DuplicateFunction { name } => assert_eq!(name, "FOLD"),
        error => panic!("expected DuplicateFunction, received {error:?}"),
    }
}
