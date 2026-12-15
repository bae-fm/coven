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

#[test]
fn sqlites_own_names_and_a_repeated_name_are_refused() {
    let order = |left: &str, right: &str| left.cmp(right);
    for name in ["BINARY", "nocase", "Rtrim"] {
        match refused(SqlFunctions::default().collation(name, 1, order)) {
            DbError::ReservedCollation { name: refused } => assert_eq!(refused, name),
            error => panic!("{name}: expected ReservedCollation, received {error:?}"),
        }
    }
    let twice =
        SqlFunctions::default().collation("reversed", 1, order).collation("REVERSED", 1, order);
    match refused(twice) {
        DbError::DuplicateCollation { name } => assert_eq!(name, "REVERSED"),
        error => panic!("expected DuplicateCollation, received {error:?}"),
    }
}

#[test]
fn sqlites_and_covens_names_and_a_repeated_name_are_refused() {
    let named = |functions: SqlFunctions, name: &str| {
        functions.scalar(name, 1, Determinism::Deterministic { version: 1 }, |arguments| {
            arguments.get::<String>(0)
        })
    };
    for name in [
        "lower",
        "LIKE",
        "json_extract",
        "coven_applying",
        "_coven_loss_order",
        "coven_title",
        "_Coven_title",
    ] {
        match refused(named(SqlFunctions::default(), name)) {
            DbError::ReservedFunction { name: refused } => assert_eq!(refused, name),
            error => panic!("{name}: expected ReservedFunction, received {error:?}"),
        }
    }
    match refused(named(named(SqlFunctions::default(), "fold"), "FOLD")) {
        DbError::DuplicateFunction { name } => assert_eq!(name, "FOLD"),
        error => panic!("expected DuplicateFunction, received {error:?}"),
    }
}
