use super::AppHostTables;
use crate::SchemaError;

/// The app's host table of what each of its players plays now, by the note
/// it plays.
const PLAYING: &str = "CREATE TABLE now_playing (
    player TEXT NOT NULL PRIMARY KEY,
    note TEXT NOT NULL
) STRICT, WITHOUT ROWID";

/// Why `declarations` are refused.
fn refused(declarations: &[&'static str]) -> String {
    match AppHostTables::check(declarations) {
        Err(SchemaError::HostTableDeclaration { why, .. }) => why,
        other => panic!("{declarations:?}: {other:?}"),
    }
}

#[test]
fn a_declared_table_without_a_primary_key_is_refused() {
    let why = refused(&["CREATE TABLE volume (level INTEGER)"]);
    assert!(why.contains("declares no primary key"), "{why}");
}

/// coven's prefix is refused in any letter case, as for the app's objects.
#[test]
fn a_declared_table_with_covens_prefix_is_refused() {
    let why = refused(&["CREATE TABLE _Coven_playing (player TEXT PRIMARY KEY)"]);
    assert!(why.contains("coven's prefix"), "{why}");
}

#[test]
fn a_declared_view_is_refused() {
    let why = refused(&["CREATE VIEW playing AS SELECT 1"]);
    assert!(why.contains("not a table"), "{why}");
}

/// A temporary table is no table of the main schema, which SQL reads by name.
#[test]
fn a_declared_temporary_table_is_refused() {
    let why = refused(&["CREATE TEMP TABLE playing (player TEXT PRIMARY KEY)"]);
    assert!(why.contains("makes 0 objects"), "{why}");
}

#[test]
fn a_declaration_of_two_tables_is_refused() {
    let why = refused(&[
        "CREATE TABLE a (id INTEGER PRIMARY KEY); CREATE TABLE b (id INTEGER PRIMARY KEY)",
    ]);
    assert!(why.contains("makes 2 objects"), "{why}");
}

/// A declaration SQLite fails is refused with SQLite's error.
#[test]
fn a_declaration_sqlite_fails_is_refused() {
    let why = refused(&["CREATE TABLE playing (player PRIMARY KEY, player)"]);
    assert!(why.contains("duplicate column name"), "{why}");
}

#[test]
fn a_table_declared_twice_is_refused() {
    let why = refused(&[PLAYING, PLAYING]);
    assert!(why.contains("already exists"), "{why}");
}
