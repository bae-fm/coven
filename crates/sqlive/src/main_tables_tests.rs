use super::Rowid;
use crate::test_database::TestDatabase;

/// A listing asks SQLite for each stored table's columns once, for no virtual
/// table's, and for the indexes of the tables with an `INTEGER` key alone.
#[test]
fn one_listing_reads_each_stored_table_once() {
    let db = TestDatabase::open(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT);
         CREATE TABLE counts(id INTEGER PRIMARY KEY, value INTEGER);
         CREATE TABLE pairs(a INTEGER NOT NULL, b TEXT NOT NULL, PRIMARY KEY(a, b));
         CREATE TABLE loose(x);
         CREATE TABLE compact(id INTEGER PRIMARY KEY) WITHOUT ROWID;
         CREATE VIRTUAL TABLE search USING fts5(body)",
    );
    db.host(|writer| {
        let listed = writer.with_profile(|writer| writer.main_tables()).unwrap();
        let statements = writer.profiled_statements();
        // The text of each PRAGMA a table function prepared ends in the name
        // of the table it asked about.
        let asked = |pragma: &str| {
            let mut tables: Vec<&str> = statements
                .iter()
                .filter_map(|statement| statement.sql.split_once(pragma))
                .map(|(_, table)| table.trim_matches('\''))
                .collect();
            tables.sort_unstable();
            tables
        };
        let stored = [
            "compact",
            "counts",
            "loose",
            "notes",
            "pairs",
            "search_config",
            "search_content",
            "search_data",
            "search_docsize",
            "search_idx",
        ];
        assert_eq!(listed.tables().iter().map(|table| &table.name).collect::<Vec<_>>(), stored);
        assert_eq!(listed.virtual_tables(), ["search"]);
        assert_eq!(asked("table_xinfo="), stored);
        // FTS5 keys each of three of its shadow tables by an integer.
        assert_eq!(
            asked("index_list="),
            ["counts", "search_content", "search_data", "search_docsize"]
        );
    });
    db.close();
}

/// What the listing says the rowid is of the one table `create` makes.
fn rowid_of(create: &str) -> Rowid {
    let db = TestDatabase::open(create);
    let rowid = db.host(|writer| writer.main_tables().unwrap().tables()[0].rowid);
    db.close();
    rowid
}

/// A table with no primary key leaves the rowid hidden.
#[test]
fn a_table_with_no_key_has_a_hidden_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(x)"), Rowid::Hidden);
}

/// A `TEXT` key leaves the rowid hidden.
#[test]
fn a_text_keys_rowid_is_hidden() {
    assert_eq!(rowid_of("CREATE TABLE t(id TEXT PRIMARY KEY)"), Rowid::Hidden);
}

/// An `INTEGER PRIMARY KEY`, its type spelled in any case, is the rowid.
#[test]
fn an_integer_key_is_the_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(id integer PRIMARY KEY)"), Rowid::Key);
}

/// `INTEGER PRIMARY KEY DESC`, which has an index of its own, leaves the rowid
/// hidden.
#[test]
fn a_column_declared_an_integer_key_descending_has_a_hidden_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(id INTEGER PRIMARY KEY DESC)"), Rowid::Hidden);
}

/// `PRIMARY KEY(id DESC)` over an `INTEGER` column, which has no index, is the
/// rowid.
#[test]
fn a_descending_key_clause_is_the_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(id INTEGER, PRIMARY KEY(id DESC))"), Rowid::Key);
}

/// A key of two `INTEGER` columns leaves the rowid hidden.
#[test]
fn a_key_of_two_columns_has_a_hidden_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(a INTEGER, b INTEGER, PRIMARY KEY(a, b))"), Rowid::Hidden);
}

/// An `INT PRIMARY KEY`, whose type is not `INTEGER`, leaves the rowid hidden.
#[test]
fn an_int_keys_rowid_is_hidden() {
    assert_eq!(rowid_of("CREATE TABLE t(id INT PRIMARY KEY)"), Rowid::Hidden);
}

/// The `INTEGER PRIMARY KEY` of a `STRICT` table is the rowid.
#[test]
fn a_strict_tables_integer_key_is_the_rowid() {
    assert_eq!(rowid_of("CREATE TABLE t(id INTEGER PRIMARY KEY) STRICT"), Rowid::Key);
}

/// A `WITHOUT ROWID` table, whatever its key, has no rowid.
#[test]
fn a_table_without_rowids_has_none() {
    assert_eq!(rowid_of("CREATE TABLE t(id INTEGER PRIMARY KEY) WITHOUT ROWID"), Rowid::Absent);
}

/// The shapes a host has made from a listing that a later change to the schema
/// outdated don't pass as the present schema's: the next capture or live read
/// lists the tables again.
#[test]
fn an_outdated_listing_shapes_no_later_schema() {
    let db = TestDatabase::open("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)");
    db.host(|writer| {
        let listed = writer.main_tables().unwrap();
        writer.batch("CREATE TABLE added(id TEXT NOT NULL PRIMARY KEY)").unwrap();
        writer.refuse_tables_without_primary_key(&listed).unwrap();
        assert!(writer.table_shapes().unwrap().position("added").is_some());
    });
    db.close();
}
