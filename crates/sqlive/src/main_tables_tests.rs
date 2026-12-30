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

/// Each way of declaring a key, and of declaring none, says what the table's
/// rowid is.
#[test]
fn a_listing_says_what_each_tables_rowid_is() {
    let cases = [
        ("no_key", "CREATE TABLE no_key(x)", Rowid::Hidden),
        ("text_key", "CREATE TABLE text_key(id TEXT PRIMARY KEY)", Rowid::Hidden),
        ("integer_key", "CREATE TABLE integer_key(id integer PRIMARY KEY)", Rowid::Key),
        (
            "descending_column",
            "CREATE TABLE descending_column(id INTEGER PRIMARY KEY DESC)",
            Rowid::Hidden,
        ),
        (
            "descending_clause",
            "CREATE TABLE descending_clause(id INTEGER, PRIMARY KEY(id DESC))",
            Rowid::Key,
        ),
        (
            "two_columns",
            "CREATE TABLE two_columns(a INTEGER, b INTEGER, PRIMARY KEY(a, b))",
            Rowid::Hidden,
        ),
        ("int_key", "CREATE TABLE int_key(id INT PRIMARY KEY)", Rowid::Hidden),
        ("strict_key", "CREATE TABLE strict_key(id INTEGER PRIMARY KEY) STRICT", Rowid::Key),
        (
            "without_rowid",
            "CREATE TABLE without_rowid(id INTEGER PRIMARY KEY) WITHOUT ROWID",
            Rowid::Absent,
        ),
    ];
    let schema = cases.map(|(_, sql, _)| sql).join("; ");
    let db = TestDatabase::open(&schema);
    db.host(|writer| {
        let listed = writer.main_tables().unwrap();
        for (name, sql, rowid) in cases {
            let table = listed.tables().iter().find(|table| table.name == name).unwrap();
            assert_eq!(table.rowid, rowid, "{sql}");
        }
    });
    db.close();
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
