use super::{SchemaDiffers, SchemaFingerprint, UnusableFingerprint};
use crate::{SchemaProbe, StandInFunction};
use rusqlite::Connection;

const SCHEMA: &str = "
    CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL) STRICT;
    CREATE INDEX notes_by_title ON notes (title);
    CREATE VIEW titled AS SELECT id, title FROM notes WHERE title <> '';
    CREATE TRIGGER notes_touched AFTER UPDATE ON notes BEGIN SELECT 1; END;";

/// A connection that ran `schema`, with `fold` registered as deterministic or
/// not and the collation `folded` when asked.
fn database(schema: &str, deterministic: bool, folded: bool) -> Connection {
    let connection = Connection::open_in_memory().unwrap();
    let mut flags = rusqlite::functions::FunctionFlags::SQLITE_UTF8;
    if deterministic {
        flags |= rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC;
    }
    connection.create_scalar_function("fold", 1, flags, |_| Ok(None::<i64>)).unwrap();
    if folded {
        connection.create_collation("folded", |left, right| left.cmp(right)).unwrap();
    }
    connection.execute_batch(schema).unwrap();
    connection
}

/// The fingerprint of a probe of `schema`, with `fold` and `folded`, read
/// back from its text.
fn built(schema: &str) -> SchemaFingerprint {
    let functions = [StandInFunction { name: "fold".into(), arguments: 1, deterministic: true }];
    let probe = SchemaProbe::open(&[schema.to_owned()], &functions, &["folded".into()]).unwrap();
    SchemaFingerprint::merged(&[&probe.fingerprint().encode()]).unwrap()
}

/// What the database `connection` shows otherwise than the build of `SCHEMA`,
/// leaving out the names that start with `host_`.
fn differences(connection: &Connection) -> Vec<String> {
    let database = SchemaFingerprint::read(connection, None).unwrap();
    let host = |name: &str| name.starts_with("host_");
    built(SCHEMA).differences(&database, host).map_or_else(Vec::new, |d| d.differ)
}

/// A database that ran the schema the probe ran, with the same functions and
/// collations, matches the probe's fingerprint, and so does one whose SQL
/// differs only in comments and whitespace.
#[test]
fn a_database_of_the_same_schema_matches() {
    assert!(differences(&database(SCHEMA, true, true)).is_empty());
    let spaced = SCHEMA.replace("title TEXT NOT NULL)", "title   TEXT /* shown */ NOT NULL\n)");
    assert!(differences(&database(&spaced, true, true)).is_empty());
}

/// Each object, function and collation that differs is named by its kind and
/// name, and by whether it is only in the database, only in the build, or in
/// both and different: an index that keeps no value unique, and a trigger,
/// count as a table does.
#[test]
fn each_difference_names_its_entry() {
    let changed = SCHEMA
        .replace("ON notes (title)", "ON notes (id, title)")
        .replace("title <> ''", "title <> 'untitled'")
        .replace("SELECT 1; END", "SELECT 2; END");
    let changed = format!("{changed} CREATE UNIQUE INDEX titles ON notes (title);");
    assert_eq!(
        differences(&database(&changed, false, false)),
        [
            "index notes_by_title differs",
            "view titled differs",
            "trigger notes_touched differs",
            "function fold differs",
            "collation folded only in the build",
            "index titles only in the database",
        ]
    );
    let dropped = format!("{SCHEMA} DROP TABLE notes;");
    assert_eq!(
        differences(&database(&dropped, true, true)),
        [
            "table notes only in the build",
            "index notes_by_title only in the build",
            "trigger notes_touched only in the build",
        ]
    );
}

/// An object or function the host says is its own counts only when the
/// build lists it: the host made it, and the build never ran its SQL.
#[test]
fn the_hosts_own_objects_count_only_when_the_build_lists_them() {
    let host = format!("{SCHEMA} CREATE TABLE host_rows (id INTEGER PRIMARY KEY);");
    let connection = database(&host, true, true);
    connection
        .create_scalar_function(
            "host_now",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |_| Ok(None::<i64>),
        )
        .unwrap();
    assert!(differences(&connection).is_empty());
    let other = host.replace("id INTEGER PRIMARY KEY", "id INTEGER PRIMARY KEY, at TEXT");
    let database = SchemaFingerprint::read(&connection, None).unwrap();
    let listed = built(&other).differences(&database, |name| name.starts_with("host_"));
    assert_eq!(listed, Some(SchemaDiffers { differ: vec!["table host_rows differs".into()] }));
}

/// Texts merge into the union of their entries; a text that isn't a
/// fingerprint, and two that give one entry otherwise, make none.
#[test]
fn texts_merge_or_name_what_stops_them() {
    let whole = built(SCHEMA).encode();
    let other = built(&SCHEMA.replace("SELECT 1; END", "SELECT 2; END")).encode();
    assert_eq!(SchemaFingerprint::merged(&[&whole, &whole]).unwrap(), built(SCHEMA));
    let disagree = SchemaFingerprint::merged(&[&whole, &other]).unwrap_err();
    assert!(
        matches!(&disagree, UnusableFingerprint::Disagree { entry } if entry == "trigger notes_touched"),
        "{disagree}"
    );
    let undecodable = SchemaFingerprint::merged(&[&whole, "a footprint"]).unwrap_err();
    assert!(
        matches!(undecodable, UnusableFingerprint::Undecodable { position: 2, .. }),
        "{undecodable}"
    );
}

/// A probe's pieces: one for SQLite's own functions and collations, one for
/// each stand-in, and one for each SQL text, holding each object the text made
/// or changed last, as the setup leaves it. A text that alters an earlier
/// text's table carries the table, and an object a later text drops is in no
/// piece.
#[test]
fn a_probe_gives_each_object_to_the_text_that_changed_it_last() {
    let texts = [
        "CREATE TABLE notes (id TEXT PRIMARY KEY); CREATE TABLE drafts (id TEXT);".to_owned(),
        "ALTER TABLE notes ADD COLUMN title TEXT; DROP TABLE drafts;".to_owned(),
        "CREATE INDEX notes_by_title ON notes (title);".to_owned(),
    ];
    let functions = [StandInFunction { name: "fold".into(), arguments: 1, deterministic: true }];
    let probe = SchemaProbe::open(&texts, &functions, &["folded".into()]).unwrap();
    let pieces = probe.pieces();
    let names = |piece: &SchemaFingerprint| -> Vec<String> {
        piece.entries.keys().map(ToString::to_string).collect()
    };
    let sql: Vec<Vec<String>> = pieces.sql.iter().map(names).collect();
    assert_eq!(sql, [vec![], vec!["table notes".to_owned()], vec!["index notes_by_title".into()]]);
    assert_eq!(names(&pieces.functions[0]), ["function fold"]);
    assert_eq!(names(&pieces.collations[0]), ["collation folded"]);
    assert!(names(&pieces.before).contains(&"function lower".to_owned()));
    assert!(!names(&pieces.before).contains(&"function fold".to_owned()));
    let database = database(&texts.join("\n"), true, true);
    let read = SchemaFingerprint::read(&database, None).unwrap();
    assert_eq!(probe.fingerprint().differences(&read, |_| false), None);
}
