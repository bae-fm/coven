//! The check for an app's tests (§9.4): each fill's SQL gives the rows that
//! its triggers left.

use super::{
    builder, tables, triggers, COUNTS, EXTERNAL, MORE_NOTES, SCHEMA, SEARCH, THREE_NOTES, TITLES,
};
use coven_database::test_support::{contents, sql, TestStore};
use coven_database::{Fill, FillCheckError, StoreDatabase};
use coven_database_transactions::Migration;

/// The fill and table that the check of `db`'s fills finds other rows in.
async fn differs(db: &StoreDatabase) -> (&'static str, &'static str) {
    match db.check_fills().await {
        Err(FillCheckError::Differs { fill, table }) => (fill, table),
        other => panic!("{other:?}"),
    }
}

/// The check finds that `fill`'s SQL leaves other rows in `table`.
async fn differs_in(fill: Fill, table: &'static str) {
    let store = TestStore::new();
    let db = builder(&store, "", &[fill]).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    assert_eq!(differs(&db).await, ("titles", table));
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    differs_in;
    the_check_finds_a_fill_with_other_rows(
        Fill {
            sql: "DELETE FROM title_index; DELETE FROM initials;
                  INSERT INTO title_index SELECT id, upper(title) FROM notes;
                  INSERT INTO initials SELECT id, substr(title,1,1) FROM title_index",
            ..TITLES
        },
        "title_index");
    // A trigger of the chain, which a load drops, would fill the second table.
    the_check_finds_a_fill_that_leaves_a_table_of_its_chain_to_a_trigger(
        Fill {
            sql: "DELETE FROM title_index; DELETE FROM initials;
                  INSERT INTO title_index SELECT id, lower(title) FROM notes",
            ..TITLES
        },
        "initials");
}

#[tokio::test]
async fn the_check_passes_a_right_chain_and_keeps_nothing() {
    let store = TestStore::new();
    let checked =
        store.checked_builder(tables(), vec![Migration::addition(1, "notes", SCHEMA)], &[SCHEMA]);
    let db = checked.fill(TITLES).fill(COUNTS).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    sql(&db, MORE_NOTES).await.unwrap();
    let (before, before_triggers) = (contents(&db), triggers(&db));
    db.check_fills().await.unwrap();
    assert_eq!((contents(&db), triggers(&db)), (before, before_triggers));
    db.close().await.unwrap();
}

/// An index that keeps its own words and, beside them, the note they are of.
const WORDS: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(word,note) VALUES(new.title,new.id); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE note=old.id; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN DELETE FROM words WHERE note=old.id;
    INSERT INTO words(word,note) VALUES(new.title,new.id); END";

/// The same index, whose rows have the rowids of their notes.
const WORDS_BY_ROWID: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(rowid,word,note) VALUES(new.rowid,new.title,new.id); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE rowid=old.rowid; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN UPDATE words SET word=new.title WHERE rowid=new.rowid; END";

/// The same index, which keeps each note's rowid in a column of its own.
const WORDS_NOTING_ROWIDS: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(word,note) VALUES(new.title,new.rowid); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE note=old.rowid; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN DELETE FROM words WHERE note=old.rowid;
    INSERT INTO words(word,note) VALUES(new.title,new.rowid); END";

const WORDS_FILL: Fill = Fill {
    name: "words",
    triggers: &["words_in", "words_out", "words_changed"],
    tables: &["words"],
    sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,id FROM notes",
};

/// After writes that change and delete notes, the check of `fill` over `more`
/// finds `expected`.
async fn checks_an_index(
    more: &'static str,
    fill: Fill,
    expected: Option<(&'static str, &'static str)>,
) {
    let store = TestStore::new();
    let db = builder(&store, more, &[fill]).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    sql(&db, "UPDATE notes SET title='Apricots' WHERE id='a'; DELETE FROM notes WHERE id='b'")
        .await
        .unwrap();
    match expected {
        None => db.check_fills().await.unwrap(),
        Some(expected) => assert_eq!(differs(&db).await, expected),
    }
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    checks_an_index;
    // The triggers state each rowid, and the fill leaves SQLite to choose.
    the_check_compares_the_rowids_that_triggers_state(
        WORDS_BY_ROWID, WORDS_FILL, Some(("words", "words")));
    // The changed note is under another rowid after the triggers than after
    // the fill, and SQLite chose it both times.
    the_check_passes_over_rowids_that_sqlite_chose(WORDS, WORDS_FILL, None);
    the_check_passes_over_chosen_rowids_where_a_column_stores_a_rowid(
        WORDS_NOTING_ROWIDS,
        Fill {
            sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,rowid FROM notes",
            ..WORDS_FILL
        },
        None);
    the_check_finds_a_wrong_value_that_the_index_does_not_hold(
        WORDS,
        Fill {
            sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,folder FROM notes",
            ..WORDS_FILL
        },
        Some(("words", "words")));
    the_check_finds_an_emptied_index_over_another_table(
        EXTERNAL,
        Fill { sql: "INSERT INTO note_search(note_search) VALUES('delete-all')", ..SEARCH },
        Some(("search", "note_search")));
    the_check_finds_right_terms_under_wrong_rowids(
        EXTERNAL,
        Fill {
            sql: "INSERT INTO note_search(note_search) VALUES('delete-all');
                  INSERT INTO note_search(rowid,title) SELECT rowid+100, title FROM notes",
            ..SEARCH
        },
        Some(("search", "note_search")));
}
