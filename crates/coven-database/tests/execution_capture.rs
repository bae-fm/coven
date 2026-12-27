//! The steps a write executes, captured against the Lean model's foreign-key
//! actions.

use coven_database::test_support::judging::classified;
use coven_database::test_support::{sql, TestStore};
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_domains::test_support::Classified;

use coven_database::test_support::lean_effects::effects;
use coven_database_base::lean_test_utils::run_lean;
use coven_database_base::write_schema::WriteSchema;
use serde_json::Value as Json;

/// The runner input for every foreign-key action of one write.
fn input(schema: &WriteSchema, operations: &Classified) -> (Json, usize) {
    let (input, _) = effects(schema, operations, false);
    let count = input["derived"].as_array().unwrap().len();
    (input, count)
}

const ACTIONS: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
CREATE TABLE reviews(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE CASCADE ON UPDATE CASCADE, body TEXT);
CREATE TABLE comments(id TEXT NOT NULL PRIMARY KEY, review TEXT REFERENCES reviews(id) ON DELETE CASCADE ON UPDATE SET NULL);
CREATE TABLE albums(artist TEXT NOT NULL, title TEXT NOT NULL, PRIMARY KEY(artist, title));
CREATE TABLE songs(id TEXT NOT NULL PRIMARY KEY, artist TEXT, album TEXT,
  FOREIGN KEY(artist, album) REFERENCES albums(artist, title) ON DELETE SET NULL ON UPDATE CASCADE);";

fn action_tables() -> Vec<SyncedTable> {
    ["tracks", "reviews", "comments", "albums", "songs"]
        .into_iter()
        .map(|table| match table {
            "albums" => {
                SyncedTable::new(table, RowIdentity::SharedKey).key_columns(["artist", "title"])
            }
            table => SyncedTable::new(table, RowIdentity::SharedKey),
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN; lean_differential_test supplies the merge runner"]
async fn captured_actions_are_the_models_consequences() {
    let runner = std::env::var_os("COVEN_MERGE_LEAN").expect("built mergeRunner");
    let store = TestStore::new();
    let db = store.schema(action_tables(), ACTIONS).await.unwrap();
    let seed = "DELETE FROM songs; DELETE FROM albums; DELETE FROM comments; DELETE FROM reviews; DELETE FROM tracks;
        INSERT INTO tracks VALUES('t','Song'),('s','Other');
        INSERT INTO reviews VALUES('r','t','good'),('q','t','fine'),('x','s','meh');
        INSERT INTO comments VALUES('c','r'),('d','q');
        INSERT INTO albums VALUES('ana','first'),('ana','second');
        INSERT INTO songs VALUES('one','ana','first'),('two','ana','first'),('three','ana','second');";
    // Each statement's actions: a transitive cascade, a referenced-key
    // update cascading on to a SET NULL, compound updates and SET NULL, and
    // several actions within one write.
    let cases = [
        "DELETE FROM tracks WHERE id='t'",
        "UPDATE tracks SET id='u' WHERE id='t'",
        "UPDATE albums SET title='renamed' WHERE title='first'",
        "DELETE FROM albums WHERE title='first'",
        "DELETE FROM tracks WHERE id='s'; UPDATE reviews SET id='p' WHERE id='r'; DELETE FROM albums",
    ];
    let mut compared = 0;
    for case in cases {
        sql(&db, seed).await.unwrap();
        sql(&db, case).await.unwrap();
        let operations = classified(&db);
        let (input, count) = db.inspect_writer_schema(|_, _, schema| input(schema, &operations));
        assert!(count > 0, "{case} causes foreign-key actions");
        let result = run_lean(&runner, &input);
        let derived = input["derived"].as_array().unwrap();
        for (proposed, lean) in derived.iter().zip(result.as_array().unwrap()) {
            assert_eq!(lean["effect"], proposed["effect"], "{case}: {proposed}");
            assert_eq!(lean["verifies"], true, "{case}: {proposed}");
            compared += 1;
        }
    }
    assert!(compared >= 10, "{compared} actions compared");
    db.close().await.unwrap();
}
