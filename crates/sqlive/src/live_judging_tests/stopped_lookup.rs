//! A lookup that stops at `LOOKUP_STEPS` rules no row out, and a row's other
//! conditions still can (SPEC.md section 7).

use super::lookup::follows;
use crate::test_database::{next, TestDatabase};
use crate::SqlValue::Text;

/// 1,000 parents of kind `one` with no index on their label, which a lookup
/// of a child's label reads past its steps, one tag of that kind, `red`, and
/// two children, whose labels no parent has.
const LABELLED: &str = "CREATE TABLE parents(id INTEGER PRIMARY KEY, label TEXT, kind TEXT);
CREATE TABLE tags(id INTEGER PRIMARY KEY, tag TEXT, kind TEXT);
CREATE TABLE children(id INTEGER PRIMARY KEY, label TEXT, tag TEXT, note TEXT);
INSERT INTO tags VALUES (1, 'red', 'one');
INSERT INTO children VALUES (1, 'none', 'blue', ''), (2, 'nobody', 'blue', '');
WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
INSERT INTO parents SELECT i, 'p' || i, 'one' FROM n";

/// Run `sql` live over `LABELLED`, then `write`, which must leave it unmarked
/// or rerun it as `reruns` says, and return how many questions stopped.
async fn stopped_by(sql: &'static str, write: &str, reruns: bool) -> usize {
    let db = TestDatabase::open(LABELLED);
    let counter = crate::ConnectionWorkCounter::new();
    db.track_work(&counter);
    follows(&db, sql, vec![], &[(write, reruns)]).await;
    db.close();
    counter.take().stopped_questions
}

const LABEL_AND_TAG: &str = "SELECT c.note FROM parents p JOIN tags g ON g.kind = p.kind \
     JOIN children c ON c.label = p.label AND c.tag = g.tag WHERE p.kind = 'one'";

/// A lookup that finds no row rules the changed row out, though the lookup
/// asked before it stopped.
#[tokio::test]
async fn a_lookup_that_finds_no_row_outweighs_a_stopped_one() {
    let stopped =
        stopped_by(LABEL_AND_TAG, "UPDATE children SET note = '.' WHERE id = 1", false).await;
    assert_eq!(stopped, 1);
}

/// A row that no lookup rules out runs the query again when one stopped.
#[tokio::test]
async fn a_stopped_lookup_reruns_the_query_when_the_other_finds_a_row() {
    let stopped =
        stopped_by(LABEL_AND_TAG, "INSERT INTO children VALUES (3, 'none', 'red', '')", true).await;
    assert_eq!(stopped, 1);
}

/// A lookup that stopped for one row isn't run for the write's other rows, so
/// it costs the write its steps once, however many rows the write changes.
#[tokio::test]
async fn a_lookup_stops_once_for_all_the_rows_of_a_write() {
    let stopped = stopped_by(LABEL_AND_TAG, "UPDATE children SET note = '.'", false).await;
    assert_eq!(stopped, 1);
}

/// A subquery's LIMIT window rules a row out as a lookup does: a child that
/// sorts after the first of its label changes nothing, though the lookup of its
/// label stopped.
#[tokio::test]
async fn a_window_outweighs_a_stopped_lookup() {
    const FIRST_NOTE: &str = "SELECT (SELECT c.note FROM children c WHERE c.label = p.label \
         ORDER BY c.id LIMIT 1) FROM parents p WHERE p.kind = 'one'";
    let stopped =
        stopped_by(FIRST_NOTE, "INSERT INTO children VALUES (3, 'none', 'blue', '')", false).await;
    assert_eq!(stopped, 1);
}

/// Folders as an import screen scans them: each folder's files, the audio
/// units they give, the tracks of its draft, one for each unit, and the
/// folders the list shows.
const SCANNED: &str = "CREATE TABLE folder(root TEXT NOT NULL, path TEXT NOT NULL,
    PRIMARY KEY (root, path)) STRICT;
CREATE TABLE file(root TEXT NOT NULL, folder TEXT NOT NULL, name TEXT NOT NULL,
    role TEXT NOT NULL, position INTEGER NOT NULL, PRIMARY KEY (root, folder, name)) STRICT;
CREATE TABLE unit(root TEXT NOT NULL, folder TEXT NOT NULL, position INTEGER NOT NULL,
    file TEXT NOT NULL, sheet TEXT, PRIMARY KEY (root, folder, position)) STRICT;
CREATE TABLE track(folder TEXT NOT NULL, id INTEGER NOT NULL, file TEXT NOT NULL, sheet TEXT,
    PRIMARY KEY (folder, id)) STRICT;
CREATE TABLE listed(folder TEXT PRIMARY KEY) STRICT;";

/// The rows a scan writes for `folder`: 12 audio files that a sheet carves,
/// the sheet, and a unit for each file.
fn scanned(folder: &str) -> String {
    format!(
        "INSERT INTO folder VALUES ('/', '{folder}');
         INSERT INTO file VALUES ('/', '{folder}', 'sheet', 'sheet', 0);
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<12)
         INSERT INTO file SELECT '/', '{folder}', 'song' || i, 'audio', i FROM n;
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<12)
         INSERT INTO unit SELECT '/', '{folder}', i, 'song' || i, 'sheet' FROM n"
    )
}

/// The open folder `?1` as the relation `keys`, when the list shows it.
macro_rules! drafting {
    () => {
        "WITH keys(key) AS (SELECT shown.folder FROM (SELECT ?1 AS key) AS open \
          JOIN listed AS shown ON shown.folder = open.key)"
    };
}
macro_rules! files {
    () => {
        "(SELECT f.path AS key, file.name, file.role, file.position FROM folder AS f \
          JOIN file ON file.root = f.root AND file.folder = f.path)"
    };
}
macro_rules! units {
    () => {
        "(SELECT f.path AS key, unit.position, unit.file, unit.sheet FROM folder AS f \
          JOIN unit ON unit.root = f.root AND unit.folder = f.path)"
    };
}
/// The tracks of the draft of the folder `keys` names, each with the file and the
/// sheet of the unit it plays.
macro_rules! tracks {
    () => {
        concat!(
            "(SELECT t.id, u.file, u.sheet, a.position AS place FROM keys \
              JOIN track AS t ON t.folder = keys.key \
              LEFT JOIN (SELECT t.folder AS key, t.id, u.position FROM track AS t LEFT JOIN ",
            units!(),
            " AS u ON u.key = t.folder AND u.file IS t.file AND u.sheet IS t.sheet) AS matched \
                ON matched.key = t.folder AND matched.id = t.id \
              LEFT JOIN ",
            units!(),
            " AS u ON u.key = t.folder AND u.position = matched.position \
              LEFT JOIN ",
            files!(),
            " AS a ON a.key = t.folder AND a.name = u.file AND a.role = 'audio')"
        )
    };
}

/// Which file each track of the open folder's draft plays.
const PLAYED_FILES: &str =
    concat!(drafting!(), " SELECT group_concat(track.place) FROM ", tracks!(), " AS track");

/// The place of the sheet that carves each track of the open folder's draft.
const TRACK_SHEETS: &str = concat!(
    drafting!(),
    " SELECT group_concat(sheet.position) FROM ",
    tracks!(),
    " AS track LEFT JOIN (SELECT listed.name, listed.position FROM keys JOIN ",
    files!(),
    " AS listed ON listed.key = keys.key WHERE listed.role = 'sheet') AS sheet \
      ON sheet.name = track.sheet"
);

/// A scan's write of another folder leaves `sql`, which reads the open
/// folder's draft, alone, though a lookup of a file's name reads the whole
/// draft and stops: the file's folder rules it out. A write of the open
/// folder's files runs the query again. With `statistics`, 20 more folders are
/// scanned and the planner's statistics gathered first, which change the plans
/// of the lookups.
async fn another_folder_leaves_it_alone(sql: &'static str, statistics: bool) {
    let db = TestDatabase::open(SCANNED);
    db.commit(&scanned("/a"));
    db.commit(
        "INSERT INTO track SELECT folder, position, file, sheet FROM unit; \
         INSERT INTO listed VALUES ('/a')",
    );
    if statistics {
        for folder in 0..20 {
            db.commit(&scanned(&format!("/{folder}")));
        }
        db.host(|writer| writer.batch("ANALYZE")).unwrap();
    }
    let counter = crate::ConnectionWorkCounter::new();
    db.track_work(&counter);
    let open = || vec![Text("/a".into())];
    follows(&db, sql, open(), &[(&scanned("/b"), false)]).await;
    assert!(counter.take().stopped_questions > 0, "no lookup stopped");
    let moved = "UPDATE file SET position = position + 100 WHERE folder = '/a'";
    follows(&db, sql, open(), &[(moved, true)]).await;
    db.close();
}

#[tokio::test]
async fn another_folder_leaves_the_played_files_alone() {
    another_folder_leaves_it_alone(PLAYED_FILES, false).await;
}

#[tokio::test]
async fn another_folder_leaves_the_played_files_alone_with_statistics() {
    another_folder_leaves_it_alone(PLAYED_FILES, true).await;
}

#[tokio::test]
async fn another_folder_leaves_the_track_sheets_alone() {
    another_folder_leaves_it_alone(TRACK_SHEETS, false).await;
}

#[tokio::test]
async fn another_folder_leaves_the_track_sheets_alone_with_statistics() {
    another_folder_leaves_it_alone(TRACK_SHEETS, true).await;
}

/// Folders and the tracks of the audio each holds, and the open folder's scan,
/// with 100 tracks.
const HASHED: &str = "CREATE TABLE scan (path TEXT PRIMARY KEY, hash TEXT NOT NULL UNIQUE) STRICT;
CREATE TABLE track (hash TEXT NOT NULL, id INTEGER NOT NULL, disc INTEGER NOT NULL,
    title TEXT NOT NULL, PRIMARY KEY (hash, id)) STRICT;
INSERT INTO scan VALUES ('shown', 'h-shown');
WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 100)
INSERT INTO track SELECT 'h-shown', id, 1, 'title' FROM n;";

/// Each scan's tracks.
macro_rules! scan_tracks {
    () => {
        "(SELECT scan.path, track.hash, track.id, track.title \
          FROM scan CROSS JOIN track ON track.hash = scan.hash)"
    };
}
/// How many tracks share each open track's disc, a window whose rows a lookup
/// reads past its steps.
macro_rules! discs {
    () => {
        "disc(hash, id, tracks) AS (SELECT track.hash, track.id, \
          COUNT(*) OVER (PARTITION BY track.disc) FROM keys \
          JOIN scan ON scan.path = keys.path JOIN track ON track.hash = scan.hash)"
    };
}

/// A scan's write of another folder leaves `sql`, keyed on the open folder by
/// `open`, alone, though a lookup that read each of its relations would stop.
async fn keys_rule_another_folder_out(sql: &'static str, open: &[&str]) {
    let db = TestDatabase::open(HASHED);
    let open = open.iter().map(|value| Text((*value).into())).collect();
    let scanned = "INSERT INTO scan VALUES ('other', 'h-other');
        WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 100)
        INSERT INTO track SELECT 'h-other', id, 1, 'title' FROM n";
    follows(&db, sql, open, &[(scanned, false)]).await;
    db.close();
}

/// The lookup of a joined track asks whether its folder is the open one before
/// it reads the discs and each scan's tracks.
#[tokio::test]
async fn a_lookup_asks_the_keys_before_the_partners_relations() {
    const SQL: &str = concat!(
        "WITH keys(path) AS (SELECT ?1), ",
        discs!(),
        " SELECT t.title, d.tracks FROM keys JOIN ",
        scan_tracks!(),
        " AS t ON t.path = keys.path JOIN disc AS d ON d.hash = t.hash AND d.id = t.id \
          LEFT JOIN ",
        scan_tracks!(),
        " AS again ON again.path = t.path AND again.id = t.id"
    );
    keys_rule_another_folder_out(SQL, &["shown"]).await;
}

/// A partner's column that a relation between it and the keys binds is among
/// the keys too.
#[tokio::test]
async fn a_lookup_asks_the_keys_that_bind_a_column_through_another_relation() {
    const SQL: &str = concat!(
        "WITH keys(path) AS (SELECT ?1), ",
        discs!(),
        " SELECT t.title, d.tracks FROM keys \
          JOIN (SELECT scan.path FROM keys JOIN scan ON scan.path = keys.path) AS shown \
          ON shown.path = keys.path JOIN ",
        scan_tracks!(),
        " AS t ON t.path = shown.path JOIN disc AS d ON d.hash = t.hash AND d.id = t.id \
          LEFT JOIN ",
        scan_tracks!(),
        " AS again ON again.path = t.path AND again.id = t.id"
    );
    keys_rule_another_folder_out(SQL, &["shown"]).await;
}

/// A column that one join binds to the keys, with another column, is among the
/// keys on its own.
#[tokio::test]
async fn a_lookup_asks_the_keys_that_a_join_of_two_columns_binds() {
    const SQL: &str = concat!(
        "WITH keys(path, hash) AS (SELECT ?1, ?2), ",
        discs!(),
        " SELECT t.title, d.tracks FROM keys JOIN ",
        scan_tracks!(),
        " AS t ON t.path = keys.path AND t.hash = keys.hash \
          JOIN disc AS d ON d.hash = t.hash AND d.id = t.id LEFT JOIN ",
        scan_tracks!(),
        " AS again ON again.path = t.path AND again.id = t.id"
    );
    keys_rule_another_folder_out(SQL, &["shown", "h-shown"]).await;
}

/// A join by two columns that the keys don't bind asks for the partner's row
/// among the keys before it reads the relations that narrow the partner.
#[tokio::test]
async fn a_lookup_by_two_columns_asks_for_a_partner_row_of_the_keys_first() {
    const SQL: &str = concat!(
        "WITH keys(path) AS (SELECT ?1), ",
        discs!(),
        " SELECT g.label FROM keys JOIN disc AS d \
          JOIN pick AS p ON p.path = keys.path AND p.id = d.id \
          JOIN tag AS g ON g.hash = p.hash AND g.id = p.id"
    );
    let db = TestDatabase::open(HASHED);
    db.commit(
        "CREATE TABLE pick (path TEXT, hash TEXT, id INTEGER, PRIMARY KEY (path, id)) STRICT;
         CREATE TABLE tag (hash TEXT, id INTEGER, label TEXT, PRIMARY KEY (hash, id)) STRICT;
         INSERT INTO pick VALUES ('shown', 'h-shown', 1), ('other', 'h-other', 1)",
    );
    let open = vec![Text("shown".into())];
    follows(&db, SQL, open, &[("INSERT INTO tag VALUES ('h-other', 1, 'x')", false)]).await;
    db.close();
}

/// Keys that a table function lists read no table either, so a lookup asks
/// them first.
#[tokio::test]
async fn a_lookup_asks_the_keys_a_table_function_lists_first() {
    const SQL: &str = concat!(
        "WITH keys(path) AS (SELECT value FROM json_each(?1)), ",
        discs!(),
        " SELECT t.title, d.tracks FROM keys JOIN ",
        scan_tracks!(),
        " AS t ON t.path = keys.path JOIN disc AS d ON d.hash = t.hash AND d.id = t.id \
          LEFT JOIN ",
        scan_tracks!(),
        " AS again ON again.path = t.path AND again.id = t.id"
    );
    keys_rule_another_folder_out(SQL, &["[\"shown\"]"]).await;
}

/// A relation of keys can read a table, as one that keeps the open folder only
/// while it is scanned: it selects nothing but the keys, so a lookup asks it
/// first too.
#[tokio::test]
async fn a_lookup_asks_a_relation_of_keys_that_reads_a_table_first() {
    const SQL: &str = concat!(
        "WITH keys(path) AS (SELECT ?1), \
         scanned(path) AS (SELECT keys.path FROM keys JOIN scan ON scan.path = keys.path), ",
        discs!(),
        " SELECT t.title, d.tracks FROM scanned JOIN ",
        scan_tracks!(),
        " AS t ON t.path = scanned.path JOIN disc AS d ON d.hash = t.hash AND d.id = t.id \
          LEFT JOIN ",
        scan_tracks!(),
        " AS again ON again.path = t.path AND again.id = t.id"
    );
    keys_rule_another_folder_out(SQL, &["shown"]).await;
}

/// An error SQLite returns for a question asked ahead of a lookup rules no row
/// out: a write that stores malformed JSON which a relation of keys reads still
/// commits, and the query is marked to run again.
#[tokio::test]
async fn an_error_in_a_question_of_the_keys_does_not_fail_the_write() {
    const SQL: &str = "WITH keys(path) AS (SELECT ?1), \
         scanned(path) AS (SELECT keys.path FROM keys JOIN scan ON scan.path = keys.path \
         WHERE json_extract(scan.meta, '$.shown') = 1) \
         SELECT g.label FROM scanned JOIN pick AS p ON p.path = scanned.path \
         JOIN tag AS g ON g.path = p.path AND g.id = p.id";
    let db = TestDatabase::open(
        "CREATE TABLE scan (path TEXT PRIMARY KEY, meta TEXT NOT NULL) STRICT;
         CREATE TABLE pick (path TEXT, id INTEGER, PRIMARY KEY (path, id)) STRICT;
         CREATE TABLE tag (path TEXT, id INTEGER, label TEXT, PRIMARY KEY (path, id)) STRICT;
         INSERT INTO scan VALUES ('shown', '{\"shown\":1}');
         INSERT INTO pick VALUES ('shown', 1)",
    );
    let open = crate::Values::Positional(vec![Text("shown".into())]);
    let mut query = db.subscribe_rows(SQL, open, |r| r.get::<_, String>(0));
    next(&mut query).await;
    // The tag's change is judged first, while the query is still unmarked.
    db.commit(
        "INSERT INTO tag VALUES ('shown', 1, 'x');
         UPDATE scan SET meta = '{broken'",
    );
    assert!(query.is_marked_for_rerun());
    db.close();
}
