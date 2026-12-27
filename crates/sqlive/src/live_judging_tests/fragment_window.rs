//! An ordered LIMIT whose sort columns sit anywhere in the result, in a `*`
//! too, and in a FROM subquery's or a view's, as a spread fragment's, narrows
//! to the rows that sort at or before its last row (SPEC.md section 6).

use super::lookup::follows;
use crate::test_database::TestDatabase;

/// A queue of releases, each with its release and album. No statement below
/// names a `seen` column. Places 1 to 4 hold releases r1 to r4.
const QUEUE: &str = "
CREATE TABLE queue(
    position INTEGER PRIMARY KEY, release TEXT NOT NULL UNIQUE, state TEXT NOT NULL,
    seen INTEGER) STRICT;
CREATE TABLE releases(id TEXT PRIMARY KEY, album TEXT NOT NULL, seen INTEGER) STRICT;
CREATE TABLE albums(id TEXT PRIMARY KEY, title TEXT NOT NULL, seen INTEGER) STRICT;
INSERT INTO queue(position, release, state) VALUES
    (1, 'r1', 'queued'), (2, 'r2', 'queued'), (3, 'r3', 'queued'), (4, 'r4', 'queued');
INSERT INTO releases(id, album) VALUES ('r1', 'a1'), ('r2', 'a2'), ('r3', 'a3'), ('r4', 'a4');
INSERT INTO albums(id, title) VALUES ('a1', 'one'), ('a2', 'two'), ('a3', 'three'),
    ('a4', 'four')";

/// Writes of the rows after the window's last, each to a column the window
/// names, rerun nothing, and writes inside it do.
const WRITES: &[(&str, bool)] = &[
    // The rows are told apart by the sort and the joins, so a column the
    // statement doesn't name reruns nothing, in the window too.
    ("UPDATE queue SET seen = 1 WHERE position = 1", false),
    ("UPDATE releases SET seen = 1 WHERE id = 'r1'", false),
    ("UPDATE albums SET seen = 1 WHERE id = 'a1'", false),
    ("UPDATE queue SET state = 'active' WHERE position = 3", false),
    ("UPDATE queue SET state = 'active' WHERE position = 4", false),
    ("UPDATE releases SET album = 'a1' WHERE id = 'r4'", false),
    ("UPDATE albums SET title = 'FOUR' WHERE id = 'a4'", false),
    ("INSERT INTO queue(position, release, state) VALUES (9, 'r9', 'queued')", false),
    ("UPDATE queue SET state = 'failed' WHERE position = 2", true),
    ("UPDATE albums SET title = 'ONE' WHERE id = 'a1'", true),
    ("DELETE FROM queue WHERE position = 1", true),
    // The window now ends at place 3.
    ("UPDATE queue SET state = 'queued' WHERE position = 3", true),
    ("UPDATE queue SET state = 'queued' WHERE position = 4", false),
];

/// The queue window as an app composes it from fragments: each spread a FROM
/// subquery selected by `*`, the sort column in the first one.
#[tokio::test]
async fn a_window_of_spread_fragments_ordered_by_a_fragments_column_ends_at_its_last_row() {
    let db = TestDatabase::open(QUEUE);
    follows(
        &db,
        "SELECT entry.*, release.*, album.* \
         FROM (SELECT kept.position, kept.release AS release_id, kept.state \
               FROM queue AS kept) AS entry \
         LEFT JOIN (SELECT r.id AS release_key, r.album FROM releases AS r) AS release \
                ON release.release_key = entry.release_id \
         LEFT JOIN (SELECT a.id AS album_key, a.title FROM albums AS a) AS album \
                ON album.album_key = release.album \
         WHERE entry.position >= ?1 \
         ORDER BY entry.position LIMIT ?2",
        vec![crate::SqlValue::Integer(0), crate::SqlValue::Integer(2)],
        WRITES,
    )
    .await;
    db.close();
}

/// A sort column after a `*`, in a `*`, or named by its alias or position
/// after one, bounds the window as one listed first does: of a table, and of
/// a fragment within a fragment.
#[tokio::test]
async fn a_window_whose_sort_column_sits_after_or_in_a_star_ends_at_its_last_row() {
    for sql in [
        "SELECT r.*, q.position, q.state FROM queue AS q \
         JOIN releases AS r ON r.id = q.release ORDER BY q.position LIMIT 2",
        "SELECT * FROM queue ORDER BY position LIMIT 2",
        "SELECT r.*, q.* FROM queue AS q JOIN releases AS r ON r.id = q.release \
         ORDER BY q.position LIMIT 2",
        "SELECT outer_entry.* FROM (SELECT inner_entry.* FROM \
             (SELECT kept.position, kept.release, kept.state FROM queue AS kept) AS inner_entry) \
         AS outer_entry ORDER BY outer_entry.position LIMIT 2",
        "WITH entry AS (SELECT * FROM queue) SELECT entry.* FROM entry \
         ORDER BY entry.position LIMIT 2",
    ] {
        let db = TestDatabase::open(QUEUE);
        follows(
            &db,
            sql,
            vec![],
            &[
                ("UPDATE queue SET state = 'active' WHERE position = 3", false),
                ("UPDATE queue SET state = 'active' WHERE position = 4", false),
                ("UPDATE queue SET state = 'failed' WHERE position = 2", true),
                ("DELETE FROM queue WHERE position = 1", true),
                ("UPDATE queue SET state = 'queued' WHERE position = 3", true),
                ("UPDATE queue SET state = 'queued' WHERE position = 4", false),
            ],
        )
        .await;
        db.close();
    }
}

/// Names whose order the collations decide, in a column that declares NOCASE
/// and in one the ORDER BY collates.
const NAMES: &str = "
CREATE TABLE names(id INTEGER PRIMARY KEY, name TEXT NOT NULL COLLATE NOCASE,
    plain TEXT NOT NULL, note INTEGER) STRICT;
INSERT INTO names VALUES (1, 'a', 'a', 0), (2, 'B', 'B', 0), (3, 'c', 'c', 0),
    (4, 'D', 'D', 0)";

/// A fragment's column sorts in the collation it passes on, or the one the
/// term writes, and an expression over its columns sorts as one over the
/// table's.
#[tokio::test]
async fn a_window_ordered_by_a_fragments_column_sorts_as_the_column_does() {
    for sql in [
        "SELECT item.* FROM (SELECT n.name, n.id, n.note FROM names AS n) AS item \
         ORDER BY item.name, item.id LIMIT 2",
        "SELECT item.* FROM (SELECT n.plain AS shown, n.id, n.note FROM names AS n) AS item \
         ORDER BY item.shown COLLATE NOCASE, item.id LIMIT 2",
        "SELECT item.* FROM (SELECT n.plain AS shown, n.id, n.note FROM names AS n) AS item \
         ORDER BY lower(item.shown), item.id LIMIT 2",
    ] {
        let db = TestDatabase::open(NAMES);
        let sql = if sql.contains("lower(") {
            sql.replace("SELECT item.* FROM", "SELECT item.*, lower(item.shown) FROM")
        } else {
            sql.to_owned()
        };
        follows(
            &db,
            sql.leak(),
            vec![],
            &[
                ("UPDATE names SET note = 1 WHERE id = 3", false),
                ("UPDATE names SET note = 1 WHERE id = 4", false),
                ("INSERT INTO names VALUES (5, 'E', 'E', 0)", false),
                ("INSERT INTO names VALUES (6, 'Ab', 'Ab', 0)", true),
                ("UPDATE names SET note = 1 WHERE id = 2", false),
                ("UPDATE names SET note = 2 WHERE id = 6", true),
            ],
        )
        .await;
        db.close();
    }
}

/// A window ordered by a header's columns, then an entry's, both from
/// fragments: the entries' table takes the entries at or before the last,
/// and those under an earlier header.
#[tokio::test]
async fn a_window_ordered_across_two_fragments_bounds_both_tables() {
    let db = TestDatabase::open(
        "CREATE TABLE heads(id INTEGER PRIMARY KEY, place INTEGER NOT NULL, note INTEGER);
         CREATE TABLE lines(id INTEGER PRIMARY KEY, head INTEGER NOT NULL, place INTEGER NOT NULL,
             note INTEGER);
         CREATE INDEX lines_head ON lines(head);
         INSERT INTO heads VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0);
         INSERT INTO lines VALUES (1, 1, 1, 0), (2, 1, 2, 0), (3, 2, 1, 0), (4, 2, 2, 0),
             (5, 3, 1, 0)",
    );
    follows(
        &db,
        "SELECT head.*, line.* \
         FROM (SELECT h.id AS head_id, h.place AS head_place, h.note AS head_note \
               FROM heads AS h) AS head \
         JOIN (SELECT l.id AS line_id, l.head, l.place, l.note FROM lines AS l) AS line \
           ON line.head = head.head_id \
         ORDER BY head.head_place, head.head_id, line.place, line.line_id LIMIT 3",
        vec![],
        &[
            ("UPDATE heads SET note = 1 WHERE id = 3", false),
            ("UPDATE lines SET note = 1 WHERE id = 5", false),
            ("UPDATE lines SET note = 1 WHERE id = 4", false),
            ("UPDATE lines SET note = 1 WHERE id = 3", true),
            ("UPDATE lines SET note = 1 WHERE id = 2", true),
            ("INSERT INTO lines VALUES (6, 1, 3, 0)", true),
            ("UPDATE lines SET note = 2 WHERE id = 3", false),
        ],
    )
    .await;
    db.close();
}

/// A table a fragment's LEFT JOIN adds takes no bound from the fragment: a
/// row added to it can take a row of NULLs, which sorts first, out of the
/// window.
#[tokio::test]
async fn a_column_of_a_fragments_left_join_bounds_no_table_inside_it() {
    let db = TestDatabase::open(
        "CREATE TABLE a(id INTEGER PRIMARY KEY);
         CREATE TABLE b(id INTEGER PRIMARY KEY, a INTEGER NOT NULL, place INTEGER NOT NULL);
         INSERT INTO a VALUES (1), (2), (3);
         INSERT INTO b VALUES (2, 2, 5), (3, 3, 6)",
    );
    follows(
        &db,
        "SELECT item.* FROM (SELECT x.id, y.place FROM a AS x LEFT JOIN b AS y ON y.a = x.id) \
         AS item ORDER BY item.place, item.id LIMIT 2",
        vec![],
        &[("INSERT INTO b VALUES (1, 1, 100)", true)],
    )
    .await;
    db.close();
}

/// A list's table as a domain keeps it: each sort a generated column that is
/// never NULL, an unknown year above every year and the title descending in a
/// reversed collation, with an index for each. Album a4 has no year.
const LISTING: &str = "
CREATE TABLE listing(
    album_id TEXT PRIMARY KEY, title TEXT NOT NULL, year INTEGER, note INTEGER,
    sort_year INTEGER NOT NULL GENERATED ALWAYS AS (coalesce(year, 4294967296)) VIRTUAL,
    sort_title_back TEXT NOT NULL COLLATE reversed GENERATED ALWAYS AS (title) VIRTUAL) STRICT;
CREATE INDEX listing_year ON listing(sort_year, album_id);
CREATE INDEX listing_title_back ON listing(sort_title_back, album_id);
CREATE TABLE tracks(id INTEGER PRIMARY KEY, album_id TEXT NOT NULL) STRICT;
CREATE INDEX tracks_album ON tracks(album_id);
INSERT INTO listing(album_id, title, year) VALUES ('a1', 'b', 1990), ('a2', 'd', 1995),
    ('a3', 'f', 2000), ('a4', 'h', NULL), ('a5', 'j', 2005);
INSERT INTO tracks(album_id) VALUES ('a1'), ('a2'), ('a3'), ('a4'), ('a5');
-- The domain's fragment, which reads no value from outside, as sqlive-compose
-- writes it: a view named for its crate, with a derived fact as a per-row
-- subquery.
CREATE VIEW views__albumlisting AS
    SELECT l.album_id, l.title, l.year, l.note, l.sort_year, l.sort_title_back,
           (SELECT count(*) FROM tracks AS t WHERE t.album_id = l.album_id) AS track_count
    FROM listing AS l;
-- An interface's fragment over it, selecting the columns its screen shows: a
-- view that names the domain's view.
CREATE VIEW app__gridalbum AS
    SELECT d.album_id, d.title, d.sort_year, d.sort_title_back, d.track_count
    FROM views__albumlisting AS d";

/// The windows a list reads from a key, each as one row comparison over the
/// sort's columns: over the table, with the track count written in its own
/// result columns, over the domain's view, and over the interface's view of
/// it. Each comes with whether a track added to an album past its last row
/// reruns it: the bound reaches no table that a subquery inside the view
/// reads (SPEC.md section 6).
fn listing_windows(sort: &str) -> [(String, bool); 3] {
    let window = |columns: &str, from: &str| {
        format!(
            "SELECT g.{sort}, g.album_id, g.title, {columns} FROM {from} AS g \
             WHERE (g.{sort}, g.album_id) >= (?1, ?2) ORDER BY g.{sort}, g.album_id LIMIT 2"
        )
    };
    let counted = "(SELECT count(*) FROM tracks AS t WHERE t.album_id = g.album_id)";
    [
        (window(counted, "listing"), false),
        (window("g.track_count", "views__albumlisting"), true),
        (window("g.track_count", "app__gridalbum"), true),
    ]
}

/// A list window that spreads a fragment with no inputs, which sqlive-compose
/// writes as a view, and orders by the view's sort columns, reruns after the
/// same writes to the table as the window over the table: a write past its
/// last row reruns nothing, through a fragment over the fragment too. A track
/// added past its last row reruns the windows over the views alone.
#[tokio::test]
async fn a_window_over_a_spread_fragments_view_narrows_its_table_as_one_over_the_table() {
    fn reversed(left: &str, right: &str) -> std::cmp::Ordering {
        right.cmp(left)
    }
    let year_writes: &[(&str, bool)] = &[
        // The window holds a1 (1990) and a2 (1995).
        ("UPDATE listing SET note = 1 WHERE album_id = 'a3'", false),
        ("UPDATE listing SET title = 'z' WHERE album_id = 'a3'", false),
        ("UPDATE listing SET year = NULL WHERE album_id = 'a5'", false),
        ("INSERT INTO listing(album_id, title, year) VALUES ('a6', 'k', 2010)", false),
        ("INSERT INTO listing(album_id, title) VALUES ('a8', 'm')", false),
        ("INSERT INTO tracks(album_id) VALUES ('a2')", true),
        ("UPDATE listing SET title = 'c' WHERE album_id = 'a2'", true),
        ("INSERT INTO listing(album_id, title, year) VALUES ('a7', 'e', 1992)", true),
        // The window now holds a7 (1992) and a2 (1995).
        ("DELETE FROM listing WHERE album_id = 'a1'", true),
        ("UPDATE listing SET year = 1999 WHERE album_id = 'a3'", false),
        ("UPDATE listing SET year = 1993 WHERE album_id = 'a3'", true),
    ];
    let title_writes: &[(&str, bool)] = &[
        // The window holds j (a5) and h (a4).
        ("UPDATE listing SET year = 1980 WHERE album_id = 'a1'", false),
        ("INSERT INTO listing(album_id, title, year) VALUES ('a6', 'c', 2010)", false),
        ("UPDATE listing SET title = 'a' WHERE album_id = 'a3'", false),
        ("INSERT INTO listing(album_id, title, year) VALUES ('a7', 'k', 2001)", true),
        // The window now holds k (a7) and j (a5).
        ("UPDATE listing SET title = 'i' WHERE album_id = 'a3'", false),
        ("UPDATE listing SET title = 'z' WHERE album_id = 'a3'", true),
    ];
    let cases = [
        ("sort_year", crate::SqlValue::Integer(0), year_writes),
        ("sort_title_back", crate::SqlValue::Text(b"~".to_vec()), title_writes),
    ];
    for (sort, first, writes) in cases {
        for (sql, track_reruns) in listing_windows(sort) {
            let db = TestDatabase::open_with(
                LISTING,
                crate::test_database::TestOptions {
                    collations: vec![("reversed", reversed)],
                    ..Default::default()
                },
            );
            // a3 sorts after each window's last row.
            let mut writes = writes.to_vec();
            writes.insert(0, ("INSERT INTO tracks(album_id) VALUES ('a3')", track_reruns));
            let key = vec![first.clone(), crate::SqlValue::Text(Vec::new())];
            follows(&db, sql.leak(), key, &writes).await;
            db.close();
        }
    }
}
