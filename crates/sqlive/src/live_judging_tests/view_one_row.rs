//! A view that its equalities let give one row at most to a subquery that
//! takes its first row is told apart as a FROM subquery is, so the subquery
//! depends only on the columns the view names (SPEC.md section 6).

use super::lookup::follows;
use crate::test_database::TestDatabase;

/// Each folder a scan found, with the tags of a folder that failed and the
/// image it leads with, read from the scan's other tables in subqueries of
/// the scan's row.
const SCANS: &str = "CREATE TABLE scan(root TEXT NOT NULL, path TEXT NOT NULL, name TEXT,
    kind TEXT, cover TEXT, generation INTEGER, PRIMARY KEY (root, path));
CREATE TABLE tags(root TEXT NOT NULL, path TEXT NOT NULL, album TEXT, PRIMARY KEY (root, path));
CREATE TABLE skipped(root TEXT NOT NULL, path TEXT NOT NULL, position INTEGER NOT NULL,
    size INTEGER, relative TEXT, PRIMARY KEY (root, path, position));
CREATE TABLE placed(root TEXT NOT NULL, path TEXT NOT NULL, tab INTEGER, PRIMARY KEY (root, path));
CREATE VIEW listed AS SELECT scan.root AS listed_root, scan.path AS listed_key,
    scan.name AS listed_name,
    (SELECT json_array(tags.album) FROM tags
     WHERE tags.root = scan.root AND tags.path = scan.path) AS listed_tags,
    (SELECT coalesce((SELECT json_array(image.size) FROM skipped AS image
        WHERE scan.kind = 'invalid' AND image.root = scan.root AND image.path = scan.path
          AND image.position = (SELECT min(named.position) FROM skipped AS named
              WHERE named.root = scan.root AND named.path = scan.path
                AND named.relative = scan.cover)), 'null')) AS listed_cover
    FROM scan AS scan;
INSERT INTO scan VALUES ('w','a','one','invalid','c.jpg',1),('w','b','two','valid',NULL,1);
INSERT INTO tags VALUES ('w','a','First');
INSERT INTO skipped VALUES ('w','a',1,10,'c.jpg');
INSERT INTO placed VALUES ('w','a',1),('w','b',1)";

/// Each placed folder's row, read from the view by the folder's key in a
/// subquery that takes its first row.
const ROWS: &str = "SELECT (SELECT json_object('n', scan.listed_name, 't', scan.listed_tags,
        'c', scan.listed_cover)
    FROM (SELECT 1) AS one
    LEFT JOIN listed AS scan ON scan.listed_root = p.root AND scan.listed_key = p.path) AS row
FROM placed AS p WHERE p.tab = 1 ORDER BY p.path";

/// The view's key, the scan's primary key, gives the subquery one row at
/// most, so a rescan that moves only `generation`, which the view doesn't
/// name, reruns nothing, and a change to a column it names does.
#[tokio::test]
async fn a_subquery_over_a_view_keyed_by_its_equalities_reads_only_what_the_view_names() {
    let db = TestDatabase::open(SCANS);
    follows(
        &db,
        ROWS,
        vec![],
        &[
            ("UPDATE scan SET generation = generation + 1", false),
            ("UPDATE scan SET name = 'uno' WHERE path = 'a'", true),
        ],
    )
    .await;
    db.close();
}
