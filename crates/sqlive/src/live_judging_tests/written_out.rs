//! A view or a WITH entry narrows as its SELECT written out as a FROM
//! subquery does (SPEC.md sections 4 and 6): a LIMIT whose ORDER BY tells
//! rows apart through one depends only on the columns its SQL names and the
//! statement reads.

use super::lookup::follows;
use crate::test_database::TestDatabase;

/// People, each found by a search that ranks them by name, through a view
/// that names some of their columns.
const PEOPLE: &str = "CREATE TABLE people(id TEXT PRIMARY KEY NOT NULL, name TEXT,
    sort_name TEXT, name_source TEXT, created_at TEXT);
INSERT INTO people VALUES ('a', 'Ann', 'ann', 'tag', '1'), ('b', 'Bob', 'bob', 'tag', '1'),
    ('c', 'Cy', 'cy', 'tag', '1');
CREATE VIEW record AS SELECT person.id AS person_id, person.name, person.sort_name
    FROM people AS person;";

/// The first people a WITH entry over the view `record` ranks.
const RANKED_THROUGH_VIEW: &str = "WITH ranked AS (SELECT r.person_id, r.name FROM record AS r)
SELECT ranked.name FROM ranked ORDER BY ranked.person_id LIMIT 2";

/// `RANKED_THROUGH_VIEW` with the WITH entry and the view written out.
const RANKED_THROUGH_VIEW_WRITTEN_OUT: &str = "SELECT ranked.name
FROM (SELECT r.person_id, r.name
      FROM (SELECT person.id AS person_id, person.name, person.sort_name
            FROM people AS person) AS r) AS ranked
ORDER BY ranked.person_id LIMIT 2";

/// The first people a WITH entry that reads the table ranks.
const RANKED: &str = "WITH ranked AS (SELECT person.id, person.name, person.sort_name
    FROM people AS person)
SELECT ranked.name FROM ranked ORDER BY ranked.id LIMIT 2";

/// `RANKED` with the WITH entry written out.
const RANKED_WRITTEN_OUT: &str = "SELECT ranked.name
FROM (SELECT person.id, person.name, person.sort_name FROM people AS person) AS ranked
ORDER BY ranked.id LIMIT 2";

/// Whether `sql` reruns after each of `writes` as each says, on a database
/// of its own.
async fn follows_people(sql: &'static str, writes: &[(&str, bool)]) {
    let db = TestDatabase::open(PEOPLE);
    follows(&db, sql, vec![], writes).await;
    db.close();
}

/// A write to a column the view's SQL doesn't name reruns neither statement,
/// and one to a column both read reruns both.
#[tokio::test]
async fn a_column_a_view_doesnt_name_reads_as_written_out() {
    let writes = [
        ("UPDATE people SET name_source = 'typed' WHERE id = 'a'", false),
        ("UPDATE people SET name = 'Anna' WHERE id = 'a'", true),
    ];
    follows_people(RANKED_THROUGH_VIEW_WRITTEN_OUT, &writes).await;
    follows_people(RANKED_THROUGH_VIEW, &writes).await;
}

/// A write to a column the view names and nothing reads reruns neither
/// statement, and one to a column both read reruns both.
#[tokio::test]
async fn a_column_a_view_names_and_nothing_reads_reads_as_written_out() {
    let writes = [
        ("UPDATE people SET sort_name = 'anna' WHERE id = 'a'", false),
        ("UPDATE people SET name = 'Anna' WHERE id = 'a'", true),
    ];
    follows_people(RANKED_THROUGH_VIEW_WRITTEN_OUT, &writes).await;
    follows_people(RANKED_THROUGH_VIEW, &writes).await;
}

/// A write to a column the WITH entry's SQL doesn't name reruns neither
/// statement, and one to a column both read reruns both.
#[tokio::test]
async fn a_column_a_with_entry_doesnt_name_reads_as_written_out() {
    let writes = [
        ("UPDATE people SET created_at = '2' WHERE id = 'a'", false),
        ("UPDATE people SET name = 'Anna' WHERE id = 'a'", true),
    ];
    follows_people(RANKED_WRITTEN_OUT, &writes).await;
    follows_people(RANKED, &writes).await;
}

/// A write to a column the WITH entry names and nothing reads reruns neither
/// statement, and one to a column both read reruns both.
#[tokio::test]
async fn a_column_a_with_entry_names_and_nothing_reads_reads_as_written_out() {
    let writes = [
        ("UPDATE people SET sort_name = 'anna' WHERE id = 'a'", false),
        ("UPDATE people SET name = 'Anna' WHERE id = 'a'", true),
    ];
    follows_people(RANKED_WRITTEN_OUT, &writes).await;
    follows_people(RANKED, &writes).await;
}
