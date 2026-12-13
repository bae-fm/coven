use crate::{ColumnNulls, ProbedColumn, SchemaProbe, SelectNull};

/// Where the probe says `column`, of a statement it reads, can be NULL.
fn nulls(column: &ProbedColumn) -> &ColumnNulls {
    column.nulls.as_ref().expect("the probe reads the statement")
}

const SCHEMA: &str = "
CREATE TABLE people (id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL, note TEXT) STRICT;
CREATE TABLE issues (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, assignee_id TEXT) STRICT;
CREATE TABLE verdicts (verdict_id INTEGER PRIMARY KEY, kind TEXT NOT NULL) STRICT;
CREATE TABLE totals (id TEXT NOT NULL PRIMARY KEY, twice TEXT NOT NULL GENERATED ALWAYS AS (id || id)) STRICT;
CREATE VIEW named (person, called) AS SELECT id, name FROM people;
CREATE VIEW assigned AS SELECT i.title, p.name FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id;
CREATE VIEW assigned_back AS SELECT i.title, p.name FROM people AS p RIGHT JOIN issues AS i ON p.id = i.assignee_id;
CREATE VIEW counted AS WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c;
CREATE VIRTUAL TABLE docs USING fts5(body);
CREATE TABLE boards (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, note TEXT) STRICT;
CREATE TABLE lists (
    id TEXT NOT NULL,
    board_id TEXT NOT NULL REFERENCES boards (id),
    position INTEGER NOT NULL,
    PRIMARY KEY (id, board_id)
) STRICT;
CREATE TABLE tags (name TEXT NOT NULL COLLATE NOCASE PRIMARY KEY, color TEXT NOT NULL) STRICT;
CREATE TABLE cards (
    id TEXT NOT NULL PRIMARY KEY,
    board_id TEXT NOT NULL,
    list_id TEXT NOT NULL,
    owner_id TEXT NOT NULL REFERENCES people (id) DEFERRABLE INITIALLY DEFERRED,
    tag TEXT NOT NULL REFERENCES tags (name),
    FOREIGN KEY (list_id, board_id) REFERENCES lists (id, board_id)
) STRICT;
CREATE TABLE stickers (id TEXT NOT NULL PRIMARY KEY, board_id TEXT NOT NULL REFERENCES boards (gone)) STRICT;
CREATE VIEW board_rows AS SELECT x.id, x.title FROM boards AS x;
CREATE VIEW titled_boards AS SELECT x.id, x.title FROM boards AS x WHERE x.title <> '';
CREATE VIEW list_rows AS SELECT l.id, l.board_id, l.position FROM lists AS l;";

fn probe() -> SchemaProbe {
    SchemaProbe::open(&[SCHEMA.to_owned()], &[], &[]).unwrap()
}

/// Whether the probe says of each column of `sql` that no row of the
/// statement holds NULL in it.
fn never_null(sql: &str) -> Vec<bool> {
    let probe = probe();
    let statement = probe.prepare(sql).unwrap();
    statement.columns.iter().map(|column| !nulls(column).nullable()).collect()
}

#[track_caller]
fn assert_never_null(cases: &[(&str, &[bool])]) {
    for (sql, expected) in cases {
        assert_eq!(never_null(sql), *expected, "{sql}");
    }
}

#[test]
fn a_column_that_each_query_passes_on_stays_never_null() {
    assert_never_null(&[
        ("SELECT s.name, s.note FROM (SELECT name, note FROM people) AS s", &[true, false]),
        ("SELECT name FROM (SELECT * FROM (SELECT p.name FROM people AS p))", &[true]),
        ("WITH s(called) AS (SELECT name FROM people) SELECT called FROM s", &[true]),
        (
            "WITH s AS (SELECT name FROM people), t AS (SELECT * FROM s) SELECT t.* FROM t",
            &[true],
        ),
        ("SELECT person, called FROM named", &[true, true]),
        ("SELECT \"Called\" FROM main.named", &[true]),
        ("SELECT s.twice, s.id FROM (SELECT * FROM totals) AS s", &[true, true]),
        ("SELECT s.name FROM (SELECT name FROM people) AS s JOIN issues AS i ON 1", &[true]),
        (
            "SELECT s.name FROM (SELECT name FROM people UNION SELECT title FROM issues) AS s",
            &[true],
        ),
        (
            "SELECT s.name FROM (SELECT 'none' AS name UNION ALL SELECT name FROM people) AS s",
            &[true],
        ),
        (
            "SELECT s.name, s.n FROM (SELECT name, count(*) AS n FROM people GROUP BY name) AS s",
            &[true, false],
        ),
        ("SELECT s.name FROM (SELECT name, max(1, 2) FROM people) AS s", &[true]),
        ("SELECT s.name FROM (SELECT name, count(*) OVER () FROM people) AS s", &[true]),
        ("SELECT s._rowid_ FROM (SELECT _rowid_ FROM verdicts) AS s", &[true]),
        (
            "SELECT s.name FROM (SELECT name, (SELECT count(i.id) FROM issues AS i) FROM people) AS s",
            &[true],
        ),
        ("SELECT s.rowid FROM (SELECT rowid, body FROM docs) AS s", &[true]),
        ("SELECT _rowid_, name FROM people", &[true, true]),
        ("SELECT s.column1 FROM (VALUES (1), (2)) AS s", &[true]),
        (
            "SELECT i.title, p.name FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id",
            &[true, false],
        ),
        (
            "SELECT id, title, name FROM issues JOIN (SELECT id, name FROM people) USING (id)",
            &[true, true, true],
        ),
        (
            "SELECT * FROM issues LEFT JOIN (SELECT id, name FROM people) USING (id)",
            &[true, true, false, false],
        ),
    ]);
}

/// A CTE whose SQL has a WITH of its own reads that WITH's CTEs as any query
/// reads a CTE: none of them is the CTE being read, which would name itself.
#[test]
fn a_ctes_own_with_passes_on_never_null() {
    let sql = "WITH outer_rows AS (\
               WITH inner_rows(called) AS (SELECT name FROM people) SELECT called FROM inner_rows) \
               SELECT called FROM outer_rows";
    assert_eq!(never_null(sql), [true]);
}

#[test]
fn a_column_is_null_where_any_query_it_passes_through_gives_null() {
    assert_never_null(&[
        ("SELECT title, name FROM assigned", &[true, false]),
        ("SELECT title, name FROM assigned_back", &[true, false]),
        ("SELECT n FROM counted", &[false]),
        (
            "SELECT * FROM (SELECT id FROM issues) NATURAL LEFT JOIN (SELECT id, name FROM people)",
            &[true, false],
        ),
        (
            "SELECT s.title, s.name FROM
             (SELECT i.title, p.name FROM issues AS i FULL JOIN people AS p ON 0) AS s",
            &[false, false],
        ),
        (
            "SELECT s.title, s.name, s.kind FROM
             (SELECT i.title, p.name, v.kind FROM issues AS i
              LEFT JOIN (people AS p LEFT JOIN verdicts AS v ON v.kind = p.id)
              ON p.id = i.assignee_id) AS s",
            &[true, false, false],
        ),
        (
            "SELECT s.name FROM issues AS i LEFT JOIN
             (SELECT p.name FROM people AS p) AS s ON 0",
            &[false],
        ),
        ("SELECT s.rowid FROM issues LEFT JOIN (SELECT rowid FROM people) AS s ON 0", &[false]),
        ("SELECT title, count(*) FROM issues HAVING count(*) = 0", &[false, false]),
        ("SELECT i.title, (SELECT count(i.id)) FROM issues AS i", &[false, false]),
        (
            "SELECT i.title, (SELECT (SELECT max(i.id)) FROM people) FROM issues AS i",
            &[false, false],
        ),
        ("SELECT s.title FROM (SELECT (SELECT title FROM issues) AS title) AS s", &[false]),
        ("SELECT s.column1 FROM (VALUES (1), (NULL)) AS s", &[false]),
        (
            "WITH s AS (SELECT name FROM people EXCEPT SELECT note FROM people) SELECT name FROM s",
            &[false],
        ),
    ]);
}

#[test]
fn a_table_function_beside_a_table_leaves_the_tables_columns_alone() {
    assert_never_null(&[
        ("SELECT name, upper(value) FROM people, json_each('[1]')", &[true, false]),
        ("SELECT p.name FROM json_each('[]') LEFT JOIN people AS p ON 0", &[false]),
        ("SELECT * FROM docs", &[false]),
    ]);
}

#[test]
fn a_returning_column_holds_what_its_table_column_holds() {
    assert_never_null(&[
        ("INSERT INTO people (id, name) VALUES ('a', 'b') RETURNING name, note", &[true, false]),
        ("UPDATE verdicts SET kind = 'a' RETURNING rowid, kind", &[true, true]),
        ("DELETE FROM issues RETURNING title, assignee_id", &[true, false]),
        ("DELETE FROM issues RETURNING 1, upper(title)", &[false, false]),
    ]);
}

#[test]
fn a_returning_column_of_a_view_can_hold_null() {
    let mut probe = probe();
    probe
        .run(
            "CREATE TRIGGER change_board INSTEAD OF UPDATE ON board_rows BEGIN
                 UPDATE boards SET title = new.title WHERE id = old.id;
             END;",
        )
        .unwrap();
    let statement = probe.prepare("UPDATE board_rows SET title = '' RETURNING title").unwrap();
    assert!(nulls(&statement.columns[0]).nullable());
}

#[test]
fn a_scalar_subquery_that_returns_one_row_holds_what_it_selects() {
    assert_never_null(&[
        // SQLite names the subquery's table column as the column's origin.
        (
            "DELETE FROM issues RETURNING (SELECT title FROM issues WHERE 0),
             ((SELECT count(*) FROM people))",
            &[false, true],
        ),
        // A `*` gives several columns, so the results after it stand that far
        // from the end.
        (
            "DELETE FROM issues RETURNING (SELECT count(*) FROM people), *,
             (SELECT title FROM issues WHERE 0)",
            &[true, true, true, false, false],
        ),
        // SQLite refuses a `table.*` in a RETURNING, so each `*` gives as
        // many columns as another.
        (
            "DELETE FROM issues RETURNING *, (SELECT title FROM issues WHERE 0), *",
            &[true, true, false, false, true, true, false],
        ),
        (
            "SELECT (SELECT count(*) FROM people), (SELECT max(name) FROM people)
             UNION ALL SELECT 1, 'a'",
            &[true, false],
        ),
        (
            "SELECT s.n FROM (SELECT 0 AS n UNION ALL SELECT (SELECT total(id) FROM people)) AS s",
            &[true],
        ),
        ("SELECT s.column1 FROM (VALUES ((SELECT count(*) FROM people))) AS s", &[true]),
    ]);
}

/// What the probe says each SELECT of `sql` can give its first column.
fn first_column_selects(sql: &str) -> Vec<SelectNull> {
    let statement = probe().prepare(sql).unwrap();
    nulls(&statement.columns[0]).selects.clone()
}

/// A subquery over `boards AS b` that picks the title of `b`'s own row.
const PICKED: &str = "SELECT (SELECT x.title FROM boards AS x WHERE x.id = b.id) FROM boards AS b";

#[test]
fn a_subquery_that_picks_the_row_around_it_holds_its_not_null_column() {
    assert_eq!(first_column_selects(PICKED), [SelectNull::Never]);
}

#[test]
fn scalar_subquery_analysis_rejects_a_column_count_mismatch() {
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    connection
        .execute_batch("CREATE TABLE boards (id TEXT NOT NULL PRIMARY KEY, title TEXT)")
        .unwrap();
    connection.execute_batch("CREATE VIEW chosen AS SELECT id FROM boards").unwrap();
    let sql = "SELECT (SELECT x.* FROM chosen AS x WHERE x.id = b.id) FROM boards AS b";
    let statement = connection.prepare(sql).unwrap();
    // The metadata supplied to the analyzer says the star has two columns.
    connection
        .execute_batch("DROP VIEW chosen; CREATE VIEW chosen AS SELECT id, title FROM boards")
        .unwrap();
    let wrong_schema = crate::MainSchema::read(&connection).unwrap();
    let error = super::statement_nulls(&connection, &wrong_schema, sql, statement.column_count())
        .err()
        .expect("the scalar subquery column count disagrees");
    assert!(error.to_string().contains("scalar subquery"), "{error}");
}

#[test]
fn a_foreign_key_proof_reports_missing_metadata_for_a_known_parent() {
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    let schema = crate::MainSchema::read(&connection).unwrap();
    let sql = "SELECT (SELECT b.title FROM boards AS b WHERE b.id = l.board_id) FROM lists AS l";
    let statement = connection.prepare(sql).unwrap();
    connection.execute_batch("DROP TABLE boards").unwrap();
    let error = super::statement_nulls(&connection, &schema, sql, statement.column_count())
        .err()
        .expect("the parent table's column metadata is missing");
    assert!(error.to_string().contains("boards"), "{error}");
}

#[test]
fn a_subquery_that_picks_the_parent_of_the_row_around_it_holds_its_not_null_column() {
    let sql = "SELECT (SELECT b.title FROM boards AS b WHERE b.id = l.board_id) FROM lists AS l";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_finds_the_row_around_it_through_a_cte_and_a_subquery_in_from() {
    let sql = "SELECT (WITH mine(key, called) AS (SELECT x.id, x.title FROM boards AS x
                                                  WHERE b.id = x.id)
                      SELECT s.called FROM (SELECT m.key, m.called FROM mine AS m) AS s
                      WHERE s.key = b.id)
               FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_finds_the_row_around_it_through_a_join_on_a_two_column_key() {
    let sql = "SELECT (SELECT placed.position FROM (
                          WITH of_board AS (SELECT l.id, l.board_id, l.position FROM lists AS l
                                            WHERE l.board_id = c.board_id),
                               on_board AS (SELECT k.* FROM cards AS k
                                            WHERE k.board_id = c.board_id)
                          SELECT k.id AS card_id, l.position
                          FROM on_board AS k
                          JOIN of_board AS l ON l.id = k.list_id AND l.board_id = k.board_id
                      ) AS placed
                      WHERE placed.card_id = c.id)
               FROM cards AS c";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_finds_the_row_around_it_through_a_view() {
    let sql = "SELECT (SELECT r.title FROM board_rows AS r WHERE r.id = b.id) FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_finds_the_row_around_it_through_a_views_column_list() {
    let sql = "SELECT (SELECT n.called FROM named AS n WHERE n.person = p.id) FROM people AS p";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_finds_the_parent_of_the_row_around_it_through_a_view_in_a_cte() {
    let sql = "SELECT (WITH mine(id, board_id, position) AS (
                          SELECT r.* FROM list_rows AS r WHERE r.board_id = c.board_id)
                      SELECT m.position FROM mine AS m
                      WHERE m.id = c.list_id AND m.board_id = c.board_id)
               FROM cards AS c";
    assert_eq!(first_column_selects(sql), [SelectNull::Never]);
}

#[test]
fn a_subquery_through_a_view_that_can_leave_its_row_out_can_give_null() {
    let sql = "SELECT (SELECT r.title FROM titled_boards AS r WHERE r.id = b.id) FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_that_finds_the_row_around_it_gives_its_computed_value() {
    let sql = "SELECT (SELECT s.n FROM (SELECT x.id, row_number() OVER (ORDER BY x.title) AS n
                                       FROM boards AS x) AS s
                      WHERE s.id = b.id)
               FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Computed]);
}

#[test]
fn a_subquery_that_picks_by_a_column_that_can_be_null_can_give_null() {
    let sql = "SELECT (SELECT x.title FROM boards AS x WHERE x.note = b.note) FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_through_a_deferred_key_can_give_null() {
    let sql = "SELECT (SELECT p.name FROM people AS p WHERE p.id = c.owner_id) FROM cards AS c";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_through_a_key_of_two_collations_can_give_null() {
    let sql = "SELECT (SELECT t.color FROM tags AS t WHERE t.name = c.tag) FROM cards AS c";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_through_a_key_that_names_a_missing_column_can_give_null() {
    let sql = "SELECT (SELECT b.title FROM boards AS b WHERE b.id = s.board_id) FROM stickers AS s";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_with_another_where_term_can_give_null() {
    let sql = PICKED.replace("x.id = b.id", "x.id = b.id AND x.title <> ''");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_that_compares_two_columns_of_the_row_around_it_can_give_null() {
    let sql = PICKED.replace("x.id = b.id", "x.id = b.title");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_with_a_limit_can_give_null() {
    let sql = PICKED.replace("x.id = b.id", "x.id = b.id LIMIT 1 OFFSET 1");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_with_a_group_by_can_give_null() {
    let sql = PICKED.replace("x.id = b.id", "x.id = b.id GROUP BY x.id");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_with_a_compound_can_give_null() {
    let sql = PICKED.replace("x.id = b.id", "x.id = b.id INTERSECT SELECT 'a'");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_with_a_left_join_inside_can_give_null() {
    let sql = PICKED
        .replace("x.id = b.id", "x.id = b.id AND y.id = x.id")
        .replace("boards AS x", "boards AS x LEFT JOIN boards AS y ON 1");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_whose_row_around_a_left_join_pads_can_give_null() {
    let sql =
        PICKED.replace("FROM boards AS b", "FROM people AS p LEFT JOIN boards AS b ON b.id = p.id");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_that_reuses_the_alias_of_the_row_around_it_can_give_null() {
    let sql =
        "SELECT (SELECT s.title FROM (SELECT x.title FROM boards AS x WHERE x.id = b.id) AS s,
                      boards AS b)
               FROM boards AS b";
    assert_eq!(first_column_selects(sql), [SelectNull::Value]);
}

#[test]
fn a_subquery_that_picks_a_column_that_can_be_null_can_give_null() {
    let sql = PICKED.replace("x.title", "x.note");
    assert_eq!(first_column_selects(&sql), [SelectNull::Value]);
}

#[test]
fn a_column_that_the_where_requires_not_null_holds_none() {
    assert_never_null(&[
        ("SELECT note, id FROM people WHERE note IS NOT NULL", &[true, true]),
        ("SELECT p.note FROM people AS p WHERE p.note NOT NULL AND p.id = 'a'", &[true]),
        ("SELECT note FROM people WHERE (id = 'a' AND (note NOTNULL)) AND 1", &[true]),
        (
            "SELECT assignee_id FROM issues WHERE assignee_id IS NOT NULL
             UNION ALL SELECT note FROM people WHERE people.note IS NOT NULL",
            &[true],
        ),
        // Each SELECT of a compound is filtered by its own WHERE alone.
        (
            "SELECT note FROM people WHERE note IS NOT NULL UNION ALL SELECT note FROM people",
            &[false],
        ),
        // A filter in a query the column passes through, and on a column that
        // such a query passes on.
        ("SELECT s.note FROM (SELECT note FROM people WHERE note IS NOT NULL) AS s", &[true]),
        ("SELECT s.note FROM (SELECT note FROM people) AS s WHERE s.note IS NOT NULL", &[true]),
        // A row of NULLs fails the filter, so no join leaves its item
        // without a row, and the item's other columns hold what its table's
        // do.
        (
            "SELECT p.note, p.name FROM issues AS i LEFT JOIN people AS p ON 0
             WHERE p.note IS NOT NULL",
            &[true, true],
        ),
        (
            "SELECT p.name, p.note FROM issues AS i LEFT JOIN people AS p ON 0
             WHERE p.rowid IS NOT NULL",
            &[true, false],
        ),
        // Only a term that the whole WHERE requires filters.
        ("SELECT note FROM people WHERE note IS NOT NULL OR 1", &[false]),
        ("SELECT note FROM people WHERE NOT (note IS NOT NULL AND 0)", &[false]),
        ("SELECT note FROM people WHERE upper(note) IS NOT NULL", &[false]),
        ("SELECT p.note FROM people AS p, people AS q WHERE q.note IS NOT NULL", &[false]),
        // An aggregate with no GROUP BY gives a row over no rows, after the
        // WHERE has filtered them.
        ("SELECT note, count(*) FROM people WHERE note IS NOT NULL", &[false, false]),
        // SQLite reads a USING column's bare name as either side's value
        // after a RIGHT or FULL JOIN.
        (
            "SELECT l.note FROM people AS l FULL JOIN people AS r USING (note)
             WHERE note IS NOT NULL",
            &[false],
        ),
    ]);
}

#[test]
fn a_column_says_whether_its_from_item_can_have_no_row() {
    let probe = probe();
    // Each case's first two columns are of the items `a` and `b`.
    for (sql, expected) in [
        (
            "SELECT a.name, b.name FROM issues LEFT JOIN (people AS a JOIN people AS b) ON 1",
            [true, true],
        ),
        (
            "SELECT a.name, b.name FROM issues LEFT JOIN ((people AS a JOIN people AS b)) ON 1",
            [true, true],
        ),
        (
            "SELECT a.name, b.name FROM (people AS a JOIN people AS b) RIGHT JOIN issues ON 1",
            [true, true],
        ),
        (
            "SELECT a.name, b.name FROM issues JOIN (people AS a RIGHT JOIN people AS b ON 1) ON 1",
            [true, false],
        ),
        (
            "SELECT a.name, b.name FROM issues JOIN (people AS a FULL JOIN people AS b ON 1) ON 1",
            [true, true],
        ),
        (
            "SELECT a.name, b.name FROM (people AS a JOIN people AS b) FULL JOIN issues ON 1",
            [true, true],
        ),
        (
            "SELECT a.name, b.name FROM (people AS a JOIN people AS b) LEFT JOIN issues ON 1",
            [false, false],
        ),
        // An aggregate with no GROUP BY gives a row over no rows.
        ("SELECT a.name, b.name, count(*) FROM people AS a, people AS b", [true, true]),
        (
            "SELECT a.name, b.name, count(*) FROM people AS a, people AS b GROUP BY a.id",
            [false, false],
        ),
        // A later SELECT's items are not the ones a column comes from.
        (
            "SELECT a.name, b.name FROM people AS a, people AS b \
             UNION ALL SELECT p.name, p.name FROM issues LEFT JOIN people AS p ON 1",
            [false, false],
        ),
    ] {
        let statement = probe.prepare(sql).unwrap();
        let found = [0, 1].map(|position| nulls(&statement.columns[position]).row_can_be_missing);
        assert_eq!(found, expected, "{sql}");
    }
    // A subquery's own missing rows are its own, and a computed column comes
    // from no item.
    let statement = probe
        .prepare(
            "SELECT s.name, 1, upper(s.name) FROM \
             (SELECT p.name FROM issues LEFT JOIN people AS p ON 1) AS s",
        )
        .unwrap();
    assert!(statement.columns.iter().all(|column| !nulls(column).row_can_be_missing));
}

#[test]
fn a_column_says_what_each_select_of_a_compound_can_give_it() {
    use SelectNull::{Computed, Literal, MissingRow, Never, Value};
    let probe = probe();
    for (sql, expected) in [
        ("SELECT id, note FROM people", [vec![Never], vec![Value]]),
        (
            "SELECT id, name FROM people UNION ALL SELECT NULL, 'b' UNION SELECT upper(id), note \
             FROM people",
            [vec![Never, Literal, Computed], vec![Never, Never, Value]],
        ),
        (
            "SELECT p.id, p.rowid FROM issues LEFT JOIN people AS p ON 1 \
             UNION ALL SELECT (SELECT 'a'), true",
            [vec![MissingRow(1), Value], vec![MissingRow(1), Never]],
        ),
        // Two items' rows can be missing apart, and a padded NULL column is
        // NULL in a row of its item too.
        (
            "SELECT a.id, b.note FROM issues LEFT JOIN people AS a ON 1 LEFT JOIN people AS b ON 1",
            [vec![MissingRow(1)], vec![Value]],
        ),
        (
            "SELECT 'a', upper(p.id) FROM issues LEFT JOIN people AS p ON 1 \
             UNION ALL VALUES (NULL, 'b'), (NULL, NULL)",
            [vec![Never, Literal], vec![Computed, Value]],
        ),
        // A subquery's compound and missing rows are its own.
        (
            "SELECT s.id, s.name FROM \
             (SELECT id, upper(name) AS name FROM people UNION SELECT NULL, 'a') AS s",
            [vec![Value], vec![Computed]],
        ),
        (
            "SELECT s.id, s.id FROM (SELECT p.id FROM issues LEFT JOIN people AS p ON 1) AS s",
            [vec![Value], vec![Value]],
        ),
    ] {
        let statement = probe.prepare(sql).unwrap();
        let found = [0, 1].map(|position| nulls(&statement.columns[position]).selects.clone());
        assert_eq!(found, expected, "{sql}");
    }
}

#[test]
fn a_statement_the_parser_cant_read_says_nothing_of_its_nulls() {
    // SQLite reads a comment that never ends, and the parser doesn't.
    let probe = probe();
    let statement =
        probe.prepare("SELECT name FROM people UNION ALL SELECT NULL /* never ends").unwrap();
    assert_eq!(statement.columns[0].nulls, None);
}
