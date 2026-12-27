use crate::{Footprint, MainSchema};
use rusqlite::Connection;

const SCHEMA: &str = "CREATE TABLE a(id INTEGER PRIMARY KEY, x INTEGER, y INTEGER);
CREATE TABLE b(id INTEGER PRIMARY KEY, x INTEGER, y INTEGER);
CREATE TABLE c(id INTEGER PRIMARY KEY, x INTEGER, y INTEGER);
CREATE TABLE d(id INTEGER PRIMARY KEY, x INTEGER, y INTEGER);";

/// The qualifiers of `sql`'s sources in the order its footprint places them.
fn order(sql: &str) -> Vec<String> {
    let connection = Connection::open_in_memory().unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    let statement = connection.prepare(sql).unwrap();
    let schema = MainSchema::read(&connection).unwrap();
    let footprint = Footprint::build(&connection, &schema, sql, &statement).unwrap();
    let sources = footprint.sources.unwrap();
    sources.order.iter().map(|&source| sources.sources[source].qualifier.clone()).collect()
}

#[test]
fn an_item_that_waited_goes_as_soon_as_it_stops() {
    // Once c is placed, a and b both stop waiting, and a goes first, though
    // b comes first in the FROM: a takes values from c, which is placed, so
    // b can take values from a.
    assert_eq!(
        order("SELECT * FROM b JOIN a ON b.x = a.x WHERE a.y = (SELECT c.y FROM c WHERE c.id = 1)"),
        ["c", "a", "b"]
    );
}

#[test]
fn an_item_waits_for_the_partner_of_an_or() {
    assert_eq!(
        order("SELECT * FROM a, b WHERE a.id = 1 OR a.y = (SELECT c.y FROM c WHERE c.id = 1)"),
        ["b", "c", "a"]
    );
}

#[test]
fn an_item_of_a_core_inside_goes_as_soon_as_the_row_around_it_is_placed() {
    // c waits for a, the row of the query around its own, and once a is
    // placed, c takes values from it and goes before b.
    assert_eq!(
        order("SELECT * FROM a, b WHERE a.id = 1 AND EXISTS (SELECT 1 FROM c WHERE c.x = a.x)"),
        ["a", "c", "b"]
    );
}

#[test]
fn an_item_that_takes_values_from_a_placed_source_goes_before_one_with_a_term() {
    assert_eq!(
        order("SELECT * FROM a, b, c WHERE a.id = 1 AND b.y = 5 AND c.x = a.x"),
        ["a", "c", "b"]
    );
}

#[test]
fn a_relation_of_values_goes_before_an_item_a_placed_source_gives_values_to() {
    // Once a is placed, b takes a.x and k.key, so k goes first, and so does a
    // relation that reads k.
    assert_eq!(
        order("SELECT * FROM a JOIN b ON b.x = a.x JOIN (SELECT 7 AS key) AS k ON k.key = b.y WHERE a.id = 1"),
        ["a", "k", "b"]
    );
    assert_eq!(
        order(
            "SELECT * FROM a JOIN b ON b.x = a.x \
             JOIN (SELECT c.x AS key FROM (SELECT 7 AS key) AS k JOIN c ON c.id = k.key) AS shown \
               ON shown.key = b.y WHERE a.id = 1"
        )[..3],
        ["a", "shown", "b"]
    );
}

#[test]
fn an_item_with_a_term_goes_before_a_table_function() {
    assert_eq!(order("SELECT * FROM json_each('[1]') AS j, a WHERE a.id = 1"), ["a", "j"]);
}

#[test]
fn an_item_that_takes_a_table_functions_values_goes_after_it() {
    assert_eq!(
        order(
            "SELECT * FROM a, json_each('[1]') AS j, b WHERE a.id = 1 AND a.x = j.value AND b.id = 2"
        ),
        ["b", "j", "a"]
    );
}

#[test]
fn a_table_function_goes_before_an_item_nothing_narrows() {
    assert_eq!(order("SELECT * FROM a, json_each('[1]') AS j"), ["j", "a"]);
}

#[test]
fn items_nothing_tells_apart_go_in_from_order() {
    assert_eq!(order("SELECT * FROM b, a, c"), ["b", "a", "c"]);
}

#[test]
fn the_first_item_goes_when_every_item_waits() {
    assert_eq!(
        order("SELECT * FROM a WHERE a.y = (SELECT c.y FROM c WHERE c.x = a.x)"),
        ["a", "c"]
    );
}

#[test]
fn an_edge_passed_into_a_subquery_orders_its_items() {
    assert_eq!(
        order("SELECT * FROM a JOIN (SELECT c.x FROM b, c, d) AS s ON s.x = a.x WHERE a.id = 1"),
        ["a", "s", "c", "b", "d"]
    );
}

#[test]
fn an_item_with_every_partner_waiting_waits_in_turn() {
    // b takes values only from a, which waits for c, and d only from b, so
    // each goes after the item it takes values from.
    assert_eq!(
        order(
            "SELECT * FROM b JOIN a ON b.x = a.x
             WHERE EXISTS (SELECT 1 FROM d WHERE d.y = b.y)
             AND a.y = (SELECT c.y FROM c WHERE c.id = 1)"
        ),
        ["c", "a", "b", "d"]
    );
}

#[test]
fn a_subquery_table_with_no_condition_goes_before_the_item_that_waits_for_it() {
    assert_eq!(order("SELECT * FROM a WHERE a.x IN (SELECT c.y FROM c LIMIT 1)"), ["c", "a"]);
}

#[test]
fn a_window_query_goes_before_a_query_whose_left_join_alone_has_a_condition() {
    // The condition on c leaves out no row of d, which is every row of b.
    assert_eq!(
        order(
            "SELECT * FROM (SELECT b.id FROM b LEFT JOIN
                 (SELECT c.id FROM c WHERE c.id IS NOT NULL) AS m ON m.id = b.id) AS d
             JOIN (SELECT a.id, ROW_NUMBER() OVER (ORDER BY a.y) AS n FROM a WHERE a.x = 1) AS w
               ON d.id = w.id"
        )[..2],
        ["w", "d"]
    );
}

#[test]
fn a_query_whose_left_join_a_where_makes_inner_goes_before_a_window_query() {
    // c.x = 1 holds for no row of NULLs, so it leaves out rows of d.
    assert_eq!(
        order(
            "SELECT * FROM
                 (SELECT a.id, ROW_NUMBER() OVER (ORDER BY a.y) AS n FROM a WHERE a.x = 1) AS w
             JOIN (SELECT b.id FROM b LEFT JOIN c ON c.id = b.id WHERE c.x = 1) AS d
               ON d.id = w.id"
        )[..2],
        ["d", "w"]
    );
}
