use super::*;

/// The text makes the tables the views read, and none of the store's others.
#[test]
fn the_readable_text_makes_the_tables_outside_a_store_holds() {
    let sql = readable_objects_sql();
    for name in OUTSIDE_STORE_TABLES {
        assert!(sql.contains(&format!("CREATE TABLE {name} ")), "{name}");
    }
    assert!(!sql.contains("_coven_rows"));
    assert!(initial_schema().contains("_coven_rows"));
}
