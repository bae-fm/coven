use crate::test_database::{TestDatabase, TestError};
use crate::Access;

/// `seen` reads `source` through a view, and writes `parent`, which `child`
/// refers to with a cascade.
const SCHEMA: &str = "
CREATE TABLE t(id INTEGER PRIMARY KEY);
CREATE TABLE source(id INTEGER PRIMARY KEY);
CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY REFERENCES parent(id) ON DELETE CASCADE);
CREATE VIEW sources AS SELECT id FROM source;
CREATE TRIGGER seen AFTER DELETE ON t WHEN EXISTS(SELECT 1 FROM sources)
BEGIN DELETE FROM parent WHERE id=old.id; END;";

fn access(table: &str, write: bool, accessor: &str) -> Access {
    Access { table: table.into(), write, accessor: Some(accessor.into()) }
}

/// A trigger's reads through a view come under the view's name. Neither a
/// foreign key's check nor its action is among them.
#[test]
fn a_triggers_accesses_leave_out_its_tables_keys() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        let found = writer.trigger_accesses("DELETE FROM main.t").unwrap();
        assert!(found.contains(&access("source", false, "sources")), "{found:?}");
        assert!(found.contains(&access("parent", true, "seen")), "{found:?}");
        assert!(found.iter().all(|a| a.table != "child"), "{found:?}");
        let on: bool = writer.query_row("PRAGMA foreign_keys", [], |r| r.get(0)).unwrap();
        assert!(on);
    });
    db.close();
}

#[test]
fn a_discarded_savepoint_keeps_nothing_that_ran_in_it() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        writer
            .transaction(|db| {
                db.execute("INSERT INTO t VALUES(1)", [])?;
                db.discarded_savepoint(|db| {
                    db.without_triggers(&["seen"], |db| {
                        db.execute("INSERT INTO t VALUES(2)", [])?;
                        Ok::<_, TestError>(())
                    })
                })?;
                Ok::<_, TestError>(())
            })
            .unwrap();
        let rows: Vec<i64> = writer.query("SELECT id FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(rows, [1]);
    });
    db.close();
}

/// A foreign key's action is compiled like a trigger without a name.
#[test]
fn a_keys_action_has_no_name() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        let ((), found) = writer
            .accesses(|db| db.prepare_host("DELETE FROM main.parent"))
            .map_err(|error: TestError| error)
            .unwrap();
        assert!(
            found.contains(&Access { table: "child".into(), write: true, accessor: None }),
            "{found:?}"
        );
    });
    db.close();
}
