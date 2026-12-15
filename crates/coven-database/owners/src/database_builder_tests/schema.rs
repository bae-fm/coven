use crate::{
    test_support::{database_error, TestStore},
    test_utils::{notes_migrations, notes_tables},
};
use coven_database_base::*;
use coven_database_transactions::*;

async fn rejects(sql: &'static str, tables: Vec<SyncedTable>, expected: SchemaError) {
    let store = TestStore::new();
    let error = store.schema(tables, sql).await.err().expect("invalid schema must fail");
    match database_error(error) {
        DbError::Schema(error) => assert_eq!(error, expected),
        error => panic!("expected {expected:?}, received {error:?}"),
    }
}

pub(super) fn shared(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}
fn independent(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::IndependentUuid)
}

/// SET DEFAULT is refused by the migration that adds it and by a later open
/// of the same schema, for a child and a parent that are synced or not, each
/// action, and each default of the column.
async fn set_default_is_refused(
    child_synced: bool,
    parent_synced: bool,
    action: &str,
    default: &str,
) {
    let store = TestStore::new();
    let tables = || {
        let mut tables = Vec::new();
        if child_synced {
            tables.push(shared("CHILD"));
        }
        if parent_synced {
            tables.push(shared("PARENT"));
        }
        tables
    };
    let schema = format!("CREATE TABLE Parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE Child(id TEXT NOT NULL PRIMARY KEY, parent TEXT {default} REFERENCES pArEnT(id) {action})");
    let migration_schema = schema.clone();
    let expected = SchemaError::SetDefault {
        table: "Child".into(),
        key: "(\"parent\") REFERENCES \"pArEnT\" (\"id\")".into(),
    };
    let error = store
        .builder(
            tables(),
            vec![Migration::addition_with(1, "foreign key", move |sql| {
                sql.execute_batch(&migration_schema)?;
                Ok(())
            })],
        )
        .open()
        .await
        .err()
        .expect("SET DEFAULT must fail migration");
    assert!(matches!(database_error(error), DbError::Schema(found) if found == expected));
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    db.inspect_writer(|writer, call| {
        assert_eq!(
            coven_database_base::transaction_constants::schema_version(writer, call).unwrap(),
            0
        );
        assert_eq!(
            writer
                .query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE name IN ('Parent','Child')",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        writer.batch(&schema).unwrap();
    });
    db.close().await.unwrap();
    for read_only in [false, true] {
        let builder = store.builder(tables(), vec![]);
        let error = if read_only {
            builder.open_read_only().await.map(|_| ())
        } else {
            builder.open().await.map(|_| ())
        }
        .expect_err("SET DEFAULT must fail open");
        assert!(matches!(database_error(error), DbError::Schema(found) if found == expected));
    }
}

// One test for each combination, so nextest runs them in parallel.
coven_foundation::test_cases! {
    tokio::test;
    set_default_is_refused;
    set_default_on_delete_is_refused_for_both_synced_with_no_default(true, true, "ON DELETE SET DEFAULT", "");
    set_default_on_delete_is_refused_for_both_synced_with_a_default(true, true, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_delete_is_refused_for_both_synced_with_a_not_null_default(true, true, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_no_default(true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "");
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_a_default(true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_a_not_null_default(true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_no_default(true, false, "ON DELETE SET DEFAULT", "");
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_default(true, false, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_not_null_default(true, false, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_no_default(true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_default(true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_not_null_default(true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_no_default(false, true, "ON DELETE SET DEFAULT", "");
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_default(false, true, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_not_null_default(false, true, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_no_default(false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_default(false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'");
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_not_null_default(false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'");
}

/// Owner-only tables get no exemption from the ordinary schema rules: SET
/// DEFAULT is refused by the migration that adds it and by a later open of the
/// same schema, as for any synced table (§9.6).
#[tokio::test]
async fn owner_tables_refuse_set_default_on_open_and_after_migrating() {
    const SCHEMA: &str = "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT DEFAULT 'fallback' REFERENCES parent(id) ON DELETE SET DEFAULT)";
    let store = TestStore::new();
    let tables = || vec![shared("parent").owner_only(), shared("child").owner_only()];
    let expected = SchemaError::SetDefault {
        table: "child".into(),
        key: "(\"p\") REFERENCES \"parent\" (\"id\")".into(),
    };
    let error = store
        .builder(
            tables(),
            vec![Migration::addition_with(1, "foreign key", |sql| {
                sql.execute_batch(SCHEMA)?;
                Ok(())
            })],
        )
        .open()
        .await
        .err()
        .expect("SET DEFAULT must fail the migration");
    assert!(matches!(database_error(error), DbError::Schema(found) if found == expected));
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    db.inspect_writer(|writer, _| writer.batch(SCHEMA).unwrap());
    db.close().await.unwrap();
    let error = store
        .builder(tables(), vec![])
        .open()
        .await
        .map(|_| ())
        .expect_err("SET DEFAULT must fail open");
    assert!(matches!(database_error(error), DbError::Schema(found) if found == expected));
}

#[tokio::test]
async fn a_set_default_migration_preserves_the_previous_schema_and_rows() {
    const INITIAL: &str = "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent(id) ON DELETE CASCADE)";
    for event in ["DELETE", "UPDATE"] {
        let store = TestStore::new();
        let tables = || vec![shared("parent"), shared("child")];
        let db = store.schema(tables(), INITIAL).await.unwrap();
        crate::write::tests::sql(
            &db,
            "INSERT INTO parent VALUES('p'); INSERT INTO child VALUES('c','p')",
        )
        .await
        .unwrap();
        db.close().await.unwrap();
        let schema = format!("CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent(id) ON {event} SET DEFAULT); INSERT INTO rebuilt SELECT * FROM child; DROP TABLE child; ALTER TABLE rebuilt RENAME TO child");
        let error = store
            .builder(
                tables(),
                vec![
                    Migration::addition(1, "schema", INITIAL),
                    Migration::breaking_with(
                        2,
                        "change reference",
                        move |sql| {
                            sql.execute_batch(&schema)?;
                            Ok(())
                        },
                        coven_database_base::OldWrites::Drop,
                        tables(),
                    ),
                ],
            )
            .open()
            .await
            .err()
            .expect("SET DEFAULT must fail migration");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::SetDefault {table, key}) if table == "child" && key == "(\"p\") REFERENCES \"parent\" (\"id\")")
        );
        let db = store.schema(tables(), INITIAL).await.unwrap();
        assert_eq!(db.schema_version().await.unwrap(), 1);
        db.read(|sql| {
            assert_eq!(sql.query_row("SELECT p FROM child WHERE id='c'", [], |r| r.get::<_, String>(0))?, "p");
            assert_eq!(sql.query_row("SELECT sql FROM sqlite_schema WHERE name='child'", [], |r| r.get::<_, String>(0))?, "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent(id) ON DELETE CASCADE)");
            assert_eq!(sql.query_row("SELECT count(*) FROM sqlite_schema WHERE name='rebuilt'", [], |r| r.get::<_, i64>(0))?, 0);
            Ok::<_, DbError>(())
        }).await.unwrap();
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn opening_does_not_validate_existing_uuid_values() {
    let store = TestStore::new();
    let schema = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)";
    let db = store.schema(notes_tables(), schema).await.unwrap();
    db.inspect_writer(|writer, _| {
        writer.batch("INSERT INTO notes VALUES('not a uuid')").unwrap();
    });
    db.close().await.unwrap();
    store.schema(notes_tables(), schema).await.unwrap().close().await.unwrap();
    store
        .builder(notes_tables(), vec![Migration::addition(1, "notes", schema)])
        .open_read_only()
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn opening_ten_thousand_independent_rows_does_not_scan_app_tables() {
    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    db.inspect_writer(|writer, _| {
        writer.batch("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000) INSERT INTO notes(id,title) SELECT printf('00000000-0000-4000-8000-%012x',i),'title' FROM n").unwrap();
    });
    db.close().await.unwrap();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    let statements = db.inspect_writer(|writer, _| writer.profiled_statements());
    assert!(!statements.is_empty(), "the open must be traced");
    for sqlive::ProfiledStatement { sql: statement, fullscan_steps: steps, .. } in statements {
        // Metadata enumeration may scan sqlite_schema and pragma virtual
        // tables, and SQLite loads its statistics whole. `PRAGMA optimize`
        // analyzes again only a table SQLite keeps no statistics for, which
        // is an empty one: it reads no rows of it.
        let empty = |table: &str| {
            db.inspect_writer(|writer, _| {
                writer
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get::<_, i64>(0))
                    .unwrap()
                    == 0
            })
        };
        if steps > 0 {
            assert!(
                statement.contains("sqlite_schema")
                    || statement.contains("pragma_")
                    || statement.contains("sqlite_stat1")
                    || statement.strip_prefix("ANALYZE ").is_some_and(empty),
                "app table scan ({steps} steps): {statement}"
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn unguarded_shared_triggers_are_refused_on_open_and_after_migrating() {
    for schema in [
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE TRIGGER edited AFTER UPDATE ON notes BEGIN SELECT 1; END",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE TRIGGER edited AFTER UPDATE ON notes WHEN NOT coven_applying() OR 1 BEGIN SELECT 1; END",
    ] {
        let tables = || vec![independent("notes").shared_trigger("edited")];
        let expected = SchemaError::SharedTriggerGuard {
            table: "notes".into(), trigger: "edited".into()
        };
        rejects(schema, tables(), expected.clone()).await;
        let store = TestStore::new();
        let db = store.builder(vec![], vec![]).open().await.unwrap();
        db.inspect_writer(|db, _| db.batch(schema).unwrap());
        db.close().await.unwrap();
        for read_only in [false, true] {
            let builder = store.builder(tables(), vec![]);
            let error = if read_only {
                builder.open_read_only().await.map(|_| ())
            } else {
                builder.open().await.map(|_| ())
            }.expect_err("unguarded shared trigger must fail open");
            assert!(matches!(database_error(error), DbError::Schema(found) if found == expected));
        }
    }
}

#[tokio::test]
async fn opening_an_existing_schema_rechecks_declarations() {
    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    db.close().await.unwrap();
    let error = store
        .builder(vec![independent("notes").key_columns(["title"])], notes_migrations())
        .open()
        .await
        .err()
        .unwrap();
    assert!(
        matches!(database_error(error), DbError::Schema(SchemaError::KeyColumns { table }) if table == "notes")
    );
}

#[tokio::test]
async fn opening_an_existing_schema_refuses_an_impossible_local_action() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    db.inspect_writer(|db, _| db.batch("CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY, parent TEXT NOT NULL REFERENCES parent(id) ON UPDATE SET NULL)").unwrap());
    db.close().await.unwrap();
    for read_only in [false, true] {
        let builder = store.builder(vec![], vec![]);
        let error = if read_only {
            builder.open_read_only().await.map(|_| ())
        } else {
            builder.open().await.map(|_| ())
        }
        .expect_err("invalid existing schema");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::ImpossibleAction { table, column }) if table == "child" && column == "parent")
        );
    }
}

#[tokio::test]
async fn nullable_primary_keys_are_refused_on_open_and_after_migrating() {
    for (schema, key, column) in [
        ("CREATE TABLE notes(id TEXT PRIMARY KEY)", vec!["id"], "id"),
        (
            "CREATE TABLE notes(id TEXT NOT NULL,seq INT,PRIMARY KEY(id,seq))",
            vec!["id", "seq"],
            "seq",
        ),
    ] {
        let store = TestStore::new();
        let tables = || vec![shared("notes").key_columns(key.clone())];
        let error =
            store.schema(tables(), schema).await.err().expect("nullable key must fail migration");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::NullableKey { table, column: found }) if table == "notes" && found == column)
        );
        let db = store.builder(vec![], vec![]).open().await.unwrap();
        db.inspect_writer(|db, _| db.batch(schema).unwrap());
        db.close().await.unwrap();
        let error = store
            .builder(tables(), vec![])
            .open()
            .await
            .err()
            .expect("nullable key must fail open");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::NullableKey { table, column: found }) if table == "notes" && found == column)
        );
    }
}

/// Ben's music app keeps the paths he played recently in a device-local
/// table. Keyed `path TEXT PRIMARY KEY`, it could hold a row keyed NULL,
/// which no key names, so coven refuses it as it does a synced table's;
/// keys that can't hold NULL open (§9.2).
#[tokio::test]
async fn device_local_nullable_primary_keys_are_refused_on_open_and_after_migrating() {
    for (schema, column) in [
        ("CREATE TABLE recent(path TEXT PRIMARY KEY, played TEXT)", "path"),
        ("CREATE TABLE recent(path TEXT NOT NULL, seq INT, PRIMARY KEY(path,seq))", "seq"),
        ("CREATE TABLE recent(id INTEGER PRIMARY KEY DESC, path TEXT)", "id"),
    ] {
        let store = TestStore::new();
        let error = store.schema(vec![], schema).await.err().expect("nullable key must fail");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::NullableKey { table, column: found }) if table == "recent" && found == column),
            "{schema}"
        );
        let db = store.builder(vec![], vec![]).open().await.unwrap();
        db.inspect_writer(|db, _| db.batch(schema).unwrap());
        db.close().await.unwrap();
        let error = store.builder(vec![], vec![]).open().await.err().expect("must fail open");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::NullableKey { table, column: found }) if table == "recent" && found == column),
            "{schema}"
        );
    }
    for schema in [
        "CREATE TABLE recent(path TEXT NOT NULL PRIMARY KEY, played TEXT)",
        "CREATE TABLE recent(path TEXT PRIMARY KEY, played TEXT) STRICT",
        "CREATE TABLE recent(path TEXT PRIMARY KEY, played TEXT) WITHOUT ROWID",
        "CREATE TABLE recent(id INTEGER PRIMARY KEY, path TEXT)",
        "CREATE TABLE recent(path TEXT NOT NULL PRIMARY KEY, played TEXT)",
        // A virtual table and its shadow tables are SQLite's own.
        "CREATE VIRTUAL TABLE recent USING fts5(path)",
    ] {
        let store = TestStore::new();
        let db = store.schema(vec![], schema).await.unwrap_or_else(|e| panic!("{schema}: {e}"));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn independent_keys_require_text_affinity_on_open_and_after_migrating() {
    for kind in ["BLOB", "UUID", "INT", "CHARINT", "REAL", "NUMERIC", ""] {
        let store = TestStore::new();
        let schema = format!("CREATE TABLE notes(id {kind} NOT NULL PRIMARY KEY,title TEXT)");
        let migration_schema = schema.clone();
        let error = store
            .builder(
                notes_tables(),
                vec![Migration::addition_with(1, "key type", move |sql| {
                    sql.execute_batch(&migration_schema)?;
                    Ok(())
                })],
            )
            .open()
            .await
            .err()
            .expect("non-text key must fail migration");
        assert!(
            matches!(database_error(error), DbError::Schema(SchemaError::IndependentKeyNotUuid { table }) if table == "notes"),
            "{kind}"
        );
        let db = store.builder(vec![], vec![]).open().await.unwrap();
        db.inspect_writer(|writer, call| {
            assert_eq!(
                coven_database_base::transaction_constants::schema_version(writer, call).unwrap(),
                0
            );
            assert_eq!(
                writer
                    .query_row("SELECT count(*) FROM sqlite_schema WHERE name='notes'", [], |r| r
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                0
            );
            writer.batch(&schema).unwrap();
        });
        db.close().await.unwrap();
        for read_only in [false, true] {
            let builder = store.builder(notes_tables(), vec![]);
            let error = if read_only {
                builder.open_read_only().await.map(|_| ())
            } else {
                builder.open().await.map(|_| ())
            }
            .expect_err("non-text key must fail open");
            assert!(
                matches!(database_error(error), DbError::Schema(SchemaError::IndependentKeyNotUuid { table }) if table == "notes"),
                "{kind}"
            );
        }
    }
    for kind in ["TEXT", "VARCHAR(36)", "CLOB", "UUID TEXT"] {
        let store = TestStore::new();
        let schema =
            format!("CREATE TABLE notes(n INT NOT NULL,id {kind} NOT NULL,PRIMARY KEY(n,id))");
        let db = store
            .builder(
                vec![independent("notes").key_columns(["n", "id"])],
                vec![Migration::addition_with(1, "key type", move |sql| {
                    sql.execute_batch(&schema)?;
                    Ok(())
                })],
            )
            .open()
            .await
            .unwrap();
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn nonprimary_references_fail_migration_and_both_open_modes() {
    for (parent, reference) in [
        ("id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE", "FOREIGN KEY(x) REFERENCES PaReNt(CoDe)"),
        (
            "a TEXT NOT NULL,b TEXT NOT NULL,c TEXT,PRIMARY KEY(a,b),UNIQUE(a,c)",
            "FOREIGN KEY(x,y) REFERENCES Parent(a,c)",
        ),
        (
            "a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b),UNIQUE(a)",
            "FOREIGN KEY(x) REFERENCES Parent(a)",
        ),
        (
            "a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b),UNIQUE(a,a)",
            "FOREIGN KEY(x,y) REFERENCES Parent(a,a)",
        ),
        ("a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b)", "FOREIGN KEY(x) REFERENCES Parent"),
        ("id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE", "FOREIGN KEY(x) REFERENCES Parent(code)"),
        ("id TEXT NOT NULL PRIMARY KEY", "FOREIGN KEY(x) REFERENCES absent(id)"),
    ] {
        let store = TestStore::new();
        let schema = format!("CREATE TABLE Parent({parent}); CREATE TABLE Child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,{reference})");
        let migration_schema = schema.clone();
        let error = store
            .builder(
                vec![shared("CHILD")],
                vec![Migration::addition_with(1, "reference", move |sql| {
                    sql.execute_batch(&migration_schema)?;
                    Ok(())
                })],
            )
            .open()
            .await
            .err()
            .expect("invalid reference refused");
        let DbError::Schema(expected @ SchemaError::ForeignKeyNotPrimaryKey { .. }) =
            database_error(error)
        else {
            panic!("expected primary-key reference error for {reference}");
        };
        assert!(expected.to_string().contains("Child"));
        let db = store.builder(vec![], vec![]).open().await.unwrap();
        db.inspect_writer(|writer, call| {
            assert_eq!(
                coven_database_base::transaction_constants::schema_version(writer, call).unwrap(),
                0
            );
            assert_eq!(
                writer
                    .query_row(
                        "SELECT count(*) FROM sqlite_schema WHERE name IN ('Parent','Child')",
                        [],
                        |r| r.get::<_, i64>(0)
                    )
                    .unwrap(),
                0
            );
            writer.batch(&schema).unwrap();
        });
        db.close().await.unwrap();
        for read_only in [false, true] {
            let builder = store.builder(vec![shared("CHILD")], vec![]);
            let result = if read_only {
                builder.open_read_only().await.map(|_| ())
            } else {
                builder.open().await.map(|_| ())
            };
            assert!(
                matches!(database_error(result.expect_err("invalid reference refused")), DbError::Schema(error) if error == expected)
            );
        }
    }
}

#[tokio::test]
async fn nonprimary_reference_migration_preserves_the_previous_database() {
    const INITIAL: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id))";
    let tables = || vec![shared("parents"), shared("children")];
    let store = TestStore::new();
    let db = store.schema(tables(), INITIAL).await.unwrap();
    crate::write::tests::sql(
        &db,
        "INSERT INTO parents VALUES('p','p'); INSERT INTO children VALUES('c','p')",
    )
    .await
    .unwrap();
    let before = crate::test_support::contents(&db);
    db.close().await.unwrap();
    let error = store.builder(tables(), vec![Migration::addition(1, "schema", INITIAL), Migration::breaking(2, "nonprimary", "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(code)); INSERT INTO rebuilt SELECT * FROM children; DROP TABLE children; ALTER TABLE rebuilt RENAME TO children", coven_database_base::OldWrites::Drop, tables())]).open().await.err().expect("invalid target refused");
    assert!(matches!(
        database_error(error),
        DbError::Schema(SchemaError::ForeignKeyNotPrimaryKey { .. })
    ));
    let db = store.schema(tables(), INITIAL).await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 1);
    assert_eq!(crate::test_support::contents(&db), before);
    db.close().await.unwrap();
}

/// A foreign key may not include a generated column, whatever its action, in
/// a synced or a local table: merged inputs could compute a parent no write
/// named, and an action can't assign the column (§9.1).
async fn a_foreign_key_on_a_generated_column_is_refused(
    synced: bool,
    kind: &str,
    expression: &str,
    action: &str,
) {
    let store = TestStore::new();
    let tables = || {
        let mut tables = vec![shared("parent")];
        if synced {
            tables.push(shared("child"));
        }
        tables
    };
    let schema = format!(
        "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY);
        CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY, a TEXT, b TEXT,
        ref TEXT AS ({expression}) {kind} REFERENCES parent(id) {action})"
    );
    let refused = |error| {
        matches!(database_error(error), DbError::Schema(SchemaError::GeneratedForeignKey { table, column })
            if table == "child" && column == "ref")
    };
    let migration = schema.clone();
    let error = store
        .builder(
            tables(),
            vec![Migration::addition_with(1, "generated reference", move |sql| {
                sql.execute_batch(&migration)?;
                Ok(())
            })],
        )
        .open()
        .await
        .err()
        .expect("a migration may not add a generated reference");
    assert!(refused(error), "{synced} {kind} {expression} {action}");
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    db.inspect_writer(|db, call| {
        assert_eq!(
            coven_database_base::transaction_constants::schema_version(db, call).unwrap(),
            0
        );
        db.batch(&schema).unwrap();
    });
    db.close().await.unwrap();
    for read_only in [false, true] {
        let builder = store.builder(tables(), vec![]);
        let result = if read_only {
            builder.open_read_only().await.map(|_| ())
        } else {
            builder.open().await.map(|_| ())
        };
        assert!(
            refused(result.expect_err("a generated reference opens")),
            "{synced} {kind} {expression} {action} {read_only}"
        );
    }
}

// One test for each way the child is declared, so nextest runs them in
// parallel.
coven_foundation::test_cases! {
    tokio::test;
    a_foreign_key_on_a_generated_column_is_refused;
    a_virtual_generated_reference_from_two_inputs_on_a_local_child_with_delete_cascade_is_refused(false, "VIRTUAL", "a||b", "ON DELETE CASCADE");
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_delete_cascade_is_refused(false, "VIRTUAL", "'p'", "ON DELETE CASCADE");
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_delete_set_null_is_refused(false, "VIRTUAL", "'p'", "ON DELETE SET NULL");
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_update_set_null_is_refused(false, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL");
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_update_cascade_is_refused(false, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE");
    a_stored_generated_reference_from_two_inputs_on_a_local_child_with_delete_cascade_is_refused(false, "STORED", "a||b", "ON DELETE CASCADE");
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_delete_cascade_is_refused(false, "STORED", "'p'", "ON DELETE CASCADE");
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_delete_set_null_is_refused(false, "STORED", "'p'", "ON DELETE SET NULL");
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_update_set_null_is_refused(false, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL");
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_update_cascade_is_refused(false, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE");
    a_virtual_generated_reference_from_two_inputs_on_a_synced_child_with_delete_cascade_is_refused(true, "VIRTUAL", "a||b", "ON DELETE CASCADE");
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_delete_cascade_is_refused(true, "VIRTUAL", "'p'", "ON DELETE CASCADE");
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_delete_set_null_is_refused(true, "VIRTUAL", "'p'", "ON DELETE SET NULL");
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_update_set_null_is_refused(true, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL");
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_update_cascade_is_refused(true, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE");
    a_stored_generated_reference_from_two_inputs_on_a_synced_child_with_delete_cascade_is_refused(true, "STORED", "a||b", "ON DELETE CASCADE");
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_delete_cascade_is_refused(true, "STORED", "'p'", "ON DELETE CASCADE");
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_delete_set_null_is_refused(true, "STORED", "'p'", "ON DELETE SET NULL");
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_update_set_null_is_refused(true, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL");
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_update_cascade_is_refused(true, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE");
}

/// Only names SQLite reserves, those starting `sqlite_` in any case, are
/// SQLite's own; an app table whose name merely starts `sqlite` is the app's
/// and is read, declared and checked like any other.
#[tokio::test]
async fn app_tables_named_like_sqlites_own_are_read() {
    let store = TestStore::new();
    let db = store
        .builder(
            vec![shared("sqlite3data"), shared("SQLiteCache")],
            vec![Migration::addition(
                1,
                "tables",
                "CREATE TABLE sqlite3data(id TEXT NOT NULL PRIMARY KEY);
                 CREATE TABLE SQLiteCache(id TEXT NOT NULL PRIMARY KEY);
                 CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY);
                 INSERT INTO local VALUES ('a'); ANALYZE local",
            )],
        )
        .open()
        .await
        .unwrap();
    db.inspect_writer(|sql, _| {
        let schema = coven_database_base::schema::Schema::read(sql, &[]).unwrap();
        let tables: Vec<_> = schema.tables.keys().cloned().collect();
        // Coven's files table syncs beside the app's.
        assert_eq!(tables, ["coven_files", "local", "sqlite3data", "sqlitecache"]);
        // SQLite's own statistics tables, which ANALYZE made, are not.
        assert!(schema
            .objects
            .keys()
            .all(|(_, name)| !name.to_ascii_lowercase().starts_with("sqlite_")));
    });
    db.close().await.unwrap();
}

/// Coven's views of its own state are coven's objects, not the app's: the
/// app's schema holds its own views and none of them.
#[tokio::test]
async fn covens_views_are_not_app_objects() {
    let store = TestStore::new();
    let db = store
        .builder(
            vec![shared("notes")],
            vec![Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY);
                 CREATE VIEW note_ids AS SELECT id FROM notes",
            )],
        )
        .open()
        .await
        .unwrap();
    db.inspect_writer(|sql, _| {
        let schema = coven_database_base::schema::Schema::read(sql, &[]).unwrap();
        let views: Vec<_> = schema
            .objects
            .keys()
            .filter(|(kind, _)| kind == "view")
            .map(|(_, name)| name.as_str())
            .collect();
        assert_eq!(views, ["note_ids"]);
    });
    db.close().await.unwrap();
}

/// A device-local table needs a key too, which sqlive refuses as the store
/// opens.
#[tokio::test]
async fn a_device_local_table_without_a_key_is_refused() {
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE recent (path TEXT)",
        notes_tables(),
        SchemaError::NoPrimaryKey { table: "recent".into() },
    )
    .await;
}
