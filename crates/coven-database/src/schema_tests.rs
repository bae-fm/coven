use crate::{
    test_utils::{notes_migrations, notes_tables},
    tests::{database_error, TestStore},
    *,
};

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
        assert_eq!(crate::transaction_constants::schema_version(writer, call).unwrap(), 0);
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

/// One test for each combination, so nextest runs them in parallel.
macro_rules! set_default_is_refused_on_open_and_after_migrating {
    ($($name:ident: $child:expr, $parent:expr, $action:expr, $default:expr,)*) => {$(
        #[tokio::test]
        async fn $name() {
            set_default_is_refused($child, $parent, $action, $default).await;
        }
    )*};
}

set_default_is_refused_on_open_and_after_migrating! {
    set_default_on_delete_is_refused_for_both_synced_with_no_default: true, true, "ON DELETE SET DEFAULT", "",
    set_default_on_delete_is_refused_for_both_synced_with_a_default: true, true, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_delete_is_refused_for_both_synced_with_a_not_null_default: true, true, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_no_default: true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "",
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_a_default: true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_both_synced_with_a_not_null_default: true, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_no_default: true, false, "ON DELETE SET DEFAULT", "",
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_default: true, false, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_not_null_default: true, false, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_no_default: true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_default: true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_synced_child_of_a_local_parent_with_a_not_null_default: true, false, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_no_default: false, true, "ON DELETE SET DEFAULT", "",
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_default: false, true, "ON DELETE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_not_null_default: false, true, "ON DELETE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_no_default: false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_default: false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "DEFAULT 'fallback'",
    set_default_on_update_after_a_cascading_delete_is_refused_for_a_local_child_of_a_synced_parent_with_a_not_null_default: false, true, "ON DELETE CASCADE ON UPDATE SET DEFAULT", "NOT NULL DEFAULT 'fallback'",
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
async fn set_default_errors_identify_composite_implicit_and_self_references() {
    for (schema, key) in [
        (
            "CREATE TABLE parent(a TEXT,b TEXT,PRIMARY KEY(a,b)); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE SET DEFAULT)",
            "(\"x\", \"y\") REFERENCES \"parent\" (\"a\", \"b\")",
        ),
        (
            "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent ON UPDATE SET DEFAULT)",
            "(\"p\") REFERENCES \"parent\"",
        ),
        (
            "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES child(id) ON DELETE SET DEFAULT)",
            "(\"p\") REFERENCES \"child\" (\"id\")",
        ),
        (
            "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES missing(id) ON DELETE SET DEFAULT)",
            "(\"p\") REFERENCES \"missing\" (\"id\")",
        ),
    ] {
        let expected = SchemaError::SetDefault {
            table: "child".into(),
            key: key.into(),
        };
        assert!(expected.to_string().contains(key));
        assert!(expected.to_string().contains("child"));
        rejects(schema, vec![shared("child")], expected).await;
    }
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
                        crate::OldWrites::Drop,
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
async fn primary_key_rules_have_distinct_errors() {
    rejects(
        "CREATE TABLE notes (title TEXT)",
        notes_tables(),
        SchemaError::NoPrimaryKey { table: "notes".into() },
    )
    .await;
    // A device-local table has no key either, which sqlive refuses.
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE recent (path TEXT)",
        notes_tables(),
        SchemaError::NoPrimaryKey { table: "recent".into() },
    )
    .await;
    for schema in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY DEFAULT 'generated')",
    ] {
        rejects(schema, notes_tables(), SchemaError::GeneratedPrimaryKey { table: "notes".into() })
            .await;
    }
    rejects(
        "CREATE TABLE notes (id BLOB NOT NULL PRIMARY KEY)",
        notes_tables(),
        SchemaError::IndependentKeyNotUuid { table: "notes".into() },
    )
    .await;
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL, other TEXT NOT NULL, PRIMARY KEY(other,id))",
        vec![independent("notes").key_columns(["id", "other"])],
        SchemaError::KeyColumns { table: "notes".into() },
    )
    .await;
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
async fn key_foreign_keys_cannot_replace_values_on_delete_or_update() {
    for schema in [
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON DELETE SET NULL)",
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON UPDATE SET NULL)",
    ] { rejects(schema, vec![shared("p"), shared("c")], SchemaError::PrimaryKeyAction { table: "c".into(), column: "id".into() }).await; }
}

/// A root's audience must be a stored column: every insert carries its
/// audience cell, and a generated column has none (§15.1).
#[tokio::test]
async fn root_audience_requires_a_stored_nonnull_text_column() {
    for schema in [
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience INTEGER NOT NULL)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) VIRTUAL)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) STORED)",
    ] {
        rejects(
            schema,
            vec![independent("notes").audience_column("audience")],
            SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() },
        )
        .await;
    }
}

#[tokio::test]
async fn descendant_audience_requires_one_foreign_key_column_into_synced_data() {
    rejects("CREATE TABLE p (id TEXT NOT NULL, x TEXT NOT NULL, PRIMARY KEY(id,x)); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT, p_x TEXT, FOREIGN KEY(p_id,p_x) REFERENCES p(id,x))", vec![shared("p").key_columns(["id","x"]), independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyColumns { table: "c".into() }).await;
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id))", vec![independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() }).await;
    rejects(
        "CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT)",
        vec![independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() },
    )
    .await;
    for schema in [
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON DELETE SET NULL)",
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON UPDATE SET NULL)",
    ] { rejects(schema, vec![shared("p"), independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyAction { table: "c".into(), column: "p_id".into() }).await; }
}

#[tokio::test]
async fn audience_cycles_include_self_references_and_longer_cycles() {
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES notes(id))",
        vec![independent("notes").audience_from("parent")],
        SchemaError::AudienceCycle { table: "notes".into() },
    )
    .await;
    rejects("CREATE TABLE a (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES b(id)); CREATE TABLE b (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES c(id)); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES a(id))", vec![independent("a").audience_from("parent"), independent("b").audience_from("parent"), independent("c").audience_from("parent")], SchemaError::AudienceCycle { table: "a".into() }).await;
}

#[tokio::test]
async fn uniqueness_and_shared_keys_are_scoped_to_the_audience() {
    rejects("CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT); CREATE UNIQUE INDEX title_unique ON notes(title)", vec![independent("notes").audience_column("audience")], SchemaError::AudienceConstraint { table: "notes".into(), constraint: "title_unique".into() }).await;
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL)",
        vec![shared("notes").audience_column("audience")],
        SchemaError::AudienceConstraint { table: "notes".into(), constraint: "PRIMARY KEY".into() },
    )
    .await;
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id), label TEXT); CREATE UNIQUE INDEX label_unique ON c(label)", vec![shared("p"), independent("c").audience_from("p_id")], SchemaError::AudienceConstraint { table: "c".into(), constraint: "label_unique".into() }).await;
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id))", vec![shared("p"), shared("c").audience_from("p_id")], SchemaError::AudienceConstraint { table: "c".into(), constraint: "PRIMARY KEY".into() }).await;
    let store = TestStore::new();
    let db = store.schema(vec![shared("p").key_columns(["audience","id"]).audience_column("audience"), shared("s"), shared("c").key_columns(["s_id","id"]).audience_from("s_id")], "CREATE TABLE p (audience TEXT NOT NULL, id TEXT NOT NULL, title TEXT, PRIMARY KEY(audience,id), UNIQUE(audience,title)); CREATE TABLE s (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (s_id TEXT NOT NULL REFERENCES s(id), id TEXT NOT NULL, label TEXT, PRIMARY KEY(s_id,id)); CREATE UNIQUE INDEX scoped_label ON c(s_id,lower(label))").await.unwrap();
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
async fn declarations_have_distinct_errors() {
    rejects("SELECT 1", vec![shared("notes")], SchemaError::MissingTable { table: "notes".into() })
        .await;
    rejects(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        vec![shared("notes"), shared("NOTES")],
        SchemaError::DuplicateTable { table: "NOTES".into() },
    )
    .await;
    for declaration in [
        independent("notes").audience_column("audience").audience_from("parent"),
        independent("notes").audience_from("parent").audience_column("audience"),
        independent("notes")
            .audience_column("old")
            .audience_from("parent")
            .audience_column("audience"),
        independent("notes")
            .audience_from("old")
            .audience_column("audience")
            .audience_from("parent"),
    ] {
        rejects("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))", vec![declaration], SchemaError::TwoAudiences { table: "notes".into() }).await;
    }
    for schema in [
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER edited AFTER UPDATE ON local WHEN NOT coven_applying() BEGIN SELECT 1; END",
    ] {
        rejects(schema, vec![shared("notes").shared_trigger("edited")], SchemaError::MissingTrigger { table: "notes".into(), trigger: "edited".into() }).await;
    }
}

#[tokio::test]
async fn impossible_actions_are_refused_in_synced_and_local_tables() {
    for synced in [false, true] {
        for event in ["DELETE", "UPDATE"] {
            for default in ["", "DEFAULT 'valid'"] {
                let store = TestStore::new();
                let tables = if synced { vec![shared("child")] } else { vec![] };
                let schema = format!("CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,parent TEXT NOT NULL {default} REFERENCES parent(id) ON {event} SET NULL)");
                let error = store
                    .builder(
                        tables,
                        vec![Migration::addition_with(1, "invalid action", move |c| {
                            c.execute_batch(&schema)?;
                            Ok(())
                        })],
                    )
                    .open()
                    .await
                    .err()
                    .expect("impossible action must fail migration");
                assert!(
                    matches!(database_error(error), DbError::Schema(SchemaError::ImpossibleAction { table, column }) if table == "child" && column == "parent"),
                    "{synced}, {event}, {default}"
                );
            }
        }
    }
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
async fn nullable_set_null_actions_are_accepted() {
    for definition in [
        "parent TEXT REFERENCES parent(id) ON DELETE SET NULL",
        "parent TEXT REFERENCES parent(id) ON UPDATE SET NULL",
    ] {
        let store = TestStore::new();
        let schema = format!(
            "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY,{definition})"
        );
        let db = store
            .builder(
                vec![],
                vec![Migration::addition_with(1, "actions", move |c| {
                    c.execute_batch(&schema)?;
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
            assert_eq!(crate::transaction_constants::schema_version(writer, call).unwrap(), 0);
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
            assert_eq!(crate::transaction_constants::schema_version(writer, call).unwrap(), 0);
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
async fn primary_references_accept_implicit_reordered_quoted_and_self_targets() {
    for reference in ["REFERENCES Parent", "REFERENCES Parent(a,b)", "REFERENCES pArEnT(\"B\",[A])"]
    {
        let store = TestStore::new();
        let schema = format!("CREATE TABLE Parent(a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE Child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) {reference})");
        let tables = || vec![shared("Parent").key_columns(["a", "b"]), shared("Child")];
        let db = store
            .builder(
                tables(),
                vec![Migration::addition_with(1, "reference", move |sql| {
                    sql.execute_batch(&schema)?;
                    Ok(())
                })],
            )
            .open()
            .await
            .unwrap();
        crate::write::tests::sql(
            &db,
            "INSERT INTO Parent VALUES('A','B'),('B','A'); INSERT INTO Child VALUES('c','A','B')",
        )
        .await
        .unwrap();
        db.close().await.unwrap();
    }
    let store = TestStore::new();
    store
        .schema(
            vec![shared("nodes")],
            "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES nodes)",
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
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
    let before = crate::tests::contents(&db);
    db.close().await.unwrap();
    let error = store.builder(tables(), vec![Migration::addition(1, "schema", INITIAL), Migration::breaking(2, "nonprimary", "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(code)); INSERT INTO rebuilt SELECT * FROM children; DROP TABLE children; ALTER TABLE rebuilt RENAME TO children", crate::OldWrites::Drop, tables())]).open().await.err().expect("invalid target refused");
    assert!(matches!(
        database_error(error),
        DbError::Schema(SchemaError::ForeignKeyNotPrimaryKey { .. })
    ));
    let db = store.schema(tables(), INITIAL).await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 1);
    assert_eq!(crate::tests::contents(&db), before);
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
        assert_eq!(crate::transaction_constants::schema_version(db, call).unwrap(), 0);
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

/// One test for each way the child is declared, so nextest runs them in
/// parallel.
macro_rules! foreign_keys_on_generated_columns_are_refused {
    ($($name:ident: $synced:expr, $kind:expr, $expression:expr, $action:expr,)*) => {$(
        #[tokio::test]
        async fn $name() {
            a_foreign_key_on_a_generated_column_is_refused(
                $synced, $kind, $expression, $action,
            )
            .await;
        }
    )*};
}

foreign_keys_on_generated_columns_are_refused! {
    a_virtual_generated_reference_from_two_inputs_on_a_local_child_with_delete_cascade_is_refused: false, "VIRTUAL", "a||b", "ON DELETE CASCADE",
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_delete_cascade_is_refused: false, "VIRTUAL", "'p'", "ON DELETE CASCADE",
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_delete_set_null_is_refused: false, "VIRTUAL", "'p'", "ON DELETE SET NULL",
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_update_set_null_is_refused: false, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL",
    a_virtual_generated_reference_from_a_constant_on_a_local_child_with_update_cascade_is_refused: false, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE",
    a_stored_generated_reference_from_two_inputs_on_a_local_child_with_delete_cascade_is_refused: false, "STORED", "a||b", "ON DELETE CASCADE",
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_delete_cascade_is_refused: false, "STORED", "'p'", "ON DELETE CASCADE",
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_delete_set_null_is_refused: false, "STORED", "'p'", "ON DELETE SET NULL",
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_update_set_null_is_refused: false, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL",
    a_stored_generated_reference_from_a_constant_on_a_local_child_with_update_cascade_is_refused: false, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE",
    a_virtual_generated_reference_from_two_inputs_on_a_synced_child_with_delete_cascade_is_refused: true, "VIRTUAL", "a||b", "ON DELETE CASCADE",
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_delete_cascade_is_refused: true, "VIRTUAL", "'p'", "ON DELETE CASCADE",
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_delete_set_null_is_refused: true, "VIRTUAL", "'p'", "ON DELETE SET NULL",
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_update_set_null_is_refused: true, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL",
    a_virtual_generated_reference_from_a_constant_on_a_synced_child_with_update_cascade_is_refused: true, "VIRTUAL", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE",
    a_stored_generated_reference_from_two_inputs_on_a_synced_child_with_delete_cascade_is_refused: true, "STORED", "a||b", "ON DELETE CASCADE",
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_delete_cascade_is_refused: true, "STORED", "'p'", "ON DELETE CASCADE",
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_delete_set_null_is_refused: true, "STORED", "'p'", "ON DELETE SET NULL",
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_update_set_null_is_refused: true, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE SET NULL",
    a_stored_generated_reference_from_a_constant_on_a_synced_child_with_update_cascade_is_refused: true, "STORED", "'p'", "ON DELETE CASCADE ON UPDATE CASCADE",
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
        let schema = crate::schema::Schema::read(sql, &[]).unwrap();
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
        let schema = crate::schema::Schema::read(sql, &[]).unwrap();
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
