pub(crate) mod declarations {
    use crate::test_support::{database_error, TestStore};
    use crate::write::tests::{notes, sql, NOTES};
    use coven_database_base::{DbError, OldWrites};
    use coven_database_transactions::Migration;
    use serde_json::json;
    use std::{collections::BTreeMap, sync::Arc};

    #[derive(Debug, PartialEq)]
    struct Committed {
        version: u32,
        schema: Vec<(String, String, String, Option<String>)>,
        tables: BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
    }

    // Inspect the committed file before reopening can run any registration work.
    fn committed(store: &TestStore) -> Committed {
        let db = sqlive::rusqlite::Connection::open_with_flags(
            store.database_path(),
            sqlive::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let version = db.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        let schema: Vec<(String, String, String, Option<String>)> = db
            .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let tables = schema
            .iter()
            .filter(|object| object.0 == "table")
            .map(|object| {
                let values = db
                    .prepare(&format!(
                        "SELECT * FROM {} ORDER BY 1",
                        sqlive::sql::identifier(&object.1)
                    ))
                    .unwrap()
                    .query_map([], |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect())
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap();
                (object.1.clone(), values)
            })
            .collect();
        Committed { version, schema, tables }
    }

    /// Statements a migration runs, each with whether SQLite makes it
    /// breaking; the test declares each as the other kind.
    const STATEMENTS: [(&str, bool); 9] = [
        ("ALTER TABLE notes RENAME COLUMN title TO name", true),
        ("UPDATE notes SET title='candidate'", true),
        ("DELETE FROM notes", true),
        ("INSERT INTO notes VALUES('new','candidate','body')", true),
        ("ALTER TABLE notes ADD COLUMN color TEXT", false),
        ("CREATE TABLE cache(value TEXT NOT NULL PRIMARY KEY); INSERT INTO cache VALUES('candidate')", false),
        (
            "CREATE TABLE cache(value TEXT NOT NULL PRIMARY KEY); ALTER TABLE cache ADD COLUMN color TEXT CHECK(color <> '')",
            false,
        ),
        ("CREATE TABLE cache(value TEXT NOT NULL PRIMARY KEY); CREATE INDEX cache_values ON cache(value)", false),
        ("SELECT 1", false),
    ];

    pub(crate) async fn compare(runner: Option<&std::ffi::OsStr>) {
        for statement in 0..STATEMENTS.len() {
            compare_statement(runner, statement).await;
        }
    }

    /// `STATEMENTS[statement]` in every populated, code and convert variant.
    async fn compare_statement(runner: Option<&std::ffi::OsStr>, statement: usize) {
        let (statement, actual_breaking) = STATEMENTS[statement];
        {
            for populated in [false, true] {
                for code in [false, true] {
                    for convert in [false, true] {
                        if actual_breaking && convert {
                            continue;
                        }
                        let store = TestStore::new();
                        let db = store.schema(notes(), NOTES).await.unwrap();
                        crate::database::tests::snapshots::raise_capture::connect(&db).await;
                        if populated {
                            sql(&db, "INSERT INTO notes VALUES('n','original','body')")
                                .await
                                .unwrap();
                            crate::test_support::upload::attempt(&db, 255).await.unwrap();
                            sql(&db, "UPDATE notes SET title='waiting'").await.unwrap();
                        }
                        db.close().await.unwrap();
                        let before = committed(&store);
                        let body =
                            move |context: &coven_database_transactions::MigrationContext<'_>| {
                                context.execute_batch(statement)?;
                                Ok(())
                            };
                        let migration = if actual_breaking {
                            if code {
                                Migration::addition_with(3, "mismatch", body)
                            } else {
                                Migration::addition(3, "mismatch", statement)
                            }
                        } else {
                            let old_writes = if convert {
                                OldWrites::Convert(Arc::new(|_| {
                                    panic!("a refused migration cannot convert")
                                }))
                            } else {
                                OldWrites::Drop
                            };
                            if code {
                                Migration::breaking_with(3, "mismatch", body, old_writes, notes())
                            } else {
                                Migration::breaking(3, "mismatch", statement, old_writes, notes())
                            }
                        };
                        let error = store
                            .builder(
                                notes(),
                                vec![
                                    Migration::addition(1, "notes", NOTES),
                                    Migration::breaking(
                                        2,
                                        "backfill",
                                        "UPDATE notes SET body='candidate'",
                                        OldWrites::Drop,
                                        notes(),
                                    ),
                                    migration,
                                    Migration::addition(
                                        4,
                                        "extra",
                                        "ALTER TABLE notes ADD COLUMN extra TEXT",
                                    ),
                                ],
                            )
                            .migration_operation(|_| panic!("a refused batch cannot publish"))
                            .open()
                            .await
                            .err()
                            .expect("mismatched kind must be refused");
                        let DbError::MigrationKindMismatch { version } = database_error(error)
                        else {
                            panic!("expected the typed migration-kind error")
                        };
                        assert_eq!(version, 3, "{statement}, code {code}, populated {populated}");
                        let after = committed(&store);
                        assert_eq!(
                            after, before,
                            "{statement}, code {code}, populated {populated}"
                        );
                        if let Some(runner) = runner {
                            let declaration = if actual_breaking {
                                "addition"
                            } else if convert {
                                "convert"
                            } else {
                                "drop"
                            };
                            let model = crate::test_support::lean::lean_model(
                                runner,
                                json!({
                                    "version": before.version, "raise": 4, "values": [5], "steps": [
                                        {"version": 2, "breaking": true, "declaration": "drop"},
                                        {"version": 3, "breaking": actual_breaking, "declaration": declaration, "digit": 3},
                                        {"version": 4, "breaking": false, "declaration": "addition"},
                                    ],
                                }),
                            );
                            assert_eq!(
                                model,
                                json!({"mismatch": version, "version": after.version})
                            );
                        }
                        store.schema(notes(), NOTES).await.unwrap().close().await.unwrap();
                    }
                }
            }
        }
    }

    /// One test for each statement, so a slow platform runs nine short tests
    /// side by side, not one long one.
    macro_rules! mismatch_tests {
        ($($name:ident = $statement:expr),* $(,)?) => {
            $(
                #[tokio::test]
                async fn $name() {
                    compare_statement(None, $statement).await;
                }
            )*
        };
    }

    mismatch_tests! {
        a_renamed_column_declared_as_an_addition_rolls_back_every_pending_step = 0,
        an_update_declared_as_an_addition_rolls_back_every_pending_step = 1,
        a_delete_declared_as_an_addition_rolls_back_every_pending_step = 2,
        an_insert_declared_as_an_addition_rolls_back_every_pending_step = 3,
        an_added_column_declared_as_breaking_rolls_back_every_pending_step = 4,
        a_new_table_with_a_row_declared_as_breaking_rolls_back_every_pending_step = 5,
        a_new_table_with_a_checked_column_declared_as_breaking_rolls_back_every_pending_step = 6,
        a_new_table_with_an_index_declared_as_breaking_rolls_back_every_pending_step = 7,
        a_select_declared_as_breaking_rolls_back_every_pending_step = 8,
    }
}
