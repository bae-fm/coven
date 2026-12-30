use crate::{
    test_support::{database_error, remote_update, try_remote_update, TestStore},
    *,
};
use coven_database_base::*;
use coven_database_transactions::*;
use coven_format::value::Value;

fn shared(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}

const PARENTS: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE)";

/// Coven applies a change to a synced non-key value with an UPDATE, so a local
/// key into it, or into a local value a following key rewrites, must follow
/// the update; key columns change by delete and insert (§9.1).
async fn a_local_key_into_a_value_coven_updates_must_follow_it(local: &str, refused: Option<&str>) {
    let schema = format!("{PARENTS}; {local}");
    let check = |result: Result<StoreDatabase, coven_database_base::OpenError>| match refused {
        Some(table) => assert!(
            matches!(database_error(result.err().expect("refused")), DbError::Schema(SchemaError::LocalChildUpdate { table: t, column }) if t == table && column == "code"),
            "{local}"
        ),
        None => drop(result.expect(local)),
    };
    let store = TestStore::new();
    check(
        store
            .builder(
                vec![shared("parents")],
                vec![Migration::addition_with(1, "schema", move |sql| {
                    sql.execute_batch(&schema)?;
                    Ok(())
                })],
            )
            .open()
            .await,
    );
    // An open that runs no migration finds the local tables too.
    let store = TestStore::new();
    let db = store.schema(vec![shared("parents")], PARENTS).await.unwrap();
    db.inspect_writer(|writer, _| writer.batch(local).unwrap());
    db.close().await.unwrap();
    check(store.schema(vec![shared("parents")], PARENTS).await);
}

coven_foundation::test_cases! {
    tokio::test;
    a_local_key_into_a_value_coven_updates_must_follow_it;
    a_local_key_naming_no_update_action_is_refused(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE)",
        Some("pins")
    );
    a_local_key_that_ignores_updates_is_refused(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE NO ACTION)",
        Some("pins")
    );
    a_local_key_that_restricts_updates_is_refused(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE RESTRICT)",
        Some("pins")
    );
    a_local_key_that_cascades_updates_is_accepted(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE)",
        None
    );
    a_local_key_that_nulls_on_updates_is_accepted(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE SET NULL)",
        None
    );
    a_local_key_into_a_key_column_is_accepted(
        "CREATE TABLE pins(id INTEGER PRIMARY KEY, note TEXT REFERENCES parents(id) ON DELETE CASCADE)",
        None
    );
    a_local_key_into_a_cascading_local_value_must_follow_it(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE); CREATE TABLE marks(id INTEGER PRIMARY KEY, code TEXT REFERENCES pins(code) ON DELETE CASCADE)",
        Some("marks")
    );
    a_local_key_into_a_nulling_local_value_must_follow_it(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE SET NULL); CREATE TABLE marks(id INTEGER PRIMARY KEY, code TEXT REFERENCES pins(code) ON DELETE CASCADE ON UPDATE RESTRICT)",
        Some("marks")
    );
    a_local_key_following_a_cascading_local_value_is_accepted(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE); CREATE TABLE marks(id INTEGER PRIMARY KEY, code TEXT REFERENCES pins(code) ON DELETE CASCADE ON UPDATE CASCADE)",
        None
    );
    a_local_key_into_a_following_tables_key_is_accepted(
        "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE); CREATE TABLE marks(id INTEGER PRIMARY KEY, pin TEXT REFERENCES pins(id) ON DELETE CASCADE)",
        None
    );
}

/// The counterexample `LocalUpdate.stuck_forever`: a local pin added outside
/// the schema check holds the old code with the default ON UPDATE NO ACTION, so
/// applying Ben's rename fails at commit, and fails again on retry.
#[tokio::test]
async fn a_local_key_that_does_not_follow_stops_every_apply() {
    let store = TestStore::new();
    let db = store.schema(vec![shared("parents")], PARENTS).await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO parents VALUES('p','a')").await.unwrap();
    db.inspect_writer(|writer, _| {
        writer
            .batch("CREATE TABLE pins(id INTEGER PRIMARY KEY, code TEXT REFERENCES parents(code) ON DELETE CASCADE); INSERT INTO pins VALUES(NULL,'a')")
            .unwrap()
    });
    for _ in 0..2 {
        let error = try_remote_update(&db, "parents", "p", &[("code", Value::Text("b".into()))])
            .await
            .expect_err("the commit check fails");
        assert!(error.to_string().contains("FOREIGN KEY constraint failed"), "{error}");
    }
    db.close().await.unwrap();
    assert!(matches!(
        database_error(
            store
                .builder(vec![shared("parents")], vec![Migration::addition(1, "schema", PARENTS)])
                .open()
                .await
                .err()
                .expect("refused")
        ),
        DbError::Schema(SchemaError::LocalChildUpdate { .. })
    ));
}

/// `LocalUpdate.chain_holds`: accepted keys follow the applied rename through
/// a chain of local tables.
async fn an_applied_rename_reaches_the_local_keys(
    action: &'static str,
    expected: Option<&'static str>,
) {
    let store = TestStore::new();
    let schema = format!("{PARENTS}; CREATE TABLE pins(id INTEGER PRIMARY KEY, code TEXT UNIQUE REFERENCES parents(code) ON DELETE CASCADE ON UPDATE {action}); CREATE TABLE marks(id INTEGER PRIMARY KEY, code TEXT REFERENCES pins(code) ON DELETE CASCADE ON UPDATE CASCADE)");
    let db = store
        .builder(
            vec![shared("parents")],
            vec![Migration::addition_with(1, "schema", move |sql| {
                sql.execute_batch(&schema)?;
                Ok(())
            })],
        )
        .open()
        .await
        .unwrap();
    crate::write::tests::sql(
            &db,
            "INSERT INTO parents VALUES('p','a'); INSERT INTO pins VALUES(NULL,'a'); INSERT INTO marks VALUES(NULL,'a')",
        )
        .await
        .unwrap();
    remote_update(&db, "parents", "p", &[("code", Value::Text("b".into()))]).await;
    db.read(move |sql| {
        for table in ["pins", "marks"] {
            assert_eq!(
                sql.query_row(&format!("SELECT code FROM {table}"), [], |r| {
                    r.get::<_, Option<String>>(0)
                })?
                .as_deref(),
                expected,
                "{action} {table}"
            );
        }
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_applied_rename_reaches_the_local_keys;
    an_applied_rename_reaches_every_cascading_local_key("CASCADE", Some("b"));
    an_applied_rename_nulls_every_nulling_local_key("SET NULL", None);
}

#[tokio::test]
async fn set_default_between_local_tables_remains_sqlites_action() {
    const SCHEMA: &str = "CREATE TABLE synced(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY, p TEXT NOT NULL DEFAULT 'fallback' REFERENCES parent(id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT); CREATE TABLE null_default(id INTEGER PRIMARY KEY, p TEXT NOT NULL REFERENCES parent(id) ON DELETE SET DEFAULT)";
    let store = TestStore::new();
    let db = store.schema(vec![shared("synced")], SCHEMA).await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO parent VALUES('p'),('fallback'); INSERT INTO child VALUES(NULL,'p'); UPDATE parent SET id='q' WHERE id='p'").await.unwrap();
    db.read(|sql| {
        assert_eq!(
            sql.query_row("SELECT p FROM child", [], |r| r.get::<_, String>(0))?,
            "fallback"
        );
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    crate::write::tests::sql(&db, "UPDATE child SET p='q'; DELETE FROM parent WHERE id='q'")
        .await
        .unwrap();
    db.read(|sql| {
        assert_eq!(
            sql.query_row("SELECT p FROM child", [], |r| r.get::<_, String>(0))?,
            "fallback"
        );
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    db.close().await.unwrap();
    store.schema(vec![shared("synced")], SCHEMA).await.unwrap().close().await.unwrap();
    store
        .builder(vec![shared("synced")], vec![Migration::addition(1, "schema", SCHEMA)])
        .open_read_only()
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}

async fn a_local_child_can_reference_a_unique_value(synced_parent: bool) {
    let store = TestStore::new();
    let tables = if synced_parent { vec![shared("parents")] } else { vec![] };
    let db = store.schema(tables, "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY,code TEXT UNIQUE); CREATE TABLE children(id INTEGER PRIMARY KEY, parent TEXT REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE)").await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO parents VALUES('p','old'); INSERT INTO children VALUES(NULL,'old'); UPDATE parents SET code='new'").await.unwrap();
    db.read(|sql| {
        assert_eq!(
            sql.query_row("SELECT parent FROM children", [], |r| r.get::<_, String>(0))?,
            "new"
        );
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_local_child_can_reference_a_unique_value;
    a_local_child_can_reference_a_local_unique_value(false);
    a_local_child_can_reference_a_synced_unique_value(true);
}
