use crate::sqlite::tests::app_connection;
use crate::{RowIdentity, SyncedTable};

#[test]
fn reading_schema_leaves_connection_evaluators_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let writer = app_connection(
        &directory.path().join("store.db"),
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
    );
    let temporary = || {
        writer
            .query("SELECT name,sql FROM temp.sqlite_schema ORDER BY name", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })
            .unwrap()
    };
    let before = temporary();
    let tables = vec![SyncedTable::new("notes", RowIdentity::SharedKey)];
    let schema =
        crate::schema::Schema::read(&writer, &crate::file_table::declared(&tables)).unwrap();
    let schema = crate::store_call::outside_store(|call| {
        super::WriteSchema::of(&writer, call, tables, schema)
    })
    .unwrap();
    assert_eq!(schema.table("notes").name, "notes");
    assert_eq!(temporary(), before);
}
