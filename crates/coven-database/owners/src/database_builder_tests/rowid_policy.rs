use crate::test_support::TestStore;
use crate::test_utils::{notes_migrations, notes_tables};

/// Changing `temp_store` drops temporary objects, so the app's SQLite
/// settings apply before coven's temporary rowid guards, which every
/// connection keeps, a read-only store's too (§4). The store reports the
/// settings in effect.
#[tokio::test]
async fn every_connection_keeps_its_rowid_guards_under_the_apps_settings() {
    let store = TestStore::new();
    let mut migrations = notes_migrations();
    // A local table whose declared `rowid` column hides SQLite's own rowid.
    migrations.push(coven_database_transactions::Migration::addition(
        2,
        "shadowed",
        "CREATE TABLE shadowed(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER)",
    ));
    let settings = || coven_database_base::SqliteSettings {
        temp_store: Some(coven_database_base::TempStore::Memory),
        ..coven_database_base::SqliteSettings::default()
    };
    let guards = |connection: &coven_database_base::sqlite::StoreSql| {
        let guards: i64 = connection
            .query_row(
                "SELECT count(*) FROM temp.sqlite_schema WHERE name GLOB '_coven_rowid_guard_*'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(guards > 0);
    };
    let db = store
        .builder(notes_tables(), migrations.clone())
        .sqlite_settings(settings())
        .open()
        .await
        .unwrap();
    assert_eq!(
        db.sqlite_settings().await.unwrap().temp_store,
        coven_database_base::TempStore::Memory
    );
    db.inspect_writer(|writer, _| guards(writer));
    db.inspect_readers(|reader, _| guards(reader));
    let reading = store
        .builder(notes_tables(), migrations)
        .sqlite_settings(settings())
        .open_read_only()
        .await
        .unwrap();
    assert_eq!(
        reading.sqlite_settings().await.unwrap().temp_store,
        coven_database_base::TempStore::Memory
    );
    reading.inspect_writer(|writer, _| guards(writer));
    reading.inspect_readers(|reader, _| guards(reader));
    reading.close().await.unwrap();
    db.close().await.unwrap();
}
