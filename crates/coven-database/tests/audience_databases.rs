//! A migration that reads file records sees the audiences they belong to.

use coven_database::test_support::migrations::connect;
use coven_database::test_support::{database_error, TestStore};
use coven_database_base::{
    DbError, FileColumn, Namespace, OldWrites, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;
use coven_foundation::files::FileLease;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;

fn gifts() -> CircleId {
    CircleId(uuid::Uuid::from_u128(10))
}

#[tokio::test]
async fn a_migration_reading_file_records_sees_its_audiences() {
    let store = TestStore::new();
    let declare = || {
        vec![SyncedTable::new("pins", RowIdentity::IndependentUuid)
            .audience_column("audience")
            .file_column(FileColumn::new("file"))]
    };
    let namespaces = || vec![Namespace::new("files", Provenance::UserProvided, 1 << 30)];
    let schema = "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, file TEXT, tally INTEGER NOT NULL DEFAULT 0)";
    let original = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(original.path(), b"original").unwrap();
    let db = store
        .builder(declare(), vec![Migration::addition(1, "pins", schema)])
        .namespaces(namespaces())
        .open()
        .await
        .unwrap();
    connect(&db).await;
    store.join_circle(&db, gifts());
    let prepared = coven_database_base::prepare_user_file(
        original.path(),
        &FileLease::for_test().await,
        |_| {},
    )
    .await
    .unwrap();
    let circle = Audience::Circle(gifts()).to_string();
    db.staged_write::<_, _, _, _, DbError>(
        move |batch| Ok(batch.put_user_file("files", prepared, coven_database_base::Place::Cloud)),
        move |sql, file| {
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000000',?1,?2,0)",
                [circle, file.to_string()],
            )?;
            Ok(())
        },
    )
    .await
    .unwrap();
    db.close().await.unwrap();
    // The pin's tally counts file records: one in its circle, none in the store alone.
    let counting = Migration::breaking(
        2,
        "count",
        "UPDATE pins SET tally=(SELECT count(*) FROM coven_files)",
        OldWrites::Drop,
        declare(),
    );
    let db = match store
        .builder(declare(), vec![Migration::addition(1, "pins", schema), counting])
        .namespaces(namespaces())
        .open()
        .await
    {
        Ok(db) => db,
        Err(error) => panic!("{:?}", database_error(error)),
    };
    assert_eq!(db.schema_version().await.unwrap(), 2);
    let tally: i64 = db.inspect_writer(|sql, _| {
        sql.query_row("SELECT tally FROM pins", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(tally, 1);
    db.close().await.unwrap();
}
