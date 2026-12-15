use crate::test_support::records;
use crate::test_support::TestStore;
use crate::write::tests::{count, notes, sql, NOTES};

#[tokio::test]
async fn queued_value_errors_preserve_full_width_lengths() {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    database.inspect_writer(|db, _| {
        db.set_value_limit(4096);
        assert_eq!(
            coven_database_transactions::local::queue_write::check_value_length(db, "write plaintext", 4096)
                .unwrap(),
            4096
        );
        for length in [4097, u64::from(u32::MAX) + 1, u64::MAX] {
            let error = coven_database_transactions::local::queue_write::check_value_length(
                db,
                "write plaintext",
                length,
            )
            .unwrap_err();
            let coven_database_base::DbError::TooLarge { field, actual, maximum } = error else {
                panic!("expected TooLarge, got {error:?}");
            };
            assert_eq!(field, "write plaintext");
            assert_eq!(actual, length);
            assert_eq!(maximum, 4096u64);
        }
    });
    database.close().await.unwrap();
}

#[tokio::test]
async fn the_queue_limit_reserves_key_ids_without_reserving_ciphertext() {
    let source = TestStore::new();
    let source = source.schema(notes(), NOTES).await.unwrap();
    const INSERT: &str = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100) INSERT INTO notes SELECT 'import-'||i,'Imported note','' FROM n";
    sql(&source, INSERT).await.unwrap();
    let record = records(&source).remove(0);
    let plaintext =
        coven_format::write_stream::WriteEncoder::new(&record).unwrap().plaintext_length();
    let target = TestStore::new();
    let db = target.schema(notes(), NOTES).await.unwrap();
    let old = db.inspect_writer(|db, _| db.set_value_limit(plaintext as i32 + 24));
    let result = sql(&db, INSERT).await;
    db.inspect_writer(|db, _| db.set_value_limit(old));
    assert!(matches!(result, Err(coven_database_base::DbError::TooLarge { .. })), "{result:?}");
    for table in ["notes", "_coven_writes", "_coven_uploads"] {
        assert_eq!(count(&db, table), 0, "{table}");
    }
    let encoder = coven_format::write_stream::WriteEncoder::new(&record).unwrap();
    let sealed = coven_format::sealed_write::sealed_length(
        encoder.header_frame().len(),
        &encoder.header().parts.iter().map(|p| p.plaintext_length).collect::<Vec<_>>(),
    )
    .unwrap();
    let limit = plaintext + 71; // One store key, one part key and the queue row overhead.
    assert!(sealed > limit);
    db.inspect_writer(|db, _| db.set_value_limit(limit as i32));
    sql(&db, INSERT).await.unwrap();
    crate::database::tests::sync::upload::attempt(&db, 17).await.unwrap();
    assert_eq!(records(&db)[0].parts, record.parts);
    assert!(crate::database::tests::sync::upload::selected(&db).await.1.is_some());
    db.inspect_writer(|db, _| db.set_value_limit(old));
    db.close().await.unwrap();
    source.close().await.unwrap();
}
