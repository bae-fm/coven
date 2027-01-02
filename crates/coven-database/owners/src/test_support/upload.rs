//! The upload queue as tests read and empty it.

use crate::test_support::records;
use crate::StoreDatabase;
use coven_database_base::DbError;
use coven_format::sealed_write::WriteObjectPrefix;
use coven_merge::WriteId;

/// The oldest waiting write and the keys its first attempt fixed, if any.
pub async fn selected(db: &StoreDatabase) -> (WriteId, Option<WriteObjectPrefix>) {
    db.oldest_upload_keys().await.unwrap().unwrap()
}

pub async fn attempt(db: &StoreDatabase, byte: u8) -> Result<Option<WriteId>, DbError> {
    db.prepare_upload(move |_, _, header| {
        let key = coven_foundation::id_source::KeyId(uuid::Uuid::from_bytes([byte; 16]));
        Ok(WriteObjectPrefix {
            format: coven_format::FormatVersion::CURRENT,
            store_key: key,
            part_keys: vec![key; header.parts.len()],
        })
    })
    .await
}

/// Empty `db`'s upload queue, as though every write in it were sent.
pub fn empty_queue(db: &StoreDatabase) {
    db.inspect_writer(|db, _| coven_database_domains::sending::upload::empty_queue(db));
}

pub async fn landed(db: &StoreDatabase, through: WriteId) {
    db.begin_claim(coven_database_domains::ClaimWork::Writes(through.number), |_| {
        Ok::<_, coven_database_base::DbError>(coven_database_domains::ClaimAttempt {
            membership: None,
            path: coven_format::path::ObjectPath::slot(
                crate::test_support::store_id(),
                1u64.try_into().unwrap(),
            ),
            bytes: Box::new(std::io::Cursor::new(vec![1, 2])),
        })
    })
    .await
    .unwrap();
    db.settle_claim(coven_database_domains::ClaimRead::Kept(Some(Box::new(std::io::Cursor::new(
        vec![1, 2],
    )))))
    .await
    .unwrap();
    assert!(db.finish_claim(None).await.is_err());
    for record in records(db).into_iter().filter(|r| r.header.position.number <= through.number) {
        assert_eq!(
            db.receive(record.into()).await.unwrap(),
            coven_database_base::ApplyOutcome::Applied
        );
    }
}
