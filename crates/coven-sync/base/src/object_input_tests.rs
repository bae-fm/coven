use super::*;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::{
    files::{StoreDir, StoreDirectories, StoreFiles},
    id_source::StoreId,
};
use coven_storage::{
    test_utils::{MemoryRequest, MemoryStorage},
    ObjectPath,
};
use std::sync::Arc;

#[tokio::test]
async fn a_partial_response_retries_with_one_download_slot() {
    use coven_storage::{
        test_utils::BodyFailure, test_utils::Faults, TransferBudget, TransferLimits,
    };

    let storage = MemoryStorage::builder()
        .build()
        .unwrap()
        .with_transfers(Arc::new(TransferBudget::new(TransferLimits::default())));
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, b"abcdefghij").await.unwrap();
    let mut faults = Faults::none();
    faults.body_failures.insert(path.clone(), BodyFailure::Interrupted(2));
    storage.set_faults(faults).await;
    let response = storage.stream_object(&path, None).await.unwrap();
    let result = ObjectInput::receive_response(&receiver.db, &storage, &path, response).await;
    assert!(
        matches!(result, Err(SyncError::Storage(error)) if error.failure() == StorageFailure::Network)
    );

    storage.set_faults(Faults::none()).await;
    let response = storage.stream_object(&path, None).await.unwrap();
    let input = tokio::time::timeout(
        HANG_GUARD,
        ObjectInput::receive_response(&receiver.db, &storage, &path, response),
    )
    .await
    .expect("the unused whole response releases capacity for the missing suffix")
    .unwrap();
    assert!(input.received().await.unwrap());
    assert_eq!(input.read(&storage, ByteRange::new(0, 10).unwrap()).await.unwrap(), b"abcdefghij");
    assert!(storage.request_trace().iter().any(|request| {
        matches!(request, MemoryRequest::Read(_, Some(range)) if range.start() == 2 && range.end() == 10)
    }));
    receiver.db.close().await.unwrap();
}

/// A response's bytes, which hold a connection to storage until they are dropped.
struct OnConnection {
    bytes: std::io::Cursor<&'static [u8]>,
    _connection: tokio::sync::oneshot::Sender<()>,
}

#[async_trait::async_trait]
impl coven_storage::ObjectBody for OnConnection {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, coven_storage::StorageError> {
        coven_storage::ObjectBody::read(&mut self.bytes, output).await
    }
}

/// A consumer with a response for an object waits for the one that receives the
/// object, which may need the response's connection. The response goes first.
#[tokio::test]
async fn a_response_is_let_go_while_another_consumer_receives() {
    let storage = MemoryStorage::builder().build().unwrap();
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, b"abcdefghij").await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let first = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let mut receiving = first.stream(&storage).await;
    let (_connection, freed) = tokio::sync::oneshot::channel();
    let body = OnConnection { bytes: std::io::Cursor::new(b"abcdefghij"), _connection };
    let response = coven_storage::ObjectStream::new(object, None, body).unwrap();
    let both = async {
        tokio::join!(
            ObjectInput::receive_response(&receiver.db, &storage, &path, response),
            async {
                freed.await.unwrap_err();
                receiving.drain().await.unwrap();
                drop(receiving);
            }
        )
    };
    let (second, ()) =
        tokio::time::timeout(HANG_GUARD, both).await.expect("neither waits for the other");
    assert!(second.unwrap().received().await.unwrap());
    receiver.db.close().await.unwrap();
}

#[tokio::test]
async fn overlapping_ranges_reopen_and_changed_native_ids_do_not_fetch_retained_bytes() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let mut receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, b"abcdefghij").await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    assert_eq!(input.read(storage.as_ref(), ByteRange::new(2, 6).unwrap()).await.unwrap(), b"cdef");
    let before = storage.request_trace().len();
    assert_eq!(
        input.read(storage.as_ref(), ByteRange::new(0, 8).unwrap()).await.unwrap(),
        b"abcdefgh"
    );
    let reads: Vec<_> = storage.request_trace()[before..]
        .iter()
        .filter_map(|request| match request {
            MemoryRequest::Read(_, Some(range)) => Some((range.start(), range.end())),
            _ => None,
        })
        .collect();
    assert_eq!(reads, [(0, 2), (6, 8)]);
    receiver.reopen().await;
    let before = storage.request_trace().len();
    let mut native = object.clone();
    native.object_id.push_str("-listing");
    native.revision.push_str("-listing");
    let input = ObjectInput::observe(&receiver.db, &native).await.unwrap();
    assert_eq!(
        input.read(storage.as_ref(), ByteRange::new(0, 8).unwrap()).await.unwrap(),
        b"abcdefgh"
    );
    assert_eq!(storage.request_trace().len(), before);
    native.size += 1;
    assert!(
        matches!(ObjectInput::observe(&receiver.db,&native).await,Err(SyncError::Storage(error)) if error.failure()==StorageFailure::Protocol)
    );
}

#[tokio::test]
async fn same_size_same_time_floor_replacement_fetches_the_new_revision() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    let path = ObjectPath::floor(store());
    storage.create(&path, b"a").await.unwrap();
    let first = storage.status(&path).await.unwrap().unwrap();
    let input = ObjectInput::observe(&receiver.db, &first).await.unwrap();
    assert_eq!(input.read(storage.as_ref(), ByteRange::new(0, 1).unwrap()).await.unwrap(), b"a");
    storage.replace(&first, b"b").await.unwrap();
    let second = storage.status(&path).await.unwrap().unwrap();
    assert_eq!(first.stored_at, second.stored_at);
    assert_ne!(first.revision, second.revision);
    let input = ObjectInput::observe(&receiver.db, &second).await.unwrap();
    assert_eq!(input.read(storage.as_ref(), ByteRange::new(0, 1).unwrap()).await.unwrap(), b"b");
}

#[tokio::test]
async fn simultaneous_consumers_share_the_in_flight_range() {
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let receiver = Fixture::new().await;
    let path = ObjectPath::slot(store(), 1.try_into().unwrap());
    storage.create(&path, b"abcdefghij").await.unwrap();
    let object = storage.status(&path).await.unwrap().unwrap();
    let first = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let second = ObjectInput::observe(&receiver.db, &object).await.unwrap();
    let before = storage.request_trace().len();
    let range = ByteRange::new(0, 10).unwrap();
    let (first, second) =
        tokio::join!(first.read(storage.as_ref(), range), second.read(storage.as_ref(), range));
    assert_eq!(first.unwrap(), second.unwrap());
    assert_eq!(storage.request_trace().len() - before, 1);
}

#[tokio::test]
#[ignore = "requires COVEN_IO_LEAN"]
async fn io_differential_retained_ranges_and_refusal_eviction() {
    use serde_json::json;
    let mut cases = Vec::new();
    let mut results = Vec::new();
    for start in 0..4u64 {
        let storage = Arc::new(MemoryStorage::builder().build().unwrap());
        let mut receiver = Fixture::new().await;
        let path = ObjectPath::slot(store(), 1.try_into().unwrap());
        storage.create(&path, b"abcdefghij").await.unwrap();
        let object = storage.status(&path).await.unwrap().unwrap();
        let refusal = crate::PendingRecord::new(
            crate::PendingSubject::Slot(coven_merge::slot(1)),
            crate::PendingReason::Refused(crate::Refusal::Signature { cause: None }),
        );
        receiver.db.record_pending(refusal.clone()).await.unwrap();
        let actions = vec![
            json!({"op":"read","start":start,"end":start+3}),
            json!({"op":"read","start":0,"end":8}),
            json!({"op":"wait"}),
            json!({"op":"reopen"}),
            json!({"op":"read","start":start,"end":8}),
            json!({"op":"evict"}),
            json!({"op":"wait"}),
            json!({"op":"reopen"}),
        ];
        let mut output = Vec::new();
        for action in &actions {
            let before = storage.request_trace().len();
            match action["op"].as_str().unwrap() {
                "read" => {
                    let input = ObjectInput::observe(&receiver.db, &object).await.unwrap();
                    input
                        .read(
                            storage.as_ref(),
                            ByteRange::new(
                                action["start"].as_u64().unwrap(),
                                action["end"].as_u64().unwrap(),
                            )
                            .unwrap(),
                        )
                        .await
                        .unwrap();
                }
                "reopen" => receiver.reopen().await,
                "evict" => {
                    ObjectInput::observe(&receiver.db, &object)
                        .await
                        .unwrap()
                        .retained
                        .release_ranges()
                        .await
                        .unwrap();
                    receiver.db.set_input_budget(0).await.unwrap();
                }
                "wait" => (),
                action => panic!("unexpected action {action}"),
            }
            let fetched: u64 = storage.request_trace()[before..]
                .iter()
                .map(|request| match request {
                    MemoryRequest::Read(_, Some(range)) => range.byte_count(),
                    request => panic!("unexpected request {request:?}"),
                })
                .sum();
            let budget = receiver.db.input_budget().await.unwrap();
            let refused =
                receiver.db.pending::<crate::PendingRecord>().await.unwrap().contains(&refusal);
            output.push(json!({"fetched":fetched,"retained":budget.retained,"refused":refused}));
        }
        cases.push(json!({"check":"retained","actions":actions}));
        results.push(json!(output));
    }
    assert_eq!(results, crate::test_support::io_runner(&cases));
}

pub(crate) fn store() -> StoreId {
    coven_storage::test_utils::STORE_ID
}

async fn open(directory: StoreDir) -> StoreDatabase {
    coven_database::DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![])
        .migrations(vec![])
        .open()
        .await
        .unwrap()
}

pub(crate) struct Fixture {
    // Fields drop in this order: the store closes before its folder goes.
    pub(crate) db: StoreDatabase,
    directory: StoreDir,
    _temp: tempfile::TempDir,
}
impl Fixture {
    /// A copy of the store this test process made, open.
    pub(crate) async fn new() -> Self {
        static MADE: tokio::sync::OnceCell<StoreFiles> = tokio::sync::OnceCell::const_new();
        let files = MADE.get_or_init(|| crate::test_support::made_store(store(), open)).await;
        let temp = tempfile::tempdir().unwrap();
        let directory =
            StoreDirectories::new(temp.path().into(), coven_foundation::task::HeardBugs::shared())
                .publish_store_files(store(), files)
                .unwrap();
        let db = open(directory.clone()).await;
        Self { _temp: temp, directory, db }
    }
    pub(crate) async fn reopen(&mut self) {
        self.db.close().await.unwrap();
        self.db = open(self.directory.clone()).await;
    }
}
