//! What applying a received change costs: in proportion to the change
//! (§21.2). The test compares the CPU time of two applications of a slot,
//! however coven does the work, so a new way to repeat it fails it too.

use coven_database::test_support;
use coven_database::test_support::{count, records, TestStore};
use coven_database::test_utils::WorkCounter;
use coven_database::*;
use coven_format::{sequence::SlotHeader, write::WriteRecord};
use coven_merge::slot;

/// The writes a device with `tables` and `schema` made by running each of
/// `writes`, as they upload.
async fn made(tables: Vec<SyncedTable>, schema: String, writes: Vec<String>) -> Vec<WriteRecord> {
    let store = TestStore::new();
    let db = open(&store, tables, schema).await;
    for write in writes {
        run(&db, write).await;
    }
    let made = records(&db);
    db.close().await.unwrap();
    made
}

async fn open(store: &TestStore, tables: Vec<SyncedTable>, schema: String) -> StoreDatabase {
    store
        .builder(tables, vec![Migration::addition(1, "schema", schema.leak())])
        .open()
        .await
        .unwrap()
}

async fn run(db: &StoreDatabase, statements: String) {
    db.write(move |sql| Ok::<_, DbError>(sql.execute_batch(&statements)?)).await.unwrap();
}

/// A device applying another's writes, one a slot, counting what each costs.
struct Receiver {
    db: StoreDatabase,
    counter: WorkCounter,
    applied: u64,
    _store: TestStore,
}

impl Receiver {
    async fn new(tables: Vec<SyncedTable>, schema: String) -> Self {
        let store = TestStore::new();
        let db = open(&store, tables, schema).await;
        let counter = WorkCounter::new();
        db.test_track_work(counter.clone()).await.unwrap();
        Self { db, counter, applied: 0, _store: store }
    }

    /// Apply `write` as the next slot, as sync does, and return the CPU time
    /// applying it took.
    async fn apply(&mut self, write: &WriteRecord) -> u64 {
        let at = self.applied + 1;
        self.counter.take();
        let outcome = self
            .db
            .apply_slot::<test_support::pending::Record, _, _>(
                IncomingSlot {
                    slot: slot(at),
                    header: SlotHeader {
                        device: write.header.position.device,
                        claim: write.header.position.number,
                        author: test_support::member(1),
                        after: at - 1,
                    },
                    digest: [0x31; 32],
                    content: SlotContent::Writes {
                        size: 1,
                        writes: vec![test_support::snapshots::stream(write)],
                    },
                },
                coven_database::test_utils::idle_writers(),
                || Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Applied);
        self.applied = at;
        self.counter.take().apply_cpu
    }

    async fn close(self) {
        self.db.close().await.unwrap();
    }
}

fn shared(table: &str) -> SyncedTable {
    SyncedTable::new(table, RowIdentity::SharedKey)
}

const ITEMS: &str = "CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL)";

/// The CPU time a row that applying one change of `rows` new rows costs, the
/// least of `runs` new devices. Its rows are wide enough that even a few
/// hundred of them pass the merge rows coven keeps in memory (§21.2), so a
/// change of few and a change of many read their rows equally often.
async fn cost_per_row(rows: u32, runs: u32) -> u64 {
    let writes = made(
        vec![shared("items")],
        ITEMS.into(),
        vec![format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{rows})
             INSERT INTO items SELECT printf('%06d',i), printf('%01000d',i) FROM n"
        )],
    )
    .await;
    let mut least = u64::MAX;
    for _ in 0..runs {
        let mut device = Receiver::new(vec![shared("items")], ITEMS.into()).await;
        least = least.min(device.apply(&writes[0]).await);
        assert_eq!(count(&device.db, "items"), i64::from(rows));
        device.close().await;
    }
    least / u64::from(rows)
}

/// A change of many rows costs no more a row than a change of few. A row of
/// 4,000 measures 1.2 times a row of 500; it measures 7.1 times when the read
/// of a write's next record steps past the records already done.
#[tokio::test]
async fn the_cost_of_a_row_does_not_grow_with_the_rows_of_its_change() {
    let few = cost_per_row(500, 3).await;
    let many = cost_per_row(4000, 3).await;
    let ratio = many as f64 / few as f64;
    assert!(ratio < 2.5, "a row of 4,000 cost {ratio:.2} times a row of 500: {many} and {few}");
}
