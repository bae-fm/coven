use crate::test_database::{next, no_values, TestDatabase};
use crate::WaitedCount;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// A program's count of the marked queries whose reader waits.
#[derive(Clone, Default)]
struct Waited(Arc<AtomicUsize>);

impl Waited {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl WaitedCount for Waited {
    fn add_one(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn remove_one(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn albums() -> TestDatabase {
    TestDatabase::open("CREATE TABLE albums (id INTEGER PRIMARY KEY)")
}

/// The program counts a marked query only while a guard exists: from the
/// guard's start, even on a query marked before it, until the guard drops,
/// the query's run returns or the query ends.
#[tokio::test]
async fn a_marked_query_counts_in_the_programs_count_only_while_a_guard_exists() {
    let db = albums();
    let mut query =
        db.subscribe_rows("SELECT id FROM albums", no_values(), |row| row.get::<_, i64>(0));
    let waits = query.waits();
    let waited = Waited::default();
    next(&mut query).await;
    let guard = waits.start(waited.clone());
    assert_eq!(waited.count(), 0);
    drop(guard);

    db.commit("INSERT INTO albums VALUES (1)");
    assert_eq!(waited.count(), 0);
    let guard = waits.start(waited.clone());
    assert_eq!(waited.count(), 1);
    drop(guard);
    assert_eq!(waited.count(), 0);

    // The run settles the query, and the guard counts the next mark.
    let guard = waits.start(waited.clone());
    next(&mut query).await;
    assert_eq!(waited.count(), 0);
    db.commit("INSERT INTO albums VALUES (2)");
    assert_eq!(waited.count(), 1);

    // A dropped query delivers nothing more.
    drop(query);
    assert_eq!(waited.count(), 0);
    drop(guard);
    let guard = waits.start(waited.clone());
    assert_eq!(waited.count(), 0);
    drop(guard);
    db.close();
}

/// Guards that exist at once count their query once, in the count of the one
/// started first, which the next one's takes over as it drops.
#[tokio::test]
async fn guards_of_one_query_count_it_once() {
    let db = albums();
    let mut query =
        db.subscribe_rows("SELECT id FROM albums", no_values(), |row| row.get::<_, i64>(0));
    let waits = query.waits();
    let (first, second) = (Waited::default(), Waited::default());
    next(&mut query).await;
    let one = waits.start(first.clone());
    let two = waits.start(second.clone());
    db.commit("INSERT INTO albums VALUES (1)");
    assert_eq!((first.count(), second.count()), (1, 0));
    drop(one);
    assert_eq!((first.count(), second.count()), (0, 1));
    let three = waits.start(second.clone());
    assert_eq!(second.count(), 1);
    drop(two);
    assert_eq!(second.count(), 1);
    drop(three);
    assert_eq!(second.count(), 0);
    assert_eq!(db.handle().undelivered_live_queries(), 1);
    drop(query);
    db.close();
}
