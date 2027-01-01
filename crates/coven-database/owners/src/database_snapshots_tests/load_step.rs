use crate::test_support::records;
use crate::test_support::snapshots::{frames, id, stream};
use crate::test_support::TestStore;
use crate::test_support::{notes, sql, NOTES};
use coven_database_base::load_step::LoadStep;
use coven_foundation::clock::Clock;
use coven_foundation::id_source::SequentialIds;
use coven_foundation::progress::{Progress, ProgressReport, RecordingClock, REPORT_INTERVAL};
use coven_merge::Audience;
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::watch;

/// A clock each reading of which moves a report's interval on, so every
/// update is reported.
struct Stepping(Mutex<Duration>);

impl Clock for Stepping {
    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + *self.0.lock().unwrap()
    }
    fn elapsed(&self) -> Duration {
        let mut elapsed = self.0.lock().unwrap();
        *elapsed += REPORT_INTERVAL;
        *elapsed
    }
    fn sleep_until(
        &self,
        _at: std::time::SystemTime,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), coven_foundation::clock::WallTimerError>>
                + Send,
        >,
    > {
        Box::pin(std::future::ready(Err(coven_foundation::clock::WallTimerError::NoTimer)))
    }
}

fn at(step: LoadStep, done: u64, total: u64) -> Progress<LoadStep> {
    Progress { step, done, total }
}

/// When the loading library gets its first row.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FirstRow {
    BeforeStaging,
    BeforeTheLoad,
    Loaded,
}

/// Ben's laptop loads Ana's store snapshot and the slot after it in one
/// transaction. It reports installing the snapshot's rows, one table at a
/// time in each of installing's `passes`, then the slot it applies in
/// that transaction: each step from its start to its end, one unit at a
/// time, `done` never passing its total. A load of an
/// empty library reads the staged rows in place, in one pass. A load of any
/// other, such as one that got a row while the snapshot was staged, copies
/// them first.
async fn loading_reports_its_tables_then_its_slots(first_row: FirstRow, passes: u64) {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','first','')").await.unwrap();
    let first = records(&a).remove(0);
    if first_row == FirstRow::BeforeStaging {
        b.receive(first.clone().into()).await.unwrap();
    }
    let snapshot = frames(&a, Audience::Store).await;
    let prefix = snapshot.prefix.clone();
    sql(&a, "UPDATE notes SET title='second'").await.unwrap();
    let after = records(&a).pop().unwrap();
    let (sender, watch) = watch::channel(None);
    let clock = Arc::new(RecordingClock::new(Arc::new(Stepping(Mutex::new(Duration::ZERO)))));
    clock.watch(watch);
    let reload = crate::test_support::reload(
        &b,
        vec![(id(Audience::Store), prefix, Cursor::new(snapshot.concat()))],
        vec![stream(&after)],
        Arc::new(crate::test_utils::TestAuthorship),
    )
    .await;
    if first_row == FirstRow::BeforeTheLoad {
        b.receive(first.into()).await.unwrap();
    }
    b.load_snapshots::<crate::test_support::pending::Record, _>(
        reload,
        Some(ProgressReport::new(sender, clock.clone())),
    )
    .await
    .unwrap();

    // The app's and coven's own `coven_files`.
    let tables = passes * (notes().len() as u64 + 1);
    let expected: Vec<_> = (0..=tables)
        .map(|done| at(LoadStep::Installing, done, tables))
        .chain((0..=1).map(|done| at(LoadStep::InstallingSlots, done, 1)))
        .collect();
    assert_eq!(clock.seen(), expected);
}

coven_foundation::test_cases! {
    tokio::test;
    loading_reports_its_tables_then_its_slots;
    a_library_with_rows_reports_two_passes_over_its_tables(FirstRow::BeforeStaging, 2);
    a_library_that_got_a_row_while_staging_reports_two_passes(FirstRow::BeforeTheLoad, 2);
    an_empty_library_reports_one_pass_over_its_tables(FirstRow::Loaded, 1);
}
