use super::{PassProgress, PassReports};
use coven_foundation::task::HeardBugs;

fn reading(read: u64) -> PassProgress {
    PassProgress::Reading { read, applied: 0, total: 40 }
}

/// A watch hears what a running pass reports, and nothing that is reported
/// while none runs; the pass's end takes its progress with it, and the store's
/// close ends the watch.
#[tokio::test]
async fn a_watch_hears_a_running_pass_alone() {
    let handle = crate::store_failure::StoreHandle::recording_all(HeardBugs::shared());
    let reports = PassReports::new(handle.clone());
    let mut watch = reports.subscribe();
    assert_eq!(watch.next().await, Some(None));
    reports.report(Some(reading(1)));
    assert_eq!(reports.subscribe().next().await, Some(None), "no pass runs");
    let pass = reports.pass_begins();
    reports.report(Some(reading(2)));
    assert_eq!(watch.next().await, Some(Some(reading(2))));
    reports.report(Some(reading(3)));
    reports.report(Some(reading(4)));
    assert_eq!(watch.next().await, Some(Some(reading(4))), "the newest is heard");
    drop(pass);
    assert_eq!(watch.next().await, Some(None));
    handle.close();
    assert_eq!(watch.next().await, None);
}
