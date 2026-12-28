use super::*;
use crate::clock::{Clock, WallTimerError};
use crate::progress::{Progress, ProgressChannel, RecordingClock, REPORT_INTERVAL};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// A clock on which a report is due each time one reads it, so every unit a
/// step counts is reported.
struct EveryReadIsDue(AtomicU32);

impl Clock for EveryReadIsDue {
    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH
    }
    fn elapsed(&self) -> Duration {
        REPORT_INTERVAL * self.0.fetch_add(1, Ordering::Relaxed)
    }
    fn sleep_until(
        &self,
        _at: SystemTime,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), WallTimerError>> + Send>>
    {
        Box::pin(std::future::ready(Err(WallTimerError::NoTimer)))
    }
}

/// What `remove_counted` reports while it deletes `root`.
fn reported(root: &Path) -> Vec<(u64, u64)> {
    let channel = ProgressChannel::new();
    let clock = Arc::new(RecordingClock::new(Arc::new(EveryReadIsDue(AtomicU32::new(0)))));
    clock.watch_progress(channel.watch());
    let mut report = ProgressReport::of(&channel, clock.clone());
    remove_counted(root, &mut report).unwrap();
    clock
        .seen()
        .into_iter()
        .map(|Progress { step: DeletionStep::DeletingFiles, done, total }| (done, total))
        .collect()
}

#[test]
fn the_count_of_files_comes_first_then_each_file() {
    let holder = tempfile::tempdir().unwrap();
    let root = holder.path().join("root");
    fs::create_dir_all(root.join("a/b")).unwrap();
    fs::create_dir(root.join("empty")).unwrap();
    for file in ["one", "a/two", "a/b/three"] {
        fs::write(root.join(file), b"bytes").unwrap();
    }
    assert_eq!(reported(&root), [(0, 3), (1, 3), (2, 3), (3, 3)]);
    assert!(!root.exists());
}

#[cfg(unix)]
#[test]
fn a_link_is_removed_uncounted_and_what_it_names_stays() {
    let holder = tempfile::tempdir().unwrap();
    let root = holder.path().join("root");
    let outside = holder.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("kept"), b"bytes").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
    assert_eq!(reported(&root), [(0, 0)]);
    assert!(!root.exists());
    assert!(outside.join("kept").exists());
}

#[test]
fn an_absent_folder_counts_no_files() {
    let holder = tempfile::tempdir().unwrap();
    assert_eq!(reported(&holder.path().join("absent")), [(0, 0)]);
}
