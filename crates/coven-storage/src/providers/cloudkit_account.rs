//! The iCloud account's changes, as `CKContainer` reports them (Appendix E.1).

use super::native;
use block2::RcBlock;
use coven_foundation::task::{caught_sync, report, BugSinkRef};
use objc2::{rc::Retained, runtime::ProtocolObject};
use objc2_cloud_kit::{CKAccountChangedNotification, CKContainer};
use objc2_foundation::{NSNotification, NSNotificationCenter, NSObjectProtocol, NSString};
use std::ptr::NonNull;
use tokio::sync::watch;

/// Watch the account `container_id`'s container reads: the count of its
/// changes, and the registration that counts them while it lives. None where
/// this program can't use CloudKit: its OS version has no zone sharing, or on
/// macOS it lacks the iCloud entitlement.
pub(crate) fn watch_account(
    container_id: &str,
    bugs: BugSinkRef,
) -> Option<(watch::Receiver<u64>, impl Send + Sync + 'static)> {
    if let Err(error) = native::check_available() {
        // The connection that follows reports this failure.
        tracing::debug!("no watch of the iCloud account: {error}");
        return None;
    }
    // A container posts the notification only once an instance of it exists.
    let container = objc2::rc::autoreleasepool(|_| unsafe {
        CKContainer::containerWithIdentifier(&NSString::from_str(container_id))
    });
    let (changes, observer) = observe(bugs);
    Some((changes, (container, observer)))
}

/// The observer of `CKAccountChangedNotification`, removed as it drops.
struct Observer(Retained<ProtocolObject<dyn NSObjectProtocol>>);

// Safety: the notification center is thread-safe, and this owner only hands
// its observer back to it, once.
unsafe impl Send for Observer {}
// Safety: as above; nothing reads the observer through a shared reference.
unsafe impl Sync for Observer {}

impl Drop for Observer {
    fn drop(&mut self) {
        objc2::rc::autoreleasepool(|_| unsafe {
            NSNotificationCenter::defaultCenter().removeObserver((*self.0).as_ref());
        });
    }
}

/// Count each account change the default notification center posts, on the
/// thread that posts it, while the observer lives. A panic hearing one goes
/// to `bugs`.
fn observe(bugs: BugSinkRef) -> (watch::Receiver<u64>, Observer) {
    let (count, changes) = watch::channel(0_u64);
    let heard = RcBlock::new(move |_: NonNull<NSNotification>| {
        // A panic unwinding into the notification center would end the
        // process.
        if let Err(bug) = caught_sync("hear an iCloud account change", || {
            count.send_modify(|count| *count += 1);
        }) {
            report(bugs.as_ref(), &bug);
        }
    });
    // Safety: the name is CloudKit's own, and the block, which the center
    // copies, holds only values any thread may use.
    let observer = objc2::rc::autoreleasepool(|_| unsafe {
        NSNotificationCenter::defaultCenter().addObserverForName_object_queue_usingBlock(
            Some(CKAccountChangedNotification),
            None,
            None,
            &heard,
        )
    });
    (changes, Observer(observer))
}

#[cfg(test)]
#[path = "cloudkit_account_tests.rs"]
mod tests;
