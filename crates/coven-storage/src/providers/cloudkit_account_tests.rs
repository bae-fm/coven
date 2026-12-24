use super::*;
use coven_foundation::task::LoggedBugs;
use std::sync::Arc;

/// Post the notification CloudKit posts when the iCloud account changes,
/// which reaches its observers before this returns.
fn post_account_change() {
    objc2::rc::autoreleasepool(|_| unsafe {
        NSNotificationCenter::defaultCenter()
            .postNotificationName_object(CKAccountChangedNotification, None);
    });
}

#[test]
fn an_account_change_is_heard_once_and_no_longer_after_the_observer_drops() {
    let (changes, observer) = observe(Arc::new(LoggedBugs));
    post_account_change();
    assert_eq!(*changes.borrow(), 1);
    drop(observer);
    post_account_change();
    assert_eq!(*changes.borrow(), 1);
}
