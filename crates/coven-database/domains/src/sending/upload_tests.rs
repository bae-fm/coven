use super::{APP_QUEUE_DELETE, APP_QUEUE_INSERT};
use crate::test_support::refused_as_internal;

/// The app's SQL can't write the upload queue.
#[test]
fn app_statements_cannot_write_the_queue() {
    refused_as_internal(APP_QUEUE_DELETE);
    refused_as_internal(APP_QUEUE_INSERT);
}
