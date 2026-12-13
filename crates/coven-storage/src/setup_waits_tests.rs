use super::*;
use crate::recording_clock::RecordingClock;
use std::sync::Arc;

fn limited() -> StorageError {
    crate::providers::ProviderResponse::injected(
        crate::CloudProvider::S3,
        StorageFailure::RateLimited,
        429,
        None,
    )
}

#[tokio::test]
async fn one_minute_bounds_every_step_of_a_setup_call() {
    let clock = Arc::new(RecordingClock::default());
    let waits = SetupWaits::default();
    let refusals = std::sync::atomic::AtomicUsize::new(2);
    let answer = || async {
        match refusals.try_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |left| left.checked_sub(1),
        ) {
            Ok(_) => Err(limited()),
            Err(_) => Ok(()),
        }
    };
    waits.resend(clock.as_ref(), answer).await.unwrap();
    // A later step continues the same backoff and the same minute.
    let error =
        waits.resend(clock.as_ref(), || async { Err::<(), _>(limited()) }).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::RateLimited);
    assert_eq!(clock.waits(), [1, 2, 4, 8, 16].map(Duration::from_secs));
}

#[tokio::test]
async fn nothing_resends_after_a_failed_cleanup_or_another_failure() {
    let clock = RecordingClock::default();
    let waits = SetupWaits::default();
    let failed_cleanup = StorageError::Cleanup {
        operation: Box::new(limited()),
        cleanup: Box::new(StorageFailure::Network.into()),
    };
    assert!(!waits.wait_to_resend(&clock, &failed_cleanup).await);
    assert!(!waits.wait_to_resend(&clock, &StorageFailure::Network.into()).await);
    assert!(clock.waits().is_empty());
}
