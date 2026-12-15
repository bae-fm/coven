//! What the store publishes a person's retry would do while an upload's
//! cooldown lasts.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::HANG_GUARD;
use coven_storage::StorageFailure;
use std::time::Duration;

/// What `retry_now` came to, within the test's patience.
async fn answer(answer: RetryAnswer) -> RetryOutcome {
    tokio::time::timeout(HANG_GUARD, answer).await.expect("the retry was answered")
}

/// An upload's Retry-After begins a cooldown while the loop is idle: what
/// the person's retry would do says when it ends, and returns to a pass
/// when it ends, before any idle pass and with no pass requested, so an app
/// offers Retry Now again without polling.
#[tokio::test]
async fn an_uploads_cooldown_is_published_until_it_ends() {
    use {attach, file_network, wait_for_empty_queue};
    let network = file_network().await;
    let device = &network.devices[0];
    device.handle.set_uploads_paused(true).await.unwrap();
    attach(&device.handle, "photo", vec![3; 2048]).await;
    network.sync(0).await;
    let mut effect = device.handle.test_retry_effect();
    assert_eq!(effect.latest().await, RetryEffect::Pass);
    device
        .storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::RateLimited,
            retry_after: Some(200),
            ..Faults::none()
        })
        .await;
    device.handle.set_uploads_paused(false).await.unwrap();
    let until = network.clock.now() + Duration::from_secs(200);
    effect.wait_for(|effect| *effect == RetryEffect::CoolingDown { until }).await;
    // The upload waits, so its retry after the cooldown wakes nothing. Idle
    // passes come every thirty seconds here; the cooldown's end comes first.
    device.handle.set_uploads_paused(true).await.unwrap();
    network.clock.set(until);
    effect.wait_for(|effect| *effect == RetryEffect::Pass).await;
    let outcome = answer(device.handle.retry_now().await.unwrap()).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    device.handle.set_uploads_paused(false).await.unwrap();
    wait_for_empty_queue(&device.handle).await;
    network.close().await;
}
