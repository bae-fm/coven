//! A store's connection through setup, stopping, starting and closing, with the app's writes and invites around them.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_storage::test_utils::Faults;
use std::time::Duration;

/// An invite ends when its lifetime does with sync stopped too: the handle
/// writes its expiry, which the app's live query hears, and so does opening
/// for one that ended while the store was closed (§13.2). The ended invite's
/// own work waits for a connected pass.
#[tokio::test]
async fn an_invite_expires_with_sync_stopped_and_while_closed() {
    let f = TrackedStore::new().await;
    f.setup().await.unwrap();
    synced(&f.handle).await;
    let invite = || async {
        invite(
            &f.handle,
            MemberRole::Member,
            InviteAccess::S3AccessKey {
                access_key_id: "carol-key".into(),
                secret_access_key: SecretText::new("carol-secret".into()),
            },
            coven::InviteLifetime::SevenDays,
        )
        .await
    };
    let mut invites = f.handle.test_invites();
    assert!(invites.next().await.is_empty());
    // Made after the handle opened, so its expiry joins the handle's wakes.
    let first = invite().await;
    assert_eq!(invites.next().await, std::slice::from_ref(&first));
    f.handle.stop_sync().await.unwrap();
    f.clock.set(first.expires_at - Duration::from_secs(1));
    f.handle.test_parked().await;
    let open = f.handle.test_invites().next().await;
    assert_eq!(open, std::slice::from_ref(&first), "the invite ended before its lifetime");
    f.clock.set(first.expires_at);
    assert!(invites.next().await.is_empty());
    f.setup().await.unwrap();
    let second = invite().await;
    assert_eq!(invites.next().await, std::slice::from_ref(&second));
    drop(invites);
    f.handle.close().await.unwrap();
    f.clock.set(second.expires_at);
    let handle = tracked_builder(&f.app, f.clock.clone(), f.connector.clone())
        .open(f.directory.id(), |_| ())
        .await
        .unwrap();
    assert!(handle.read(Invite::list).await.unwrap().is_empty());
    handle.close().await.unwrap();
}

#[tokio::test]
async fn setup_starts_sync_and_committed_writes_wake_it_without_a_tick() {
    let f = TrackedStore::new().await;
    assert_eq!(f.handle.test_sync_status().latest().await.state, SyncState::NotSynced);
    assert_eq!(f.handle.store_key_state().unwrap(), StoreKeyState::Available);
    let connected = f.setup().await.unwrap();
    assert_eq!(connected.connection.key_state, StoreKeyState::Available);
    synced(&f.handle).await;
    f.handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('one','written')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    wait_for_sent(&f.handle).await;
    assert!(f.handle.test_queued_writes().await.unwrap().is_empty());
    f.handle.close().await.unwrap();
}

#[tokio::test]
async fn stop_start_idle_tick_offline_recovery_and_close_use_the_injected_clock() {
    let f = TrackedStore::new().await;
    f.setup().await.unwrap();
    synced(&f.handle).await;
    stop(&f).await;
    f.handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('held','offline')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let before = f.storage.request_count();
    f.advance(Duration::from_secs(90));
    f.handle.sync_now();
    stop(&f).await;
    assert_eq!(f.storage.request_count(), before);
    // The clock moved since the last pass, so the next one's end moves the
    // last synced time.
    f.handle.start_sync().await.unwrap();
    synced_since(&f.handle, f.clock.now()).await;
    f.storage.set_faults(Faults { fail_next: usize::MAX, ..Faults::none() }).await;
    f.advance(Duration::from_secs(30));
    last_pass(&f.handle, |last| matches!(last, Some(LastPass::Offline { .. }))).await;
    f.storage.set_faults(Faults::none()).await;
    f.advance(Duration::from_secs(30));
    synced(&f.handle).await;
    f.handle.close().await.unwrap();
    let closed = f.storage.request_count();
    f.advance(Duration::from_secs(90));
    assert!(f.handle.start_sync().await.is_err());
    assert_eq!(f.storage.request_count(), closed);
    assert!(matches!(f.handle.store_key_state(), Err(KeyError::StoreClosed)));
}
