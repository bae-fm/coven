//! The store keys a session holds and the connection they keep: unlocking and
//! forgetting them, a dropped sign-in, and the call every storage call runs
//! as (E5, E10, E15).

use super::*;
use crate::test_support::StoreFixture;
use coven_crypto::custody::{Custody, KeyringCustody, StoreKeychain};
use coven_foundation::clock::within;
use coven_storage::test_utils::SignIn;
use coven_storage::{DropboxAccess, ObjectPath};
use coven_sync::{RetryEffect, RetryOutcome, SyncState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[tokio::test]
async fn unlocking_preserves_the_requested_connection_lifetime() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    f.keychain().fail_next_operation();
    assert!(f.connections.forget_store_keys().await.is_err());
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    // Neither forgetting records a failure: the last pass still ended synced.
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    f.connections.forget_store_keys().await.unwrap();
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Locked);
    assert!(f.connections.start().await.is_err());
    let opened = f.connections.unlock().await.unwrap();
    assert_eq!(opened.key_state, StoreKeyState::Available);
    assert_eq!(f.sync_status().latest().await.state, SyncState::Synced);
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    f.close().await;
}

#[tokio::test]
async fn forgetting_keys_finishes_the_active_pass_before_removing_custody() {
    let f = StoreFixture::synced_on_s3().await;
    let (listed, listing) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_read(ObjectPath::floor(f.id()), listed, resumed).await;
    f.connections.sync_now();
    listing.await.unwrap();
    let paused = f.connections.pause_asked_from_now();
    let connections = f.connections.clone();
    let forget = connections.forget_store_keys();
    tokio::pin!(forget);
    // Forgetting asks the loop to pause, which it takes only after its pass.
    tokio::select! {
        result = &mut forget => panic!("custody was removed during an active sync: {result:?}"),
        () = paused => {}
    }
    resume.send(()).unwrap();
    forget.await.unwrap();
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Locked);
    // The held pass ended synced, releasing recorded no failure, and sync
    // isn't running.
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    assert_eq!(RetryEffect::follow(&f.database).latest().await, RetryEffect::NotSyncing);
    f.close().await;
}

#[tokio::test]
async fn failed_key_forgetting_keeps_the_running_connection() {
    let f = StoreFixture::synced_on_s3().await;
    f.keychain().fail_next_operation();
    assert!(f.connections.forget_store_keys().await.is_err());
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    f.assert_original_connection_uploads().await;
    f.close().await;
}

#[tokio::test]
async fn key_forgetting_performs_no_fallible_custody_reads_after_removal() {
    let f = StoreFixture::synced_on_s3().await;
    f.keychain().fail_operations_after(&[1]);
    f.connections.forget_store_keys().await.unwrap();
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Locked);
    // Releasing the connection recorded no failure.
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    f.keychain().fail_operations_after(&[]);
    f.close().await;
}

/// Store key custody whose forgetting panics, as a bug in an app's custody
/// would.
struct PanicsForgetting(std::sync::Mutex<Option<StoreKeyring>>);

impl Custody<StoreKeyring> for PanicsForgetting {
    fn unlock(&self) -> Result<Option<StoreKeyring>, KeyError> {
        Ok(self.0.lock().unwrap().clone())
    }
    fn persist(&self, keys: &StoreKeyring) -> Result<(), KeyError> {
        *self.0.lock().unwrap() = Some(keys.clone());
        Ok(())
    }
    fn forget(&self) -> Result<(), KeyError> {
        panic!("the key's entry is locked")
    }
    fn close(&self) {}
}

/// Forgetting the store keys panics in custody: the call fails with the
/// bug as `KeyError::Bug`, not as custody that is unavailable (E15).
#[tokio::test]
async fn a_panicking_key_forget_fails_with_its_bug() {
    let closed = StoreFixture::new().await.close().await;
    let keychain = Arc::new(StoreKeychain::new(closed.keychain.clone(), closed.id));
    let seeded = Custody::<StoreKeyring>::unlock(&KeyringCustody::new(keychain)).unwrap();
    let custody = Arc::new(PanicsForgetting(std::sync::Mutex::new(seeded)));
    let f = closed.key_custody(custody).open().await;
    f.setup().await.unwrap();
    let failed = f.connections.forget_store_keys().await.unwrap_err();
    let KeyError::Bug(bug) = &failed else { panic!("the call heard no bug: {failed:?}") };
    assert_eq!(bug.message, "the key's entry is locked");
    f.close().await;
}

/// Unlocking names what failed: no storage before any setup, and custody
/// that fails while unlocking; once custody answers, unlocking opens the
/// keys (E5).
#[tokio::test]
async fn unlocking_names_what_failed() {
    let f = StoreFixture::new().await;
    assert!(matches!(f.connections.unlock().await, Err(StoreKeyUnlockError::NoStorage)));
    f.setup().await.unwrap();
    f.synced().await;
    f.connections.forget_store_keys().await.unwrap();
    f.keychain().fail_next_operation();
    let refused = f.connections.unlock().await;
    assert!(matches!(refused, Err(StoreKeyUnlockError::SecureStorage(_))), "{refused:?}");
    f.connections.unlock().await.unwrap();
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    f.close().await;
}

/// Member-key custody that counts how often it is unlocked.
struct CountedIdentity {
    inner: KeyringCustody<MemberIdentity>,
    unlocks: AtomicUsize,
}

impl Custody<MemberIdentity> for CountedIdentity {
    fn unlock(&self) -> Result<Option<MemberIdentity>, KeyError> {
        self.unlocks.fetch_add(1, Ordering::SeqCst);
        self.inner.unlock()
    }
    fn persist(&self, keys: &MemberIdentity) -> Result<(), KeyError> {
        self.inner.persist(keys)
    }
    fn forget(&self) -> Result<(), KeyError> {
        self.inner.forget()
    }
    fn close(&self) {
        self.inner.close()
    }
}

/// Unlocking opens the store keys with the member keys held since the store
/// opened, without unlocking their custody again, and connects without
/// syncing: a retry is answered `NotSyncing` and sends nothing until sync
/// starts (E5).
#[tokio::test]
async fn unlocking_reads_no_member_key_custody_and_starts_no_sync() {
    let closed = StoreFixture::new().await.close().await;
    let keychain = Arc::new(StoreKeychain::new(closed.keychain.clone(), closed.id));
    let identity = Arc::new(CountedIdentity {
        inner: KeyringCustody::new(keychain),
        unlocks: Default::default(),
    });
    let f = closed.identity_custody(identity.clone()).open().await;
    let opened = identity.unlocks.load(Ordering::SeqCst);
    f.setup().await.unwrap();
    f.synced().await;
    f.connections.stop().await.unwrap();
    f.connections.forget_store_keys().await.unwrap();
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Locked);

    let unlocked = f.connections.unlock().await.unwrap();
    assert_eq!(unlocked.key_state, StoreKeyState::Available);
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert_eq!(identity.unlocks.load(Ordering::SeqCst), opened);
    assert_eq!(RetryEffect::follow(&f.database).latest().await, RetryEffect::NotSyncing);
    let requests = f.storage().request_count();
    let answer = f.waits.retry_requested().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::NotSyncing), "{answer:?}");
    assert_eq!(f.storage().request_count(), requests, "no pass runs until sync starts");

    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    f.synced_since(f.now()).await;
    f.close().await;
}

/// The store key state is read from the session alone: it reads no custody,
/// so a custody failure armed before it is still there for the next call that
/// reads custody (E5).
#[tokio::test]
async fn the_store_key_state_reads_no_custody() {
    let f = StoreFixture::synced_on_s3().await;
    f.keychain().fail_next_operation();
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert!(f.connections.forget_store_keys().await.is_err());
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    f.close().await;
}

/// An app may await a storage call on a thread with a narrow stack (a
/// bridge host's is 512 KiB). The call's own future must stay small whatever
/// the work it runs holds: a debug build copies it across the caller's stack
/// as it spawns it, unless the call boxes the work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_storage_call_keeps_its_work_off_a_narrow_callers_stack() {
    let f = StoreFixture::new().await;
    let storage = f.connections.clone();
    let runtime = tokio::runtime::Handle::current();
    std::thread::Builder::new()
        .name("narrow host".into())
        .stack_size(512 * 1024)
        .spawn(move || {
            runtime
                .block_on(storage.call(|_owner| async move {
                    let held = [7u8; 1 << 20];
                    tokio::task::yield_now().await;
                    Ok::<usize, SyncError>(std::hint::black_box(held).len())
                }))
                .unwrap()
        })
        .unwrap()
        .join()
        .expect("the call runs within a 512 KiB caller stack");
    f.close().await;
}

/// A sign-in holds the call lock while the provider's page is presented; a
/// dropped one commits nothing and leaves the lock free for the next call
/// (§20.2).
#[tokio::test]
async fn a_dropped_sign_in_leaves_the_call_lock_free() {
    let sign_in = SignIn::new().await;
    let f = StoreFixture::new().await.close().await.sign_in(&sign_in).open().await;
    let (reached, presenting) = tokio::sync::oneshot::channel();
    *sign_in.presenter.held.lock().await = Some(reached);
    let mut signing_in =
        Box::pin(f.connections.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)));
    tokio::select! {
        biased;
        _ = &mut signing_in => panic!("sign-in finished while its page was held"),
        reached = presenting => reached.unwrap(),
    }
    drop(signing_in);
    within(f.connections.storage_config()).await.expect("the call lock is free").unwrap();
    assert!(f.store_keychain().storage_credentials().unwrap().is_none());
    f.close().await;
}
