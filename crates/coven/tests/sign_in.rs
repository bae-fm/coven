//! Signing in for a store's storage: what setup commits of it, and what a
//! refused or cancelled sign-in leaves (§20.2, E10).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_crypto::custody::{Keychain, PersonEntries, StoreKeychain};
use coven_foundation::clock::FixedClock;
use coven_storage::StorageFailure;
use coven_storage::{test_utils::MemoryStorage, Storage, StorageCredentials};
use std::sync::{atomic::Ordering, Arc};

fn builder(
    app: &Coven,
    clock: ClockRef,
    storage: Arc<MemoryStorage>,
    sign_in: &SignIn,
) -> CovenBuilder {
    app.builder()
        .synced_tables(Vec::new())
        .migrations(Vec::new())
        .clock(clock)
        .oauth_clients(sign_in.clients())
        .oauth_presenter(sign_in.presenter.clone())
        .storage_connector(storage)
}

#[tokio::test]
async fn handle_sign_in_setup_refresh_and_reopen_keep_tokens_in_coven() {
    let root = tempfile::tempdir().unwrap();
    let keychain = Keychain::in_memory("oauth-custody").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let clock = Arc::new(FixedClock::new(std::time::SystemTime::UNIX_EPOCH));
    let sign_in = SignIn::new().await;
    let storage = Arc::new(
        MemoryStorage::builder()
            .provider(coven_storage::CloudProvider::Dropbox)
            .clock(clock.clone())
            .build()
            .unwrap(),
    );
    let handle = builder(&app, clock.clone(), storage.clone(), &sign_in)
        .create_store("Account", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let directory = app.store_dir(&handle.store_id());
    let scoped = StoreKeychain::new(keychain.clone(), directory.id());
    let person = PersonEntries::new(keychain.clone(), directory.id());

    assert!(matches!(
        handle.setup_oauth_storage(storage.config(), |_| {}).await,
        Err(StorageSetupError::OAuth(OAuthError::Reauthorize(CloudProvider::Dropbox)))
    ));
    assert_eq!(sign_in.presenter.calls.load(Ordering::SeqCst), 0);
    handle
        .authenticate(coven_storage::OAuthAccess::Dropbox(
            coven_storage::DropboxAccess::FullDropbox,
        ))
        .await
        .unwrap();
    assert!(scoped.storage_credentials().unwrap().is_none());
    // A failed or cancelled replacement preserves the prior successful sign-in.
    sign_in.presenter.cancel.store(true, Ordering::SeqCst);
    assert!(matches!(
        handle
            .authenticate(coven_storage::OAuthAccess::Dropbox(
                coven_storage::DropboxAccess::FullDropbox
            ))
            .await,
        Err(StorageSetupError::OAuth(OAuthError::Cancelled))
    ));
    sign_in.presenter.cancel.store(false, Ordering::SeqCst);
    storage.set_online(false);
    assert!(handle.setup_oauth_storage(storage.config(), |_| {}).await.is_err());
    assert!(scoped.storage_credentials().unwrap().is_none());
    storage.set_online(true);
    handle.setup_oauth_storage(storage.config(), |_| {}).await.unwrap();
    let bytes = scoped.storage_credentials().unwrap().unwrap();
    let StorageCredentials::OAuth(tokens) = StorageCredentials::decode(bytes.as_bytes()).unwrap()
    else {
        panic!("OAuth credentials")
    };
    assert_eq!(tokens.access_token.as_str(), "access-0");
    let code = handle.restore_code().await.unwrap();
    let decoded = coven_sync::read_restore_code(&code).unwrap();
    assert!(matches!(
        coven_storage::RestoreStorage::decode(decoded.storage.as_bytes()).unwrap().location,
        StorageConfig::Dropbox { .. }
    ));
    assert!(matches!(
        handle.use_access_key("s3-id".into(), SecretText::new("s3-secret".into()), &uncancelled()).await,
        Err(UseAccessKeyError::Sync(SyncError::Storage(error)))
            if error.failure() == StorageFailure::InvalidConfiguration
    ));
    handle.close().await.unwrap();
    person.delete_restore_code().unwrap();
    let held_s3_key = SecretBytes::new(b"separately held key".to_vec());
    person.set_s3_credentials(&held_s3_key).unwrap();
    // A clock set a year ahead does not expire the token; the provider's
    // rejection does, and the next request refreshes it once.
    clock.set(clock.now() + std::time::Duration::from_secs(365 * 24 * 3600));
    let handle = builder(&app, clock.clone(), storage.clone(), &sign_in)
        .open(directory.id(), |_| ())
        .await
        .unwrap();
    handle.unlock_store_key().await.unwrap();
    assert_eq!(sign_in.request_count(), 1, "a token is used until rejected");
    storage.reject_access_token("access-0").await;
    handle.unlock_store_key().await.unwrap();
    let StorageCredentials::OAuth(tokens) =
        StorageCredentials::decode(scoped.storage_credentials().unwrap().unwrap().as_bytes())
            .unwrap()
    else {
        panic!("OAuth credentials")
    };
    assert_eq!(tokens.access_token.as_str(), "access-1");
    assert!(person.restore_code().unwrap().is_none());
    assert_eq!(person.s3_credentials().unwrap().unwrap().as_bytes(), held_s3_key.as_bytes());
    assert_eq!(
        handle.restore_code().await.unwrap(),
        code,
        "refresh does not change the restore code"
    );
    assert_eq!(sign_in.request_count(), 2);
    assert_eq!(sign_in.presenter.calls.load(Ordering::SeqCst), 2);
    handle.close().await.unwrap();
    // The device's tokens are gone, as when the person deletes the keychain
    // entry: connecting the recorded location again needs a new sign-in.
    scoped.delete_storage_credentials().unwrap();
    let handle =
        builder(&app, clock, storage.clone(), &sign_in).open(directory.id(), |_| ()).await.unwrap();
    assert!(matches!(
        handle.setup_oauth_storage(storage.config(), |_| {}).await,
        Err(StorageSetupError::OAuth(OAuthError::Reauthorize(CloudProvider::Dropbox)))
    ));
    handle.close().await.unwrap();
    assert!(matches!(
        handle
            .authenticate(coven_storage::OAuthAccess::Dropbox(
                coven_storage::DropboxAccess::FullDropbox
            ))
            .await,
        Err(StorageSetupError::SecureStorage(KeyError::StoreClosed))
    ));
}

mod provider_access_tests {
    use super::*;

    struct TrackedStore {
        _root: tempfile::TempDir,
        app: Coven,
        directory: StoreDir,
        keychain: Arc<Keychain>,
        clock: ClockRef,
        sign_in: SignIn,
        storage: Arc<MemoryStorage>,
    }
    impl TrackedStore {
        async fn new(location: StorageConfig) -> Self {
            let root = tempfile::tempdir().unwrap();
            let keychain = Keychain::in_memory("provider-access").unwrap();
            let app = Coven::with_keychain(root.path().into(), keychain.clone());
            let clock: ClockRef = Arc::new(FixedClock::new(std::time::UNIX_EPOCH));
            let sign_in = SignIn::new().await;
            let storage = Arc::new(
                MemoryStorage::builder().location(location).clock(clock.clone()).build().unwrap(),
            );
            let handle = builder(&app, clock.clone(), storage.clone(), &sign_in)
                .create_store(
                    "Account",
                    "Test device",
                    "Ana",
                    |_| "Private".into(),
                    &[],
                    |_, _| Ok(()),
                )
                .await
                .unwrap();
            let directory = app.store_dir(&handle.store_id());
            handle.close().await.unwrap();
            Self { _root: root, app, directory, keychain, clock, sign_in, storage }
        }
        fn builder(&self) -> CovenBuilder {
            builder(&self.app, self.clock.clone(), self.storage.clone(), &self.sign_in)
        }
        async fn setup(&self, builder: CovenBuilder) -> CovenHandle {
            let handle = builder.open(self.directory.id(), |_| ()).await.unwrap();

            handle.authenticate(self.storage.config().oauth_access().unwrap()).await.unwrap();
            handle.setup_oauth_storage(self.storage.config(), |_| {}).await.unwrap();
            handle
        }
        fn credentials(&self) -> SecretBytes {
            StoreKeychain::new(self.keychain.clone(), self.directory.id())
                .storage_credentials()
                .unwrap()
                .unwrap()
        }
    }
    fn member() -> InviteAccess {
        InviteAccess::ProviderAccount { email: "member@example.test".into() }
    }
    #[tokio::test]
    async fn app_folder_invites_fail_before_provider_requests() {
        let fixture = TrackedStore::new(StorageConfig::Dropbox {
            account_label: None,
            location: DropboxLocation::AppFolder,
            folder_label: None,
        })
        .await;
        let handle = fixture.setup(fixture.builder()).await;
        // Setup starts sync; its first pass's requests come first.
        handle.test_parked().await;
        let before = fixture.storage.request_count();
        let credentials = fixture.credentials();
        assert!(
            matches!(handle.create_invite(MemberRole::Member, member(), coven::InviteLifetime::SevenDays, "Ana".into()).await, Err(SyncError::Storage(error)) if error.failure() == StorageFailure::DropboxAppFolderNotShareable)
        );
        assert_eq!(fixture.storage.request_count(), before);
        assert_eq!(fixture.sign_in.presentation_count(), 1);
        assert_eq!(fixture.credentials().as_bytes(), credentials.as_bytes());
        handle.close().await.unwrap();
    }
}
