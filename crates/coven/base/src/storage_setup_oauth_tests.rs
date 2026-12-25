//! Setup with a signed-in account and on iCloud: the account and folder a
//! Dropbox or OneDrive store records, what a refused or failed setup leaves,
//! and which locations hold one store (§10.1, §20.2, §20.3).

use super::*;
use crate::storage::{SetupHook, SetupStop};
use crate::test_support::{fixture_clock, labelled, recorded, ClosedStore, StoreFixture};
use coven_database::test_utils::LiveSql;
use coven_database::{DbError, OperationRejection, StorageSetupOutcome};
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::id_source::SequentialIds;
use coven_storage::providers::StorageFolder;
use coven_storage::providers::{
    DropboxName, DropboxShare, DropboxShareJob, DropboxSharedFolder, ProviderConnector,
};
use coven_storage::test_utils::{Faults, MemoryStorage, ProviderApiFake as Fake, Reply, SignIn};
use coven_storage::{DropboxAccess, DropboxLocation};
use coven_sync::RetryOutcome;
use serde_json::{json, Value};

/// A connector whose account and folder calls reach a fake provider API, and
/// whose storage is in memory.
struct FolderConnector {
    native: ProviderConnector,
    storage: Arc<MemoryStorage>,
    /// Another account's storage, which the sign-in with this access token
    /// reaches.
    other: std::sync::OnceLock<(&'static str, Arc<MemoryStorage>)>,
}

#[async_trait::async_trait]
impl StorageConnector for FolderConnector {
    async fn account_label(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<String, StorageError> {
        self.native.account_label(auth, cooldown).await
    }
    async fn onedrive_root(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        self.native.onedrive_root(auth, cooldown).await
    }
    async fn onedrive_folders(
        &self,
        parent: &StorageConfig,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<Vec<StorageFolder>, StorageError> {
        self.native.onedrive_folders(parent, auth, cooldown).await
    }
    async fn create_onedrive_folder(
        &self,
        parent: &StorageConfig,
        name: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        self.native.create_onedrive_folder(parent, name, auth, cooldown).await
    }
    async fn dropbox_shared_folders(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<Vec<StorageFolder>, StorageError> {
        self.native.dropbox_shared_folders(auth, cooldown).await
    }
    async fn signed_in_account(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<coven_storage::ProviderAccount, StorageError> {
        self.native.signed_in_account(auth, cooldown).await
    }
    async fn dropbox_name(
        &self,
        name: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<DropboxName, StorageError> {
        self.native.dropbox_name(name, auth, cooldown).await
    }
    async fn share_dropbox_folder(
        &self,
        name: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<DropboxShare, StorageError> {
        self.native.share_dropbox_folder(name, auth, cooldown).await
    }
    async fn follow_dropbox_share(
        &self,
        job: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<DropboxShareJob, StorageError> {
        self.native.follow_dropbox_share(job, auth, cooldown).await
    }
    async fn untouched_dropbox_folder(
        &self,
        name: &str,
        shared_folder_id: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<Option<DropboxSharedFolder>, StorageError> {
        self.native.untouched_dropbox_folder(name, shared_folder_id, auth, cooldown).await
    }
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        let storage = match (&auth, self.other.get()) {
            (ProviderAuth::OAuth { tokens, .. }, Some((token, other)))
                if tokens.access_token.as_str() == *token =>
            {
                other
            }
            _ => &self.storage,
        };
        storage.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        self.storage.check_new_store(config, auth, store, waits).await
    }
}

/// A store that signs in through the app's clients, whose account and folder
/// calls a fake provider API answers.
struct OAuthStore {
    f: StoreFixture,
    sign_in: SignIn,
    fake: Fake,
    storage: Arc<MemoryStorage>,
    connector: Arc<FolderConnector>,
}

impl OAuthStore {
    async fn new(location: StorageConfig) -> Self {
        let clock: Arc<FixedClock> = fixture_clock();
        let sign_in = SignIn::new().await;
        let fake = Fake::new().await;
        let storage = Arc::new(
            MemoryStorage::builder().location(location).clock(clock.clone()).build().unwrap(),
        );
        let native = ProviderConnector::new(clock.clone(), Arc::new(SequentialIds::new()))
            .with_folder_api(fake.url.clone());
        let other = std::sync::OnceLock::new();
        let connector = Arc::new(FolderConnector { native, storage: storage.clone(), other });
        let closed = ClosedStore::new(storage.clone(), clock).await;
        let f = closed.connector(connector.clone()).sign_in(&sign_in).open().await;
        Self { f, sign_in, fake, storage, connector }
    }

    /// What setup reads: the account from the fake provider, then, once
    /// connected, the folder, which the memory provider names `folder`.
    async fn expect_labels(
        &self,
        location: &StorageConfig,
        account: &str,
        folder: &str,
        token: usize,
    ) {
        self.fake.expect(account_reply(location.provider(), account, token));
        self.storage.rename_folder(folder).await;
    }

    async fn setup(&self, location: StorageConfig) -> Result<StorageSetup, StorageSetupError> {
        setup_oauth(&self.f, location).await
    }

    fn no_credentials(&self) {
        assert!(self.f.store_keychain().storage_credentials().unwrap().is_none());
    }
}

async fn setup_oauth(
    f: &StoreFixture,
    location: StorageConfig,
) -> Result<StorageSetup, StorageSetupError> {
    f.connections.setup_oauth(location, tokio::sync::watch::channel(None).0).await
}

/// `closed`, opened to reach its storage's provider with the app's clients to
/// sign in with.
async fn on_provider(closed: ClosedStore, sign_in: &SignIn) -> StoreFixture {
    let storage = closed.storage.clone();
    closed.connector(storage).sign_in(sign_in).open().await
}

/// A store on its own device, signed in to `storage`'s provider.
async fn signed_in(storage: &Arc<MemoryStorage>) -> (StoreFixture, SignIn) {
    sign_in_to(ClosedStore::new(storage.clone(), fixture_clock()).await).await
}

/// Another store than `signed_in`'s, on its own device, signed in to
/// `storage`'s provider.
async fn another_signed_in(storage: &Arc<MemoryStorage>) -> (StoreFixture, SignIn) {
    sign_in_to(ClosedStore::another(storage.clone()).await).await
}

async fn sign_in_to(closed: ClosedStore) -> (StoreFixture, SignIn) {
    let storage = closed.storage.clone();
    let sign_in = SignIn::new().await;
    let f = on_provider(closed, &sign_in).await;
    f.connections.authenticate(storage.config().oauth_access().unwrap()).await.unwrap();
    (f, sign_in)
}

/// The tokens custody holds for the store's connection.
fn kept_token(f: &StoreFixture) -> String {
    let bytes = f.store_keychain().storage_credentials().unwrap().unwrap();
    let StorageCredentials::OAuth(tokens) = StorageCredentials::decode(bytes.as_bytes()).unwrap()
    else {
        panic!("OAuth credentials");
    };
    tokens.access_token.as_str().to_owned()
}

/// The location the saved restore code carries, if the person has one saved.
fn saved_location(f: &StoreFixture) -> Option<StorageConfig> {
    f.person_entries()
        .restore_code()
        .unwrap()
        .map(|bytes| coven_sync::read_saved_code(f.id(), bytes.as_bytes()).unwrap().1)
}

fn drive(folder: &str) -> StorageConfig {
    StorageConfig::OneDrive {
        account_label: None,
        drive_id: "drive".into(),
        folder_id: folder.into(),
        folder_label: None,
    }
}

fn dropbox(namespace: &str) -> StorageConfig {
    StorageConfig::Dropbox {
        account_label: None,
        location: DropboxLocation::SharedFolder { namespace_id: namespace.into() },
        folder_label: None,
    }
}

fn app_folder() -> StorageConfig {
    StorageConfig::Dropbox {
        account_label: None,
        location: DropboxLocation::AppFolder,
        folder_label: None,
    }
}

fn failure(error: StorageSetupError) -> StorageError {
    match error {
        StorageSetupError::Storage(error) => error,
        other => panic!("storage failure expected: {other:?}"),
    }
}

fn account_reply(provider: CloudProvider, label: &str, token: usize) -> Reply {
    match provider {
        CloudProvider::Dropbox => Reply::new(
            "POST",
            "/users/get_current_account",
            Some(Value::Null),
            json!({"email":label}),
        ),
        CloudProvider::OneDrive => Reply::new(
            "GET",
            "/me?%24select=mail%2CuserPrincipalName",
            None,
            json!({"mail":label,"userPrincipalName":"principal@example.com"}),
        ),
        _ => panic!("OAuth provider"),
    }
    .token(token)
}

#[tokio::test]
async fn dropbox_namespaces_follow_cursors_and_refresh_in_the_same_sign_in_used_by_setup() {
    let store = OAuthStore::new(dropbox("123")).await;
    let f = &store.f;
    f.connections.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await.unwrap();
    store.fake.expect(
        Reply::new(
            "POST",
            "/sharing/list_folders",
            Some(json!({})),
            json!({"error": {".tag":"expired_access_token"}}),
        )
        .status(401),
    );
    store.fake.expect(
        Reply::new(
            "POST",
            "/sharing/list_folders",
            Some(json!({})),
            json!({
                "entries":[{"name":"Household","shared_folder_id":"123"}], "cursor":"next"
            }),
        )
        .token(1),
    );
    store.fake.expect(
        Reply::new(
            "POST",
            "/sharing/list_folders/continue",
            Some(json!({"cursor":"next"})),
            json!({
                "entries":[{"name":"Garden","shared_folder_id":"456"}]
            }),
        )
        .token(1),
    );
    let folders = f.connections.dropbox_shared_folders().await.unwrap();
    assert_eq!(
        folders,
        vec![
            StorageFolder { name: "Household".into(), storage: dropbox("123") },
            StorageFolder { name: "Garden".into(), storage: dropbox("456") }
        ]
    );
    assert_eq!(store.sign_in.request_count(), 2);
    store.no_credentials();
    assert_eq!(f.connections.storage_config().await.unwrap(), None);
    store.expect_labels(&dropbox("123"), "ana@example.com", "Household", 1).await;
    let setup = store.setup(folders[0].storage.clone()).await.unwrap();
    let recorded = recorded(dropbox("123"), "ana@example.com", "Household");
    assert_eq!(setup.connection.storage, recorded);
    assert_eq!(f.connections.storage_config().await.unwrap(), Some(recorded));
    assert_eq!(kept_token(f), "access-1");
    store.fake.consumed();
    store.f.close().await;
}

async fn setup_records_the_account_and_folder(location: StorageConfig) {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    let access = location.oauth_access().unwrap();
    let mut previous_code = None;
    // Renamed in Dropbox or OneDrive between the two, the folder's
    // name follows the second setup.
    let rounds = [("ana@example.com", "Household"), ("ana@work.example", "Family")];
    for (token, (label, folder)) in rounds.into_iter().enumerate() {
        f.connections.authenticate(access).await.unwrap();
        store.expect_labels(&location, label, folder, token).await;
        // Labels the app passes are never recorded.
        let passed = match &location {
            StorageConfig::Dropbox { location: DropboxLocation::AppFolder, .. } => {
                labelled(location.clone(), "untrusted@example.com")
            }
            _ => recorded(location.clone(), "untrusted@example.com", "Untrusted"),
        };
        let setup = store.setup(passed).await.unwrap();
        let recorded = recorded(location.clone(), label, folder);
        assert_eq!(setup.connection.storage, recorded);
        assert_eq!(f.connections.storage_config().await.unwrap(), Some(recorded));
        // A code carries the account label and no folder label.
        let expected = labelled(location.clone(), label);
        let code = f.codes.restore_code().await.unwrap();
        let decoded = coven_sync::read_restore_code(&code).unwrap();
        assert_eq!(
            coven_storage::RestoreStorage::decode(decoded.storage.as_bytes()).unwrap().location,
            expected
        );
        assert_eq!(saved_location(f), Some(expected));
        // Display metadata cannot replace the account used for membership.
        let state = f.database.store_state().await.unwrap();
        assert_eq!(
            state.members[&decoded.member].access,
            Some(coven_format::MemberAccess::ProviderAccount("owner@example.test".into()))
        );
        if let Some(previous) = previous_code {
            assert_ne!(code, previous);
        }
        previous_code = Some(code);
    }
    // A different folder remains a location change, regardless of its label.
    let elsewhere = match &location {
        StorageConfig::Dropbox { .. } => dropbox("other"),
        StorageConfig::OneDrive { .. } => drive("other"),
        _ => unreachable!(),
    };
    assert!(matches!(
        store.setup(elsewhere).await,
        Err(StorageSetupError::LocationChangeUnsupported)
    ));
    store.fake.consumed();
    let directory = f.directory.clone();
    let _closed = store.f.close().await;
    assert_eq!(
        coven_storage::recorded_config(&directory).unwrap(),
        Some(recorded(location, "ana@work.example", "Family"))
    );
}

coven_foundation::test_cases! {
    tokio::test;
    setup_records_the_account_and_folder;
    setup_on_dropbox_records_the_account_and_folder_and_signing_in_again_refreshes_only_the_labels(
        dropbox("123")
    );
    setup_on_a_dropbox_app_folder_records_the_account_and_folder_and_signing_in_again_refreshes_only_the_labels(
        app_folder()
    );
    setup_on_onedrive_records_the_account_and_folder_and_signing_in_again_refreshes_only_the_labels(
        drive("household")
    );
}

async fn an_account_lookup_failure_changes_nothing(location: StorageConfig) {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    let access = location.oauth_access().unwrap();
    f.connections.authenticate(access).await.unwrap();
    store.expect_labels(&location, "ana@example.com", "Household", 0).await;
    store.setup(location.clone()).await.unwrap();
    let code = f.codes.restore_code().await.unwrap();
    let credentials = f.store_keychain().storage_credentials().unwrap().unwrap();
    let saved = saved_location(f);
    f.connections.authenticate(access).await.unwrap();
    let committed = f.connections.storage_config().await.unwrap();
    store.fake.expect(account_reply(location.provider(), "ignored", 1).status(503));
    assert_eq!(
        failure(store.setup(location.clone()).await.unwrap_err()).failure(),
        StorageFailure::Network
    );
    assert_eq!(f.connections.storage_config().await.unwrap(), committed);
    assert_eq!(f.codes.restore_code().await.unwrap(), code);
    assert_eq!(saved_location(f), saved);
    assert_eq!(
        f.store_keychain().storage_credentials().unwrap().unwrap().as_bytes(),
        credentials.as_bytes()
    );
    store.expect_labels(&location, "ana@work.example", "Family", 1).await;
    store.setup(location).await.unwrap();
    store.fake.consumed();
    store.f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_account_lookup_failure_changes_nothing;
    a_dropbox_account_lookup_failure_retains_committed_location_credentials_and_code(
        dropbox("123")
    );
    a_onedrive_account_lookup_failure_retains_committed_location_credentials_and_code(
        drive("household")
    );
}

async fn a_malformed_account_fails_setup(location: StorageConfig, value: Value) {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    f.connections.authenticate(location.oauth_access().unwrap()).await.unwrap();
    let mut reply = account_reply(location.provider(), "ignored", 0);
    reply.value = value;
    store.fake.expect(reply);
    assert_eq!(
        failure(store.setup(location).await.unwrap_err()).failure(),
        StorageFailure::Protocol
    );
    assert_eq!(f.connections.storage_config().await.unwrap(), None);
    assert_eq!(saved_location(f), None);
    store.no_credentials();
    store.fake.consumed();
    store.f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_malformed_account_fails_setup;
    a_dropbox_account_without_an_email_fails_before_setup_publishes_anything(
        dropbox("123"),
        json!({})
    );
    a_dropbox_account_with_an_empty_email_fails_before_setup_publishes_anything(
        dropbox("123"),
        json!({"email":""})
    );
    a_onedrive_account_whose_mail_is_a_number_fails_before_setup_publishes_anything(
        drive("household"),
        json!({"mail":42,"userPrincipalName":"ana@example.com"})
    );
    a_onedrive_account_with_no_address_fails_before_setup_publishes_anything(
        drive("household"),
        json!({"mail":null})
    );
}

async fn a_refresh_during_account_lookup_commits_its_tokens(
    location: StorageConfig,
    reconnect: bool,
) {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    f.connections.authenticate(location.oauth_access().unwrap()).await.unwrap();
    if reconnect {
        store.expect_labels(&location, "ana@example.com", "Household", 0).await;
        store.setup(location.clone()).await.unwrap();
    }
    store.fake.expect(account_reply(location.provider(), "ignored", 0).status(401));
    store.fake.expect(account_reply(location.provider(), "ana@work.example", 1));
    let setup = store.setup(location.clone()).await.unwrap();
    assert_eq!(
        setup.connection.storage,
        recorded(location.clone(), "ana@work.example", "Household")
    );
    assert_eq!(kept_token(f), "access-1");
    assert_eq!(store.sign_in.request_count(), 2);
    store.fake.consumed();
    store.f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_refresh_during_account_lookup_commits_its_tokens;
    refreshing_during_the_first_dropbox_account_lookup_commits_the_replacement_tokens(
        dropbox("123"),
        false
    );
    refreshing_during_a_later_dropbox_account_lookup_commits_the_replacement_tokens(
        dropbox("123"),
        true
    );
    refreshing_during_the_first_onedrive_account_lookup_commits_the_replacement_tokens(
        drive("household"),
        false
    );
    refreshing_during_a_later_onedrive_account_lookup_commits_the_replacement_tokens(
        drive("household"),
        true
    );
}

fn rpc(path: &str, body: Value, value: Value) -> Reply {
    Reply::new("POST", path, Some(body), value)
}

fn account(id: &str) -> Reply {
    rpc(
        "/users/get_current_account",
        Value::Null,
        json!({"account_id":id,"email":"ana@example.com"}),
    )
}

fn name_is_free() -> Reply {
    rpc(
        "/files/get_metadata",
        json!({"path":"/Household"}),
        json!({"error_summary":"path/not_found/.","error":{".tag":"path","path":{".tag":"not_found"}}}),
    )
    .status(409)
}

fn share(value: Value) -> Reply {
    rpc("/sharing/share_folder", json!({"path":"/Household","force_async":false}), value)
}

fn job_launched() -> Reply {
    share(json!({".tag":"async_job_id","async_job_id":"share"}))
}

fn check(value: Value) -> Reply {
    rpc("/sharing/check_share_job_status", json!({"async_job_id":"share"}), value)
}

/// A storage setup that commits is done with the picker: it stops the job
/// being followed, and leaves no journal and no kept sign-in.
#[tokio::test]
async fn a_committed_setup_ends_the_folders_being_made() {
    let store = OAuthStore::new(dropbox("789")).await;
    let f = &store.f;
    f.connections.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await.unwrap();
    // Offline once Dropbox runs the share as a job: the call follows it.
    for reply in [name_is_free(), account("dbid:ana"), job_launched(), check(json!({})).status(503)]
    {
        store.fake.expect(reply);
    }
    let connections = f.connections.clone();
    let creating =
        tokio::spawn(async move { connections.create_dropbox_shared_folder("Household").await });
    store.fake.drained().await;
    store.expect_labels(&dropbox("789"), "ana@example.com", "Household", 0).await;
    store.setup(dropbox("789")).await.unwrap();
    assert!(matches!(creating.await.unwrap(), Err(StorageSetupError::LocationChangeUnsupported)));
    assert!(f.store_keychain().dropbox_folder_credentials().unwrap().is_none());
    assert!(coven_sync::DropboxFolderJournal::all(&f.database).await.unwrap().is_empty());
    store.fake.consumed();
    store.f.close().await;
}

#[tokio::test]
async fn builder_sign_in_is_provider_bound_and_refreshes_when_setup_is_rejected() {
    let sign_in = SignIn::new().await;
    let storage =
        Arc::new(MemoryStorage::builder().provider(CloudProvider::Dropbox).build().unwrap());
    let closed = ClosedStore::new(storage.clone(), fixture_clock()).await;
    let f = on_provider(closed, &sign_in).await;
    f.connections.authenticate(OAuthAccess::OneDrive).await.unwrap();

    assert!(matches!(
        setup_oauth(&f, storage.config()).await,
        Err(StorageSetupError::OAuth(OAuthError::Reauthorize(CloudProvider::Dropbox)))
    ));
    f.connections.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await.unwrap();
    storage.reject_access_token("access-1").await;
    setup_oauth(&f, storage.config()).await.unwrap();
    assert_eq!(sign_in.request_count(), 3);
    assert_eq!(sign_in.presentation_count(), 2);
    // Setup commits the session's refreshed sign-in, not the rejected one.
    assert_eq!(kept_token(&f), "access-2");
    f.close().await;
}

/// A store set up in a Dropbox app folder stays there: setting it up again at
/// the shared-folder access level is refused before any request, and its
/// settings and restore code stay as they were (§20.2, §20.3).
#[tokio::test]
async fn reconnecting_a_dropbox_store_with_the_other_access_level_is_refused() {
    let storage = Arc::new(MemoryStorage::builder().location(app_folder()).build().unwrap());
    let (f, _sign_in) = signed_in(&storage).await;
    setup_oauth(&f, storage.config()).await.unwrap();
    let code = f.codes.restore_code().await.unwrap();
    let recorded = coven_storage::recorded_config(&f.directory).unwrap();
    assert!(recorded.is_some());
    // Setup starts sync; its first pass's requests come first.
    f.parked().await;
    let before = storage.request_count();
    let error = setup_oauth(&f, dropbox("other-level")).await.unwrap_err();
    assert_eq!(error.to_string(), "storage location change is unsupported");
    assert_eq!(storage.request_count(), before);
    assert_eq!(f.codes.restore_code().await.unwrap(), code);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), recorded);
    f.close().await;
}

async fn setup_icloud(
    f: &StoreFixture,
    container: &str,
) -> Result<StorageSetup, StorageSetupError> {
    f.connections.setup_cloudkit(container, tokio::sync::watch::channel(None).0).await
}

/// Ana's account holds Household on iCloud, and Household was shared with
/// her work account too. Setting up again signed in with it is refused:
/// no member would reach storage through the account that holds the store,
/// so nobody could share it or take sharing back. Setup commits nothing, and
/// her access still names the account that holds the store (§10.1, §20.9).
#[tokio::test]
async fn setup_with_an_account_other_than_the_one_holding_the_store_is_refused() {
    let clock = fixture_clock();
    let storage = Arc::new(
        MemoryStorage::builder()
            .provider(CloudProvider::CloudKit)
            .clock(clock.clone())
            .build()
            .unwrap(),
    );
    let StorageConfig::CloudKit { container, .. } = storage.config() else { unreachable!() };
    let f = ClosedStore::new(storage.clone(), clock).await.connector(storage.clone()).open().await;
    setup_icloud(&f, &container).await.unwrap();
    let own_access = async |f: &StoreFixture| {
        let members = f.database.members().await.unwrap();
        members.into_iter().find(|member| member.is_self).unwrap().access
    };
    let owner = own_access(&f).await;
    let coven_storage::AccessGrant::Granted { invitation } =
        storage.grant_access("ana@work.example").await.unwrap()
    else {
        panic!("an account grant")
    };
    let work = Arc::new(MemoryStorage::for_recipient(&storage, "ana@work.example").unwrap());
    work.join(f.id(), &invitation).await.unwrap();
    let code = f.codes.restore_code().await.unwrap();
    let f = f.close().await.connector(work).open().await;
    let result = setup_icloud(&f, &container).await;
    assert!(matches!(result, Err(StorageSetupError::StoreOwner)), "{result:?}");
    assert_eq!(f.codes.restore_code().await.unwrap(), code);
    assert_eq!(own_access(&f).await, owner);
    f.close().await;
}

/// Ana's laptop syncs Household on Dropbox, and she has signed in with her
/// work account, which Household is shared with: the next setup at `location`
/// is refused, since the account that holds the store stays on it.
async fn syncing_with_a_work_sign_in(location: &StorageConfig) -> OAuthStore {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    let access = location.oauth_access().unwrap();
    f.connections.authenticate(access).await.unwrap();
    store.expect_labels(location, "ana@example.com", "Household", 0).await;
    store.setup(location.clone()).await.unwrap();
    f.synced().await;
    let coven_storage::AccessGrant::Granted { invitation } =
        store.storage.grant_access("ana@work.example").await.unwrap()
    else {
        panic!("an account grant")
    };
    let work = Arc::new(MemoryStorage::for_recipient(&store.storage, "ana@work.example").unwrap());
    work.join(f.id(), &invitation).await.unwrap();
    assert!(store.connector.other.set(("access-1", work)).is_ok());
    f.connections.authenticate(access).await.unwrap();
    store.expect_labels(location, "ana@work.example", "Household", 1).await;
    store
}

/// The refusal reaches the setup call, and the laptop goes on syncing with
/// Ana's earlier sign-in.
#[tokio::test]
async fn a_refused_reconnect_leaves_the_earlier_sign_in_syncing() {
    let location = dropbox("123");
    let store = syncing_with_a_work_sign_in(&location).await;
    let f = &store.f;

    let refused = store.setup(location.clone()).await;

    assert!(matches!(refused, Err(StorageSetupError::StoreOwner)), "{refused:?}");
    let answer = within(f.waits.retry_requested().await.unwrap()).await;
    assert!(matches!(answer, Some(RetryOutcome::Synced { .. })), "{answer:?}");
    assert_eq!(kept_token(f), "access-0");
    store.fake.consumed();
    store.f.close().await;
}

/// The network fails as setup records the new access, past its point of no
/// return. The next connection resumes setup and is refused: setup is undone,
/// and the laptop syncs with Ana's earlier sign-in.
#[tokio::test]
async fn a_reconnect_refused_as_it_resumes_leaves_the_earlier_sign_in_syncing() {
    let location = dropbox("123");
    let store = syncing_with_a_work_sign_in(&location).await;
    let f = &store.f;
    let next = f.stored_slots().await.into_iter().max().unwrap() + 1;
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.connections.test_setup_hook(SetupHook::Pause {
        at: SetupStop::Claiming,
        entered,
        resume: resumed,
    });
    let (failed, ()) = tokio::join!(store.setup(location.clone()), async {
        reached.await.unwrap();
        let read_failures = [(f.slot_path(next), StorageFailure::Network)].into();
        store.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
        resume.send(()).unwrap();
    });
    assert!(failed.is_err(), "{failed:?}");
    f.parked().await;
    assert!(f.candidate_kept(), "setup is still finishing");
    store.storage.set_faults(Faults::none()).await;

    let answer = f.waits.retry_requested().await.unwrap().await;

    assert!(matches!(answer, RetryOutcome::Synced { .. }), "{answer:?}");
    let setups = f.setups().await;
    assert_eq!(
        setups.last().unwrap().1,
        Some(StorageSetupOutcome::Rejected(OperationRejection::StoreOwner))
    );
    assert!(!f.candidate_kept());
    assert_eq!(kept_token(f), "access-0");
    store.fake.consumed();
    store.f.close().await;
}

fn own_location_required(error: &StorageSetupError) -> bool {
    matches!(
        error,
        StorageSetupError::Storage(source)
            if source.failure() == StorageFailure::OwnLocationRequired
    )
}

/// Ana creates Household in her shared folder; Ben's Garden is then refused
/// there before setup writes anything, and Ana's reconnect reads the marker.
async fn a_second_store_is_refused_in_a_stores_folder(provider: CloudProvider) {
    let storage = Arc::new(MemoryStorage::builder().provider(provider).build().unwrap());
    let location = storage.config();
    let (household, _household_sign_in) = signed_in(&storage).await;
    setup_oauth(&household, location.clone()).await.unwrap();
    let (garden, _garden_sign_in) = another_signed_in(&storage).await;
    // Setup starts Household's sync; its first pass's requests come first.
    household.parked().await;
    let before = storage.request_count();
    let error = setup_oauth(&garden, location.clone()).await.unwrap_err();
    assert!(own_location_required(&error), "{provider:?}: {error:?}");
    assert_eq!(storage.request_count(), before, "{provider:?}");
    assert_eq!(coven_storage::recorded_config(&garden.directory).unwrap(), None);
    setup_oauth(&household, location).await.unwrap();
    household.close().await;
    garden.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_second_store_is_refused_in_a_stores_folder;
    a_store_is_created_only_in_a_dropbox_folder_of_its_own(CloudProvider::Dropbox);
    a_store_is_created_only_in_a_onedrive_folder_of_its_own(CloudProvider::OneDrive);
}

async fn reconnect_refuses_another_stores_marker(provider: CloudProvider) {
    let storage = Arc::new(MemoryStorage::builder().provider(provider).build().unwrap());
    let location = storage.config();
    let (f, _sign_in) = signed_in(&storage).await;
    setup_oauth(&f, location.clone()).await.unwrap();
    let other = StoreId(uuid::Uuid::from_bytes([0x20; 16]));
    storage.plant_location_marker(Some(other.to_string().into_bytes())).await;
    let error = setup_oauth(&f, location.clone()).await.unwrap_err();
    assert!(own_location_required(&error), "{provider:?}: {error:?}");
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    reconnect_refuses_another_stores_marker;
    reconnect_refuses_a_dropbox_folder_marker_naming_another_store(CloudProvider::Dropbox);
    reconnect_refuses_a_onedrive_folder_marker_naming_another_store(CloudProvider::OneDrive);
}

/// Ana keeps Household and Recipes, neither shared, in her Dropbox App folder.
#[tokio::test]
async fn the_app_folder_holds_several_stores() {
    let location = app_folder();
    let storage = Arc::new(MemoryStorage::builder().location(location.clone()).build().unwrap());
    let (household, _household_sign_in) = signed_in(&storage).await;
    let (recipes, _recipes_sign_in) = another_signed_in(&storage).await;
    setup_oauth(&household, location.clone()).await.unwrap();
    setup_oauth(&recipes, location.clone()).await.unwrap();
    setup_oauth(&household, location).await.unwrap();
    household.close().await;
    recipes.close().await;
}

/// Ben renames Household's folder to Family in Dropbox while Ana's laptop is
/// closed. Her laptop reads the folder's name each time it connects, so the
/// next launch shows Family (§20.2), and her app's live query of the
/// location hears the new name as the connection records it (E4).
async fn a_connection_reads_the_folders_name_again(location: StorageConfig) {
    let store = OAuthStore::new(location.clone()).await;
    let f = &store.f;
    f.connections.authenticate(location.oauth_access().unwrap()).await.unwrap();
    store.expect_labels(&location, "ana@example.com", "Household", 0).await;
    store.setup(location.clone()).await.unwrap();
    store.fake.consumed();
    let OAuthStore { f, storage, fake: _fake, sign_in: _sign_in, connector: _connector } = store;
    let closed = f.close().await;
    storage.rename_folder("Family").await;
    let f = closed.open().await;
    let mut shown = f.database.subscribe::<_, DbError>(
        LiveSql::of("SELECT location FROM coven_sync_status", |r| r.get(0)).one(),
    );
    let before = recorded(location.clone(), "ana@example.com", "Household");
    assert_eq!(f.connections.storage_config().await.unwrap(), Some(before.clone()));
    let first: Option<StorageConfig> =
        shown.next_inline().await.expect("the live query answers").unwrap();
    assert_eq!(first, Some(before.clone()));
    f.connections.unlock().await.unwrap();
    let after = recorded(location, "ana@example.com", "Family");
    assert_eq!(f.connections.storage_config().await.unwrap(), Some(after.clone()));
    // Connecting writes other columns of the row too, which may run the
    // query again before the new label.
    let mut renamed = shown.next_inline().await.expect("the live query answers").unwrap();
    while renamed == Some(before.clone()) {
        renamed = shown.next_inline().await.expect("the live query answers").unwrap();
    }
    assert_eq!(renamed, Some(after.clone()));
    let directory = f.directory.clone();
    let _closed = f.close().await;
    assert_eq!(coven_storage::recorded_config(&directory).unwrap(), Some(after));
}

coven_foundation::test_cases! {
    tokio::test;
    a_connection_reads_the_folders_name_again;
    each_dropbox_connection_reads_the_folders_name_again(dropbox("123"));
    each_onedrive_connection_reads_the_folders_name_again(drive("household"));
}
