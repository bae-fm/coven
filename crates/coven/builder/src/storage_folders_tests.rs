use crate::tests::authentication::SignIn;
use crate::*;
use coven_foundation::clock::FixedClock;
use coven_foundation::id_source::SequentialIds;
use coven_storage::ProviderAuth;
use coven_storage::PublicationGate;
use coven_storage::StorageConnection;
use coven_storage::StorageCredentials;
use coven_storage::StorageFailure;
use coven_storage::{
    providers::{ProviderConnector, StorageConnector},
    test_utils::MemoryStorage,
};
use serde_json::{json, Value};
use std::sync::Arc;

use coven_storage::test_utils::{ProviderApiFake as Fake, Reply};

struct Connector {
    native: ProviderConnector,
    storage: Arc<MemoryStorage>,
}
#[async_trait::async_trait]
impl StorageConnector for Connector {
    async fn account_label(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<String, StorageError> {
        self.native.account_label(auth, cooldown).await
    }
    /// Read the signed-in OneDrive root.
    async fn onedrive_root(
        &self,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        self.native.onedrive_root(auth, cooldown).await
    }
    /// Read all immediate OneDrive child folders.
    async fn onedrive_folders(
        &self,
        parent: &StorageConfig,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<Vec<StorageFolder>, StorageError> {
        self.native.onedrive_folders(parent, auth, cooldown).await
    }
    /// Create a OneDrive folder without renaming or replacing an occupied name.
    async fn create_onedrive_folder(
        &self,
        parent: &StorageConfig,
        name: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        self.native.create_onedrive_folder(parent, name, auth, cooldown).await
    }
    /// Read all shared Dropbox namespaces.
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
    ) -> Result<coven_storage::providers::DropboxName, StorageError> {
        self.native.dropbox_name(name, auth, cooldown).await
    }
    async fn share_dropbox_folder(
        &self,
        name: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<coven_storage::providers::DropboxShare, StorageError> {
        self.native.share_dropbox_folder(name, auth, cooldown).await
    }
    async fn follow_dropbox_share(
        &self,
        job: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<coven_storage::providers::DropboxShareJob, StorageError> {
        self.native.follow_dropbox_share(job, auth, cooldown).await
    }
    async fn untouched_dropbox_folder(
        &self,
        name: &str,
        shared_folder_id: &str,
        auth: ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<Option<coven_storage::providers::DropboxSharedFolder>, StorageError> {
        self.native.untouched_dropbox_folder(name, shared_folder_id, auth, cooldown).await
    }
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: coven_foundation::id_source::DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.storage.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &coven_storage::SetupWaits,
    ) -> Result<(), StorageError> {
        self.storage.check_new_store(config, auth, store, waits).await
    }
}
struct Fixture {
    _root: tempfile::TempDir,
    app: Coven,
    handle: CovenHandle,
    sign_in: SignIn,
    fake: Fake,
    storage: Arc<MemoryStorage>,
    connector: Arc<Connector>,
    clock: Arc<FixedClock>,
}
impl Fixture {
    async fn new(location: StorageConfig) -> Self {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let clock = Arc::new(FixedClock::new(std::time::UNIX_EPOCH));
        let sign_in = SignIn::new().await;
        let fake = Fake::new().await;
        let storage = Arc::new(
            MemoryStorage::builder().location(location).clock(clock.clone()).build().unwrap(),
        );
        let native = ProviderConnector::new(clock.clone(), Arc::new(SequentialIds::new()))
            .with_folder_api(fake.url.clone());
        let connector = Arc::new(Connector { native, storage: storage.clone() });
        let handle = sign_in
            .configure(
                app.builder()
                    .clock(clock.clone())
                    .synced_tables(vec![])
                    .migrations(vec![])
                    .storage_connector(connector.clone()),
            )
            .create_store(
                "Household",
                "Test device",
                "Ana",
                |_| "Private".into(),
                &[],
                |_, _| Ok(()),
            )
            .await
            .unwrap();
        Self { _root: root, app, handle, sign_in, fake, storage, connector, clock }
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
    /// Open the closed store again, as the app does at its next launch.
    async fn reopen(&self) -> CovenHandle {
        self.sign_in
            .configure(
                self.app
                    .builder()
                    .clock(self.clock.clone())
                    .synced_tables(vec![])
                    .migrations(vec![])
                    .storage_connector(self.connector.clone()),
            )
            .open(self.handle.store_id(), |_| ())
            .await
            .unwrap()
    }
    fn no_credentials(&self) {
        assert!(self
            .app
            .store_keychain(self.handle.store_id())
            .storage_credentials()
            .unwrap()
            .is_none());
    }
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
fn failure(error: StorageSetupError) -> StorageError {
    match error {
        StorageSetupError::Storage(error) => error,
        other => panic!("storage failure expected: {other:?}"),
    }
}

#[tokio::test]
async fn dropbox_namespaces_follow_cursors_and_refresh_in_the_same_sign_in_used_by_setup() {
    let f = Fixture::new(dropbox("123")).await;
    f.handle.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await.unwrap();
    f.fake.expect(
        Reply::new(
            "POST",
            "/sharing/list_folders",
            Some(json!({})),
            json!({"error": {".tag":"expired_access_token"}}),
        )
        .status(401),
    );
    f.fake.expect(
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
    f.fake.expect(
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
    let folders = f.handle.dropbox_shared_folders().await.unwrap();
    assert_eq!(
        folders,
        vec![
            StorageFolder { name: "Household".into(), storage: dropbox("123") },
            StorageFolder { name: "Garden".into(), storage: dropbox("456") }
        ]
    );
    assert_eq!(f.sign_in.request_count(), 2);
    f.no_credentials();
    assert_eq!(f.handle.storage_config().await.unwrap(), None);
    f.expect_labels(&dropbox("123"), "ana@example.com", "Household", 1).await;
    let setup = f.handle.setup_oauth_storage(folders[0].storage.clone(), |_| {}).await.unwrap();
    let recorded = recorded(dropbox("123"), "ana@example.com", "Household");
    assert_eq!(setup.connection.storage, recorded);
    assert_eq!(f.handle.storage_config().await.unwrap(), Some(recorded));
    let bytes = f.app.store_keychain(f.handle.store_id()).storage_credentials().unwrap().unwrap();
    let StorageCredentials::OAuth(tokens) = StorageCredentials::decode(bytes.as_bytes()).unwrap()
    else {
        panic!("OAuth credentials");
    };
    assert_eq!(tokens.access_token.as_str(), "access-1");
    f.fake.consumed();
    f.handle.close().await.unwrap();
}

fn labelled(mut location: StorageConfig, label: &str) -> StorageConfig {
    match &mut location {
        StorageConfig::Dropbox { account_label, .. }
        | StorageConfig::OneDrive { account_label, .. } => *account_label = Some(label.into()),
        _ => panic!("OAuth location"),
    }
    location
}

/// Where the memory provider says the folder `location` names opens.
fn folder_address(location: &StorageConfig) -> url::Url {
    let id = match location {
        StorageConfig::Dropbox {
            location: DropboxLocation::SharedFolder { namespace_id }, ..
        } => namespace_id,
        StorageConfig::OneDrive { folder_id, .. } => folder_id,
        _ => panic!("a folder location"),
    };
    format!("https://storage.example.test/folders/{id}").parse().unwrap()
}

/// A code's `location` as a device connected to the memory provider's
/// folder keeps it: with the folder's label, where it has a folder.
pub(crate) fn with_folder_label(location: &StorageConfig) -> StorageConfig {
    match location {
        StorageConfig::Dropbox { account_label: Some(account), .. }
        | StorageConfig::OneDrive { account_label: Some(account), .. } => {
            recorded(location.clone(), account, "Household")
        }
        _ => location.clone(),
    }
}

/// `location` as setup records it, with the account and folder it read.
fn recorded(location: StorageConfig, account: &str, folder: &str) -> StorageConfig {
    let mut location = labelled(location, account);
    let label = match &location {
        StorageConfig::Dropbox { location: DropboxLocation::AppFolder, .. } => None,
        _ => Some(coven_storage::FolderLabel {
            name: folder.into(),
            web_url: folder_address(&location),
        }),
    };
    match &mut location {
        StorageConfig::Dropbox { folder_label, .. }
        | StorageConfig::OneDrive { folder_label, .. } => *folder_label = label,
        _ => panic!("an OAuth location"),
    }
    location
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
async fn setup_records_the_account_and_folder_and_signing_in_again_refreshes_only_the_labels() {
    for location in [
        dropbox("123"),
        StorageConfig::Dropbox {
            location: DropboxLocation::AppFolder,
            account_label: None,
            folder_label: None,
        },
        drive("household"),
    ] {
        let f = Fixture::new(location.clone()).await;
        let access = location.oauth_access().unwrap();
        let mut previous_code = None;
        // Renamed in Dropbox or OneDrive between the two, the folder's
        // name follows the second setup.
        let rounds = [("ana@example.com", "Household"), ("ana@work.example", "Family")];
        for (token, (label, folder)) in rounds.into_iter().enumerate() {
            f.handle.authenticate(access).await.unwrap();
            f.expect_labels(&location, label, folder, token).await;
            // Labels the app passes are never recorded.
            let passed = match &location {
                StorageConfig::Dropbox { location: DropboxLocation::AppFolder, .. } => {
                    labelled(location.clone(), "untrusted@example.com")
                }
                _ => recorded(location.clone(), "untrusted@example.com", "Untrusted"),
            };
            let setup = f.handle.setup_oauth_storage(passed, |_| {}).await.unwrap();
            let recorded = recorded(location.clone(), label, folder);
            assert_eq!(setup.connection.storage, recorded);
            assert_eq!(f.handle.storage_config().await.unwrap(), Some(recorded));
            // A code carries the account label and no folder label.
            let expected = labelled(location.clone(), label);
            let code = f.handle.restore_code().await.unwrap();
            let decoded = coven_sync::read_restore_code(&code).unwrap();
            assert_eq!(
                coven_storage::RestoreStorage::decode(decoded.storage.as_bytes()).unwrap().location,
                expected
            );
            assert_eq!(
                crate::tests::readable(f.app.saved_restore_codes().await.unwrap())[0].location,
                expected
            );
            // Display metadata cannot replace the account used for membership.
            let state = f.handle.store_state().await;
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
            f.handle.setup_oauth_storage(elsewhere, |_| {}).await,
            Err(StorageSetupError::LocationChangeUnsupported)
        ));
        f.fake.consumed();
        f.handle.close().await.unwrap();
        let directory = f.app.store_dir(&f.handle.store_id());
        assert_eq!(
            Coven::storage_config(&directory).await.unwrap(),
            Some(recorded(location, "ana@work.example", "Family"))
        );
    }
}

#[tokio::test]
async fn account_lookup_failure_retains_committed_location_credentials_and_code() {
    for location in [dropbox("123"), drive("household")] {
        let f = Fixture::new(location.clone()).await;
        let access = location.oauth_access().unwrap();
        f.handle.authenticate(access).await.unwrap();
        f.expect_labels(&location, "ana@example.com", "Household", 0).await;
        f.handle.setup_oauth_storage(location.clone(), |_| {}).await.unwrap();
        let code = f.handle.restore_code().await.unwrap();
        let keychain = f.app.store_keychain(f.handle.store_id());
        let credentials = keychain.storage_credentials().unwrap().unwrap();
        let saved = crate::tests::readable(f.app.saved_restore_codes().await.unwrap());
        f.handle.authenticate(access).await.unwrap();
        let committed = f.handle.storage_config().await.unwrap();
        f.fake.expect(account_reply(location.provider(), "ignored", 1).status(503));
        assert_eq!(
            failure(f.handle.setup_oauth_storage(location.clone(), |_| {}).await.unwrap_err())
                .failure(),
            StorageFailure::Network
        );
        assert_eq!(f.handle.storage_config().await.unwrap(), committed);
        assert_eq!(f.handle.restore_code().await.unwrap(), code);
        assert_eq!(crate::tests::readable(f.app.saved_restore_codes().await.unwrap()), saved);
        assert_eq!(
            keychain.storage_credentials().unwrap().unwrap().as_bytes(),
            credentials.as_bytes()
        );
        f.expect_labels(&location, "ana@work.example", "Family", 1).await;
        f.handle.setup_oauth_storage(location, |_| {}).await.unwrap();
        f.fake.consumed();
        f.handle.close().await.unwrap();
    }
}

#[tokio::test]
async fn onedrive_uses_the_principal_name_when_mail_is_absent() {
    for value in [
        json!({"mail":null,"userPrincipalName":"ANA@example.com"}),
        json!({"userPrincipalName":"ANA@example.com"}),
    ] {
        let f = Fixture::new(drive("household")).await;
        f.handle.authenticate(OAuthAccess::OneDrive).await.unwrap();
        let mut reply = account_reply(CloudProvider::OneDrive, "ignored", 0);
        reply.value = value;
        f.fake.expect(reply);
        let setup = f.handle.setup_oauth_storage(drive("household"), |_| {}).await.unwrap();
        assert_eq!(
            setup.connection.storage,
            recorded(drive("household"), "ana@example.com", "Household")
        );
        f.fake.consumed();
        f.handle.close().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_accounts_fail_before_setup_publishes_anything() {
    for (location, value) in [
        (dropbox("123"), json!({})),
        (dropbox("123"), json!({"email":""})),
        (drive("household"), json!({"mail":42,"userPrincipalName":"ana@example.com"})),
        (drive("household"), json!({"mail":null})),
    ] {
        let f = Fixture::new(location.clone()).await;
        f.handle.authenticate(location.oauth_access().unwrap()).await.unwrap();
        let mut reply = account_reply(location.provider(), "ignored", 0);
        reply.value = value;
        f.fake.expect(reply);
        assert_eq!(
            failure(f.handle.setup_oauth_storage(location, |_| {}).await.unwrap_err()).failure(),
            StorageFailure::Protocol
        );
        assert_eq!(f.handle.storage_config().await.unwrap(), None);
        assert!(crate::tests::readable(f.app.saved_restore_codes().await.unwrap()).is_empty());
        f.no_credentials();
        f.fake.consumed();
        f.handle.close().await.unwrap();
    }
}

#[tokio::test]
async fn refreshing_during_account_lookup_commits_the_replacement_tokens() {
    for location in [dropbox("123"), drive("household")] {
        for reconnect in [false, true] {
            let f = Fixture::new(location.clone()).await;
            f.handle.authenticate(location.oauth_access().unwrap()).await.unwrap();
            if reconnect {
                f.expect_labels(&location, "ana@example.com", "Household", 0).await;
                f.handle.setup_oauth_storage(location.clone(), |_| {}).await.unwrap();
            }
            f.fake.expect(account_reply(location.provider(), "ignored", 0).status(401));
            f.fake.expect(account_reply(location.provider(), "ana@work.example", 1));
            let setup = f.handle.setup_oauth_storage(location.clone(), |_| {}).await.unwrap();
            assert_eq!(
                setup.connection.storage,
                recorded(location.clone(), "ana@work.example", "Household")
            );
            let bytes =
                f.app.store_keychain(f.handle.store_id()).storage_credentials().unwrap().unwrap();
            let coven_storage::StorageCredentials::OAuth(tokens) =
                coven_storage::StorageCredentials::decode(bytes.as_bytes()).unwrap()
            else {
                panic!("OAuth credentials")
            };
            assert_eq!(tokens.access_token.as_str(), "access-1");
            assert_eq!(f.sign_in.request_count(), 2);
            f.fake.consumed();
            f.handle.close().await.unwrap();
        }
    }
}

/// Ben renames Household's folder to Family in Dropbox while Ana's laptop is
/// closed. Her laptop reads the folder's name each time it connects, so the
/// next launch shows Family (§20.2), and her app's live query of the
/// location hears the new name as the connection records it (E4).
#[tokio::test]
async fn each_connection_reads_the_folders_name_again() {
    for location in [dropbox("123"), drive("household")] {
        let f = Fixture::new(location.clone()).await;
        f.handle.authenticate(location.oauth_access().unwrap()).await.unwrap();
        f.expect_labels(&location, "ana@example.com", "Household", 0).await;
        f.handle.setup_oauth_storage(location.clone(), |_| {}).await.unwrap();
        f.fake.consumed();
        f.handle.close().await.unwrap();
        f.storage.rename_folder("Family").await;
        let handle = f.reopen().await;
        let mut shown: LiveQuery<Option<StorageConfig>, CovenError> = handle.subscribe(
            coven_database::test_utils::LiveSql::of(
                "SELECT location FROM coven_sync_status",
                |r| r.get(0),
            )
            .one(),
        );
        let before = recorded(location.clone(), "ana@example.com", "Household");
        assert_eq!(handle.storage_config().await.unwrap(), Some(before.clone()));
        let first = shown.next_inline().await.expect("the live query answers").unwrap();
        assert_eq!(first, Some(before.clone()));
        handle.unlock_store_key().await.unwrap();
        let after = recorded(location, "ana@example.com", "Family");
        assert_eq!(handle.storage_config().await.unwrap(), Some(after.clone()));
        // Connecting writes other columns of the row too, which may run the
        // query again before the new label.
        let mut renamed = shown.next_inline().await.expect("the live query answers").unwrap();
        while renamed == Some(before.clone()) {
            renamed = shown.next_inline().await.expect("the live query answers").unwrap();
        }
        assert_eq!(renamed, Some(after.clone()));
        handle.close().await.unwrap();
        let directory = f.app.store_dir(&f.handle.store_id());
        assert_eq!(Coven::storage_config(&directory).await.unwrap(), Some(after));
    }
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
    let f = Fixture::new(dropbox("789")).await;
    f.handle.authenticate(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)).await.unwrap();
    // Offline once Dropbox runs the share as a job: the call follows it.
    for reply in [name_is_free(), account("dbid:ana"), job_launched(), check(json!({})).status(503)]
    {
        f.fake.expect(reply);
    }
    let handle = f.handle.clone();
    let creating =
        tokio::spawn(async move { handle.create_dropbox_shared_folder("Household").await });
    f.fake.drained().await;
    f.expect_labels(&dropbox("789"), "ana@example.com", "Household", 0).await;
    f.handle.setup_oauth_storage(dropbox("789"), |_| {}).await.unwrap();
    assert!(matches!(creating.await.unwrap(), Err(StorageSetupError::LocationChangeUnsupported)));
    assert!(f
        .app
        .store_keychain(f.handle.store_id())
        .dropbox_folder_credentials()
        .unwrap()
        .is_none());
    assert!(coven_sync::DropboxFolderJournal::all(f.handle.test_database())
        .await
        .unwrap()
        .is_empty());
    f.fake.consumed();
    f.handle.close().await.unwrap();
}
