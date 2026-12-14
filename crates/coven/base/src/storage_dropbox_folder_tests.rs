//! A new Dropbox shared folder is journaled, followed without the store's
//! connection, and taken by a retry when it is this creation's own (§20.3).

use super::*;
use crate::storage::attempt::tests::TestStore;
use coven_crypto::custody::{Keychain, StoreKeychain};
use coven_foundation::clock::{within, SystemClock};
use coven_foundation::id_source::SequentialIds;
use coven_storage::providers::ProviderConnector;
use coven_storage::test_utils::{ProviderApiFake, Reply};
use coven_storage::{DropboxAccess, DropboxLocation, NoCooldown, OAuthAccess, OAuthTokens};
use serde_json::{json, Value};

const NAME: &str = "Household";

/// What one store's folder work runs on: its database, keychain, sign-in and
/// a Dropbox API that answers each request a test expects.
struct Fixture {
    store: TestStore,
    keychain: Arc<StoreKeychain>,
    authentication: Arc<PendingSignIn>,
    fake: ProviderApiFake,
    folders: Arc<DropboxFolders>,
}

impl Fixture {
    /// Signed in to Dropbox, with no folder asked for.
    async fn new() -> Self {
        let store = TestStore::new().await;
        let keychain =
            Arc::new(StoreKeychain::new(Keychain::in_memory("dropbox-folders").unwrap(), store.id));
        let fake = ProviderApiFake::new().await;
        let authentication = Arc::new(PendingSignIn::new(Some(signed_in(0))));
        let folders =
            folders(store.database.clone(), keychain.clone(), authentication.clone(), &fake.url);
        Self { store, keychain, authentication, fake, folders }
    }

    /// The folder work of the store opening again: it reads the journal and
    /// the kept sign-in, and follows the journaled jobs.
    async fn reopen(&self) -> Arc<DropboxFolders> {
        let folders = folders(
            self.store.database.clone(),
            self.keychain.clone(),
            self.authentication.clone(),
            &self.fake.url,
        );
        folders.resume(settle_opened_folders(&self.store.database, &self.keychain).await.unwrap());
        folders
    }

    /// Whether a sign-in is kept for following a sharing job.
    fn kept_sign_in(&self) -> bool {
        self.keychain.dropbox_folder_credentials().unwrap().is_some()
    }

    /// Start creating the folder on a device that goes offline once Dropbox
    /// runs the share as a job: the call follows the job and hasn't returned.
    async fn follow_offline(
        &self,
    ) -> tokio::task::JoinHandle<Result<StorageFolder, StorageSetupError>> {
        for reply in
            [name_is_free(), account("dbid:ana"), job_launched(), check(json!({})).status(503)]
        {
            self.fake.expect(reply);
        }
        let folders = self.folders.clone();
        let creating = tokio::spawn(async move { folders.create(NAME).await });
        self.fake.drained().await;
        creating
    }
}

fn folders(
    database: StoreDatabase,
    keychain: Arc<StoreKeychain>,
    authentication: Arc<PendingSignIn>,
    api: &str,
) -> Arc<DropboxFolders> {
    let clock: ClockRef = Arc::new(SystemClock);
    let connector = ProviderConnector::new(clock.clone(), Arc::new(SequentialIds::new()))
        .with_folder_api(api.into());
    Arc::new(DropboxFolders::new(
        database,
        keychain,
        Arc::new(connector),
        authentication,
        Arc::new(NoCooldown),
        clock,
        None,
    ))
}

/// A Dropbox sign-in whose access token the fake API knows as `token`.
fn signed_in(token: usize) -> Arc<SessionSignIn> {
    let tokens = OAuthTokens {
        client_id: "client".into(),
        access: OAuthAccess::Dropbox(DropboxAccess::FullDropbox),
        access_token: coven_crypto::SecretText::new(format!("access-{token}")),
        refresh_token: None,
    };
    SessionSignIn::new(tokens, None)
}

fn failure(error: StorageSetupError) -> StorageError {
    match error {
        StorageSetupError::Storage(error) => error,
        other => panic!("storage failure expected: {other:?}"),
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

/// The reply to the share request is lost on Dropbox's side.
fn share_reply_lost() -> Reply {
    share(json!({})).status(503)
}

fn check(value: Value) -> Reply {
    rpc("/sharing/check_share_job_status", json!({"async_job_id":"share"}), value)
}

fn job_completed() -> Reply {
    check(json!({".tag":"complete","name":NAME,"shared_folder_id":"789"}))
}

fn name_holds_shared_folder() -> Reply {
    rpc(
        "/files/get_metadata",
        json!({"path":"/Household"}),
        json!({".tag":"folder","name":NAME,"id":"id:household",
            "sharing_info":{"shared_folder_id":"789","read_only":false}}),
    )
}

fn folder_access(access: &str) -> Reply {
    rpc(
        "/sharing/get_folder_metadata",
        json!({"shared_folder_id":"789"}),
        json!({"name":NAME,"shared_folder_id":"789","access_type":{".tag":access}}),
    )
}

fn folder_holds(entries: Value) -> Reply {
    rpc(
        "/files/list_folder",
        json!({"path":"/Household"}),
        json!({"entries":entries,"has_more":false}),
    )
}

fn made() -> StorageFolder {
    let storage = StorageConfig::Dropbox {
        account_label: None,
        location: DropboxLocation::SharedFolder { namespace_id: "789".into() },
        folder_label: None,
    };
    StorageFolder { name: NAME.into(), storage }
}

async fn closes(folders: &DropboxFolders) {
    within(folders.close()).await.expect("closing doesn't wait for the sharing job");
}

#[tokio::test]
async fn closing_stops_following_a_job() {
    let f = Fixture::new().await;
    let creating = f.follow_offline().await;
    closes(&f.folders).await;
    assert!(matches!(
        creating.await.unwrap(),
        Err(StorageSetupError::SecureStorage(KeyError::StoreClosed))
    ));
    f.fake.consumed();
}

#[tokio::test]
async fn the_next_open_resumes_the_journaled_job() {
    let f = Fixture::new().await;
    let creating = f.follow_offline().await;
    closes(&f.folders).await;
    creating.await.unwrap().unwrap_err();
    assert!(f.kept_sign_in());
    // Opening follows the job with the sign-in kept for it, with no call.
    f.fake.expect(account("dbid:ana"));
    f.fake.expect(job_completed());
    let folders = f.reopen().await;
    f.fake.drained().await;
    // Asking again gives the folder that job made, sharing nothing more.
    *f.authentication.lock().await = Some(signed_in(1));
    f.fake.expect(name_holds_shared_folder().token(1));
    f.fake.expect(account("dbid:ana").token(1));
    assert_eq!(folders.create(NAME).await.unwrap(), made());
    assert!(!f.kept_sign_in());
    f.fake.consumed();
    closes(&folders).await;
}

/// Ana's picker makes a new folder in her Dropbox for the library. Coven
/// finds the name free, then makes the folder and shares it in one request,
/// whose job it checks until it completes, and gives back the shared folder
/// as a setup location. A name already taken is refused before anything is
/// made or shared (§20.3).
#[tokio::test]
async fn a_new_folder_is_made_shared_and_given_as_a_setup_location() {
    let f = Fixture::new().await;
    for reply in [name_is_free(), account("dbid:ana"), job_launched(), job_completed()] {
        f.fake.expect(reply);
    }
    assert_eq!(f.folders.create(NAME).await.unwrap(), made());
    f.fake.expect(rpc(
        "/files/get_metadata",
        json!({"path":"/Music"}),
        json!({".tag":"folder","name":"Music","id":"id:music","path_display":"/Music"}),
    ));
    f.fake.expect(account("dbid:ana"));
    let taken = failure(f.folders.create("Music").await.unwrap_err());
    assert_eq!(taken.failure(), StorageFailure::AlreadyExists);
    f.fake.consumed();
}

/// Ana asked for the folder, and the reply to its share request was lost.
async fn after_a_lost_share_reply() -> Fixture {
    let f = Fixture::new().await;
    for reply in [name_is_free(), account("dbid:ana"), share_reply_lost()] {
        f.fake.expect(reply);
    }
    let lost = failure(f.folders.create(NAME).await.unwrap_err());
    assert_eq!(lost.failure(), StorageFailure::Network);
    f
}

#[tokio::test]
async fn a_retry_after_a_lost_share_reply_takes_the_folder_it_made() {
    let f = after_a_lost_share_reply().await;
    for reply in [
        name_holds_shared_folder(),
        account("dbid:ana"),
        folder_access("owner"),
        folder_holds(json!([])),
    ] {
        f.fake.expect(reply);
    }
    assert_eq!(f.folders.create(NAME).await.unwrap(), made());
    f.fake.consumed();
}

/// Asking for the folder is refused as taken, where Dropbox finds `holds` at
/// the name, signs the request in as `account_id` and answers `checks` about
/// the folder there.
async fn refused_as_taken(f: &Fixture, holds: Reply, account_id: &str, checks: Vec<Reply>) {
    for reply in [holds, account(account_id)].into_iter().chain(checks) {
        f.fake.expect(reply);
    }
    let taken = failure(f.folders.create(NAME).await.unwrap_err());
    assert_eq!(taken.failure(), StorageFailure::AlreadyExists);
    f.fake.consumed();
}

/// A name taken by a folder that isn't this creation's is refused: with
/// nothing journaled, any folder.
#[tokio::test]
async fn a_taken_name_with_nothing_journaled_is_refused() {
    let f = Fixture::new().await;
    refused_as_taken(&f, name_holds_shared_folder(), "dbid:ana", vec![]).await;
}

/// After a lost reply, a folder that isn't shared is not this creation's.
#[tokio::test]
async fn a_taken_name_holding_an_unshared_folder_is_refused() {
    let f = after_a_lost_share_reply().await;
    let unshared = rpc(
        "/files/get_metadata",
        json!({"path":"/Household"}),
        json!({".tag":"folder","name":NAME,"id":"id:household"}),
    );
    refused_as_taken(&f, unshared, "dbid:ana", vec![]).await;
}

/// After a lost reply, a folder another account owns is not this creation's.
#[tokio::test]
async fn a_taken_name_holding_anothers_folder_is_refused() {
    let f = after_a_lost_share_reply().await;
    let checks = vec![folder_access("editor")];
    refused_as_taken(&f, name_holds_shared_folder(), "dbid:ana", checks).await;
}

/// After a lost reply, a folder that holds anything is not this creation's.
#[tokio::test]
async fn a_taken_name_holding_a_folder_with_files_is_refused() {
    let f = after_a_lost_share_reply().await;
    let checks =
        vec![folder_access("owner"), folder_holds(json!([{".tag":"file","name":"notes.txt"}]))];
    refused_as_taken(&f, name_holds_shared_folder(), "dbid:ana", checks).await;
}

/// After a lost reply, another account than the one that asked takes no
/// folder.
#[tokio::test]
async fn a_taken_name_asked_for_by_another_account_is_refused() {
    let f = after_a_lost_share_reply().await;
    refused_as_taken(&f, name_holds_shared_folder(), "dbid:ben", vec![]).await;
}

/// A job Dropbox reports failed made nothing: its journal and kept sign-in
/// end, so a name someone else takes afterwards is refused outright.
#[tokio::test]
async fn a_failed_job_ends_its_journal() {
    let f = Fixture::new().await;
    for reply in [
        name_is_free(),
        account("dbid:ana"),
        job_launched(),
        check(json!({".tag":"failed","failed":{".tag":"no_permission"}})),
    ] {
        f.fake.expect(reply);
    }
    let failed = failure(f.folders.create(NAME).await.unwrap_err());
    assert_eq!(failed.failure(), StorageFailure::PermissionDenied);
    assert!(!f.kept_sign_in());
    f.fake.expect(name_holds_shared_folder());
    f.fake.expect(account("dbid:ana"));
    let taken = failure(f.folders.create(NAME).await.unwrap_err());
    assert_eq!(taken.failure(), StorageFailure::AlreadyExists);
    f.fake.consumed();
}

/// A journaled job is never without the sign-in kept to follow it: opening a
/// store that finds one so reports the bug to the app's sink.
#[tokio::test]
async fn a_job_without_its_kept_sign_in_is_reported_as_a_bug() {
    let f = Fixture::new().await;
    let creating = f.follow_offline().await;
    closes(&f.folders).await;
    creating.await.unwrap().unwrap_err();
    f.keychain.delete_dropbox_folder_credentials().unwrap();
    let folders = f.reopen().await;
    let bug = within(f.store.bugs.next()).await.expect("the sink hears a bug");
    assert_eq!(bug.operation, "follow a Dropbox sharing job");
    assert_eq!(bug.message, "a journaled sharing job has no kept sign-in");
    closes(&folders).await;
}
