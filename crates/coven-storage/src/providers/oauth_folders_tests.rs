use super::*;
use crate::providers::tests::{
    full_access, json as reply, response, session_with_clock, TestServer,
};
use crate::recording_clock::RecordingClock;
use crate::{CloudProvider, NoCooldown};
use axum::{
    body::{Body as ReplyBody, Bytes},
    http::{Method, Response, Uri},
    Router,
};
use std::{collections::VecDeque, sync::Mutex, time::Duration};

/// Follow a sharing job that answers its status checks with `checks` in
/// turn, against a recording clock: how it ended or its failure, the
/// requests made, and the waits between them.
async fn follow(
    checks: Vec<Response<ReplyBody>>,
) -> (Result<DropboxShareJob, StorageError>, Vec<String>, Vec<Duration>) {
    let checks = Arc::new(Mutex::new(VecDeque::from(checks)));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (queued, made) = (checks.clone(), requests.clone());
    let server = TestServer::new(Router::new().fallback(move |uri: Uri| {
        let (queued, made) = (queued.clone(), made.clone());
        async move {
            made.lock().unwrap().push(uri.path().to_owned());
            assert_eq!(uri.path(), "/2/sharing/check_share_job_status");
            queued.lock().unwrap().pop_front().expect("no check after the job ended")
        }
    }))
    .await;
    let clock = Arc::new(RecordingClock::default());
    let folders = OAuthFolders::new(
        session_with_clock(CloudProvider::Dropbox, clock.clone()),
        full_access(CloudProvider::Dropbox),
        format!("{}/2", server.url),
        Arc::new(NoCooldown),
    );
    let ended = folders.follow_dropbox_share("share").await;
    assert!(checks.lock().unwrap().is_empty());
    let requests = requests.lock().unwrap().clone();
    (ended, requests, clock.waits())
}

fn running() -> Response<ReplyBody> {
    reply(json!({".tag":"in_progress"}))
}

fn shared() -> Response<ReplyBody> {
    reply(json!({".tag":"complete","name":"Household","shared_folder_id":"789"}))
}

fn named(ended: Result<DropboxShareJob, StorageError>) -> String {
    match ended.unwrap() {
        DropboxShareJob::Shared(shared) => shared.into_folder().name,
        other => panic!("a completed job, not {other:?}"),
    }
}

/// A job is followed until Dropbox reports its end, with checks spaced by
/// the backoff of §6.7, however long it runs.
#[tokio::test]
async fn a_slow_sharing_job_is_followed_until_it_completes() {
    let mut checks: Vec<_> = (0..11).map(|_| running()).collect();
    checks.push(shared());
    let (ended, requests, waits) = follow(checks).await;
    assert_eq!(named(ended), "Household");
    assert_eq!(requests.len(), 12);
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300].map(Duration::from_secs));
}

/// A check that fails on Dropbox's side, or is asked to come later, says
/// nothing of the job, so it is sent again: after the backoff, or after the
/// longer wait Dropbox asks for.
#[tokio::test]
async fn a_failed_status_check_is_sent_again() {
    let later = Response::builder()
        .status(429)
        .header("retry-after", "700")
        .body(ReplyBody::empty())
        .unwrap();
    let (ended, _, waits) =
        follow(vec![response(503, "{}"), running(), later, response(500, "{}"), shared()]).await;
    assert_eq!(named(ended), "Household");
    // The first check's resend, the job's next check, then the second
    // check's two resends.
    assert_eq!(waits, [1, 1, 700, 2].map(Duration::from_secs));
}

/// A job Dropbox reports failed, and a check Dropbox refuses, end the follow
/// with that failure; a job Dropbox no longer knows is reported so.
#[tokio::test]
async fn a_failed_job_a_refused_check_or_a_forgotten_job_ends_the_follow() {
    let failed = reply(json!({".tag":"failed","failed":{".tag":"no_permission"}}));
    let (ended, _, _) = follow(vec![running(), failed]).await;
    assert!(matches!(
        ended.unwrap(),
        DropboxShareJob::Failed(failure) if failure.failure() == StorageFailure::PermissionDenied
    ));
    let (ended, _, _) = follow(vec![response(403, "{}")]).await;
    assert_eq!(ended.unwrap_err().failure(), StorageFailure::PermissionDenied);
    let forgotten = json!({"error":{".tag":"invalid_async_job_id"}}).to_string();
    let (ended, _, _) = follow(vec![response(409, forgotten)]).await;
    assert!(matches!(ended.unwrap(), DropboxShareJob::Forgotten));
}

/// One request the folder calls are to make, and the reply to it.
struct Asked {
    method: &'static str,
    path: &'static str,
    body: Option<Value>,
    reply: Response<ReplyBody>,
}

fn get(path: &'static str, reply: Response<ReplyBody>) -> Asked {
    Asked { method: "GET", path, body: None, reply }
}

fn post(path: &'static str, body: Value, reply: Response<ReplyBody>) -> Asked {
    Asked { method: "POST", path, body: Some(body), reply }
}

/// A provider that answers each request the test names, in turn.
struct Provider {
    server: TestServer,
    asked: Arc<Mutex<VecDeque<Asked>>>,
}

impl Provider {
    async fn new() -> Self {
        let asked = Arc::new(Mutex::new(VecDeque::<Asked>::new()));
        let queued = asked.clone();
        let server = TestServer::new(Router::new().fallback(
            move |method: Method, uri: Uri, sent: Bytes| {
                let queued = queued.clone();
                async move {
                    let asked =
                        queued.lock().unwrap().pop_front().expect("unexpected provider request");
                    assert_eq!(method.as_str(), asked.method);
                    assert_eq!(uri.path_and_query().unwrap().as_str(), asked.path);
                    match asked.body {
                        Some(body) => {
                            assert_eq!(serde_json::from_slice::<Value>(&sent).unwrap(), body)
                        }
                        None => assert!(sent.is_empty()),
                    }
                    asked.reply
                }
            },
        ))
        .await;
        Self { server, asked }
    }

    fn expect(&self, asked: Asked) {
        self.asked.lock().unwrap().push_back(asked);
    }

    fn folders(&self, access: OAuthAccess) -> OAuthFolders {
        self.folders_waiting(access, Arc::new(NoCooldown))
    }

    fn folders_waiting(&self, access: OAuthAccess, cooldown: Arc<dyn Cooldown>) -> OAuthFolders {
        let provider = access.provider();
        OAuthFolders::new(
            session_with_clock(provider, Arc::new(RecordingClock::default())),
            access,
            self.server.url.clone(),
            cooldown,
        )
    }

    fn all_asked(&self) {
        assert!(self.asked.lock().unwrap().is_empty());
    }
}

const CHILDREN: &str = "/drives/drive/items/root/children";
const DROPBOX: OAuthAccess = OAuthAccess::Dropbox(DropboxAccess::FullDropbox);

fn drive(folder: &str) -> StorageConfig {
    StorageConfig::OneDrive {
        account_label: None,
        drive_id: "drive".into(),
        folder_id: folder.into(),
        folder_label: None,
    }
}

fn item(id: &str, name: &str) -> Value {
    json!({"id":id,"name":name,"folder":{},"parentReference":{"driveId":"drive"}})
}

fn chosen(name: &str, storage: StorageConfig) -> StorageFolder {
    StorageFolder { name: name.into(), storage }
}

/// The OneDrive picker reads the root, then every page of a folder's
/// children, files left out, and makes a folder that fails on a taken name.
#[tokio::test]
async fn onedrive_root_pages_and_creation_name_setup_locations() {
    let provider = Provider::new().await;
    let folders = provider.folders(OAuthAccess::OneDrive);
    provider.expect(get("/me/drive/root", reply(item("root", "Files"))));
    let root = folders.onedrive_root().await.unwrap();
    assert_eq!(root, chosen("Files", drive("root")));
    let next = format!("{}/next?page=2", provider.server.url);
    provider.expect(get(
        CHILDREN,
        reply(json!({
            "value":[item("garden", "Garden"), {"id":"photo","name":"Photo","file":{}}],
            "@odata.nextLink":next
        })),
    ));
    provider.expect(get("/next?page=2", reply(json!({"value":[item("gifts", "Gifts")]}))));
    assert_eq!(
        folders.onedrive_folders(&root.storage).await.unwrap(),
        vec![chosen("Garden", drive("garden")), chosen("Gifts", drive("gifts"))]
    );
    provider.expect(post(
        CHILDREN,
        json!({"name":"Household", "folder":{}, "@microsoft.graph.conflictBehavior":"fail"}),
        reply(item("household", "Household")),
    ));
    let made = folders.create_onedrive_folder(&root.storage, "Household").await.unwrap();
    assert_eq!(made, chosen("Household", drive("household")));
    provider.all_asked();
}

/// A shortcut to another drive's folder names that drive and that item.
#[tokio::test]
async fn remote_onedrive_folders_use_the_target_drive_and_item_ids() {
    let provider = Provider::new().await;
    provider.expect(get(
        CHILDREN,
        reply(json!({"value":[{
            "id":"local-shortcut", "name":"Household", "remoteItem":{
                "id":"shared-item", "folder":{}, "parentReference":{"driveId":"shared-drive"}
            }
        }]})),
    ));
    let found =
        provider.folders(OAuthAccess::OneDrive).onedrive_folders(&drive("root")).await.unwrap();
    let shared = StorageConfig::OneDrive {
        account_label: None,
        drive_id: "shared-drive".into(),
        folder_id: "shared-item".into(),
        folder_label: None,
    };
    assert_eq!(found, vec![chosen("Household", shared)]);
    provider.all_asked();
}

#[tokio::test]
async fn a_taken_onedrive_name_keeps_the_native_cause_and_is_never_renamed_or_replaced() {
    let provider = Provider::new().await;
    provider.expect(post(
        CHILDREN,
        json!({"name":"Household", "folder":{}, "@microsoft.graph.conflictBehavior":"fail"}),
        response(409, json!({"error":{"code":"nameAlreadyExists"}}).to_string()),
    ));
    let error = provider
        .folders(OAuthAccess::OneDrive)
        .create_onedrive_folder(&drive("root"), "Household")
        .await
        .unwrap_err();
    assert_eq!(error.failure(), StorageFailure::AlreadyExists);
    let StorageError::Provider { source, .. } = error else { panic!("native response") };
    assert_eq!(source.downcast_ref::<http::ProviderResponse>().unwrap().status(), 409);
    provider.all_asked();
}

/// Dropbox lists its shared folders in pages; a cursor that repeats, a link
/// back to a page or to another origin, and an item the reply leaves
/// incomplete each fail the whole listing.
#[tokio::test]
async fn incomplete_or_cyclic_listings_fail_without_returning_a_partial_choice() {
    let provider = Provider::new().await;
    let folders = provider.folders(OAuthAccess::OneDrive);
    let refused = |listed: Result<Vec<StorageFolder>, StorageError>| {
        assert_eq!(listed.unwrap_err().failure(), StorageFailure::Protocol);
    };
    for link in
        [format!("{}{CHILDREN}", provider.server.url), "http://127.0.0.1:1/steal-token".into()]
    {
        provider.expect(get(
            CHILDREN,
            reply(json!({"value":[item("one","One")],"@odata.nextLink":link})),
        ));
        refused(folders.onedrive_folders(&drive("root")).await);
    }
    for invalid in [
        json!({"id":" ","name":"Invalid id","folder":{}}),
        json!({"name":"Missing id","folder":{}}),
        json!({"id":"both","name":"Both","folder":{},"file":{}}),
        json!({"id":"bad","name":"Bad","folder":false}),
    ] {
        provider.expect(get(CHILDREN, reply(json!({"value":[invalid]}))));
        refused(folders.onedrive_folders(&drive("root")).await);
    }
    let folders = provider.folders(DROPBOX);
    provider.expect(post(
        "/sharing/list_folders",
        json!({}),
        reply(json!({"entries":[{"name":"One","shared_folder_id":"1"}],"cursor":"repeat"})),
    ));
    provider.expect(post(
        "/sharing/list_folders/continue",
        json!({"cursor":"repeat"}),
        reply(json!({"entries":[],"cursor":"repeat"})),
    ));
    refused(folders.dropbox_shared_folders().await);
    for invalid in
        [json!({"entries":[{"name":"Missing namespace"}]}), json!({"entries":[],"cursor":false})]
    {
        provider.expect(post("/sharing/list_folders", json!({}), reply(invalid)));
        refused(folders.dropbox_shared_folders().await);
    }
    provider.all_asked();
}

#[tokio::test]
async fn a_later_page_failure_returns_the_error_instead_of_partial_folders() {
    let provider = Provider::new().await;
    let next = format!("{}/next", provider.server.url);
    provider.expect(get(
        CHILDREN,
        reply(json!({"value":[item("one","One")], "@odata.nextLink":next})),
    ));
    provider.expect(get(
        "/next",
        response(403, json!({"error":{"code":"accessDenied"}}).to_string()),
    ));
    let listed =
        provider.folders(OAuthAccess::OneDrive).onedrive_folders(&drive("root")).await;
    assert_eq!(listed.unwrap_err().failure(), StorageFailure::PermissionDenied);
    provider.all_asked();
}

/// A sign-in of the other access, or Dropbox's app-folder access, refuses
/// before any request.
#[tokio::test]
async fn folder_calls_refuse_a_sign_in_of_the_wrong_access_before_requests() {
    let provider = Provider::new().await;
    let dropbox = provider.folders(DROPBOX);
    let parent = StorageConfig::Dropbox {
        account_label: None,
        location: crate::DropboxLocation::AppFolder,
        folder_label: None,
    };
    assert_eq!(
        dropbox.onedrive_folders(&parent).await.unwrap_err().failure(),
        StorageFailure::InvalidConfiguration
    );
    let app_folder = provider.folders(OAuthAccess::Dropbox(DropboxAccess::AppFolder));
    assert_eq!(
        app_folder.dropbox_shared_folders().await.unwrap_err().failure(),
        StorageFailure::DropboxAppFolderNotShareable
    );
    provider.all_asked();
}

/// A wait the provider asked for, which holds every later request.
#[derive(Default)]
struct Asleep(Mutex<Option<Duration>>);

#[async_trait::async_trait]
impl Cooldown for Asleep {
    fn remaining(&self) -> Option<Duration> {
        *self.0.lock().unwrap()
    }
    async fn record(&self, wait: Duration) -> Result<(), StorageError> {
        *self.0.lock().unwrap() = Some(wait);
        Ok(())
    }
}

#[tokio::test]
async fn a_provider_cooldown_holds_folder_selection_before_another_request() {
    let provider = Provider::new().await;
    let folders = provider.folders_waiting(OAuthAccess::OneDrive, Arc::new(Asleep::default()));
    let slow_down = Response::builder()
        .status(429)
        .header("retry-after", "60")
        .header("content-type", "application/json")
        .body(ReplyBody::from(json!({"error":{"code":"activityLimitReached"}}).to_string()))
        .unwrap();
    provider.expect(get("/me/drive/root", slow_down));
    let error = folders.onedrive_root().await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::RateLimited);
    let held = folders.onedrive_root().await.unwrap_err();
    assert!(std::error::Error::source(&held).unwrap().is::<crate::CoolingDown>());
    provider.all_asked();
}
