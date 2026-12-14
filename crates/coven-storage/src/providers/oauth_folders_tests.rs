use super::*;
use crate::providers::tests::{
    full_access, json as reply, response, session_with_clock, session_with_token, TestServer,
};
use crate::recording_clock::RecordingClock;
use crate::test_utils::{ProviderApiFake, Reply};
use crate::{CloudProvider, NoCooldown};
use axum::{
    body::Body as ReplyBody,
    http::{Response, Uri},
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

fn get(path: &str, value: Value) -> Reply {
    Reply::new("GET", path, None, value)
}

fn post(path: &str, body: Value, value: Value) -> Reply {
    Reply::new("POST", path, Some(body), value)
}

/// The folder calls of a sign-in of `access` against `fake`.
fn folders(fake: &ProviderApiFake, access: OAuthAccess) -> OAuthFolders {
    folders_waiting(fake, access, Arc::new(NoCooldown))
}

fn folders_waiting(
    fake: &ProviderApiFake,
    access: OAuthAccess,
    cooldown: Arc<dyn Cooldown>,
) -> OAuthFolders {
    let clock = Arc::new(RecordingClock::default());
    OAuthFolders::new(
        session_with_token(access.provider(), "access-0", clock),
        access,
        fake.url.clone(),
        cooldown,
    )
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
    let fake = ProviderApiFake::new().await;
    let folders = folders(&fake, OAuthAccess::OneDrive);
    fake.expect(get("/me/drive/root", item("root", "Files")));
    let root = folders.onedrive_root().await.unwrap();
    assert_eq!(root, chosen("Files", drive("root")));
    let next = format!("{}/next?page=2", fake.url);
    fake.expect(get(
        CHILDREN,
        json!({
            "value":[item("garden", "Garden"), {"id":"photo","name":"Photo","file":{}}],
            "@odata.nextLink":next
        }),
    ));
    fake.expect(get("/next?page=2", json!({"value":[item("gifts", "Gifts")]})));
    assert_eq!(
        folders.onedrive_folders(&root.storage).await.unwrap(),
        vec![chosen("Garden", drive("garden")), chosen("Gifts", drive("gifts"))]
    );
    fake.expect(post(
        CHILDREN,
        json!({"name":"Household", "folder":{}, "@microsoft.graph.conflictBehavior":"fail"}),
        item("household", "Household"),
    ));
    let made = folders.create_onedrive_folder(&root.storage, "Household").await.unwrap();
    assert_eq!(made, chosen("Household", drive("household")));
    fake.consumed();
}

/// A shortcut to another drive's folder names that drive and that item.
#[tokio::test]
async fn remote_onedrive_folders_use_the_target_drive_and_item_ids() {
    let fake = ProviderApiFake::new().await;
    fake.expect(get(
        CHILDREN,
        json!({"value":[{
            "id":"local-shortcut", "name":"Household", "remoteItem":{
                "id":"shared-item", "folder":{}, "parentReference":{"driveId":"shared-drive"}
            }
        }]}),
    ));
    let found =
        folders(&fake, OAuthAccess::OneDrive).onedrive_folders(&drive("root")).await.unwrap();
    let shared = StorageConfig::OneDrive {
        account_label: None,
        drive_id: "shared-drive".into(),
        folder_id: "shared-item".into(),
        folder_label: None,
    };
    assert_eq!(found, vec![chosen("Household", shared)]);
    fake.consumed();
}

#[tokio::test]
async fn a_taken_onedrive_name_keeps_the_native_cause_and_is_never_renamed_or_replaced() {
    let fake = ProviderApiFake::new().await;
    fake.expect(
        post(
            CHILDREN,
            json!({"name":"Household", "folder":{}, "@microsoft.graph.conflictBehavior":"fail"}),
            json!({"error":{"code":"nameAlreadyExists"}}),
        )
        .status(409),
    );
    let error = folders(&fake, OAuthAccess::OneDrive)
        .create_onedrive_folder(&drive("root"), "Household")
        .await
        .unwrap_err();
    assert_eq!(error.failure(), StorageFailure::AlreadyExists);
    let StorageError::Provider { source, .. } = error else { panic!("native response") };
    assert_eq!(source.downcast_ref::<http::ProviderResponse>().unwrap().status(), 409);
    fake.consumed();
}

/// A listing that cannot be read whole fails, and returns no folders.
fn refused(listed: Result<Vec<StorageFolder>, StorageError>) {
    assert_eq!(listed.unwrap_err().failure(), StorageFailure::Protocol);
}

/// The OneDrive listing whose page is `page`, given the API's URL, fails.
async fn onedrive_page_is_refused(page: impl FnOnce(&str) -> Value) {
    let fake = ProviderApiFake::new().await;
    fake.expect(get(CHILDREN, page(&fake.url)));
    refused(folders(&fake, OAuthAccess::OneDrive).onedrive_folders(&drive("root")).await);
    fake.consumed();
}

fn linked_to(link: String) -> Value {
    json!({"value":[item("one","One")],"@odata.nextLink":link})
}

#[tokio::test]
async fn a_next_link_back_to_a_page_fails_the_listing() {
    onedrive_page_is_refused(|url| linked_to(format!("{url}{CHILDREN}"))).await;
}

#[tokio::test]
async fn a_next_link_to_another_origin_fails_the_listing() {
    onedrive_page_is_refused(|_| linked_to("http://127.0.0.1:1/steal-token".into())).await;
}

#[tokio::test]
async fn an_item_with_a_blank_id_fails_the_listing() {
    onedrive_page_is_refused(|_| json!({"value":[{"id":" ","name":"Invalid id","folder":{}}]}))
        .await;
}

#[tokio::test]
async fn an_item_without_an_id_fails_the_listing() {
    onedrive_page_is_refused(|_| json!({"value":[{"name":"Missing id","folder":{}}]})).await;
}

#[tokio::test]
async fn an_item_that_is_both_folder_and_file_fails_the_listing() {
    onedrive_page_is_refused(
        |_| json!({"value":[{"id":"both","name":"Both","folder":{},"file":{}}]}),
    )
    .await;
}

#[tokio::test]
async fn an_item_whose_folder_is_no_object_fails_the_listing() {
    onedrive_page_is_refused(|_| json!({"value":[{"id":"bad","name":"Bad","folder":false}]})).await;
}

/// Dropbox lists its shared folders in pages, so a cursor that repeats would
/// never end the listing.
#[tokio::test]
async fn a_repeated_dropbox_cursor_fails_the_listing() {
    let fake = ProviderApiFake::new().await;
    fake.expect(post(
        "/sharing/list_folders",
        json!({}),
        json!({"entries":[{"name":"One","shared_folder_id":"1"}],"cursor":"repeat"}),
    ));
    fake.expect(post(
        "/sharing/list_folders/continue",
        json!({"cursor":"repeat"}),
        json!({"entries":[],"cursor":"repeat"}),
    ));
    refused(folders(&fake, DROPBOX).dropbox_shared_folders().await);
    fake.consumed();
}

/// The Dropbox listing whose first page is `page` fails.
async fn dropbox_page_is_refused(page: Value) {
    let fake = ProviderApiFake::new().await;
    fake.expect(post("/sharing/list_folders", json!({}), page));
    refused(folders(&fake, DROPBOX).dropbox_shared_folders().await);
    fake.consumed();
}

#[tokio::test]
async fn a_dropbox_entry_without_a_namespace_fails_the_listing() {
    dropbox_page_is_refused(json!({"entries":[{"name":"Missing namespace"}]})).await;
}

#[tokio::test]
async fn a_dropbox_cursor_that_is_not_text_fails_the_listing() {
    dropbox_page_is_refused(json!({"entries":[],"cursor":false})).await;
}

#[tokio::test]
async fn a_later_page_failure_returns_the_error_instead_of_partial_folders() {
    let fake = ProviderApiFake::new().await;
    let next = format!("{}/next", fake.url);
    fake.expect(get(CHILDREN, json!({"value":[item("one","One")], "@odata.nextLink":next})));
    fake.expect(get("/next", json!({"error":{"code":"accessDenied"}})).status(403));
    let listed = folders(&fake, OAuthAccess::OneDrive).onedrive_folders(&drive("root")).await;
    assert_eq!(listed.unwrap_err().failure(), StorageFailure::PermissionDenied);
    fake.consumed();
}

/// A sign-in of the other access, or Dropbox's app-folder access, refuses
/// before any request.
#[tokio::test]
async fn folder_calls_refuse_a_sign_in_of_the_wrong_access_before_requests() {
    let fake = ProviderApiFake::new().await;
    let dropbox = folders(&fake, DROPBOX);
    let parent = StorageConfig::Dropbox {
        account_label: None,
        location: crate::DropboxLocation::AppFolder,
        folder_label: None,
    };
    assert_eq!(
        dropbox.onedrive_folders(&parent).await.unwrap_err().failure(),
        StorageFailure::InvalidConfiguration
    );
    let app_folder = folders(&fake, OAuthAccess::Dropbox(DropboxAccess::AppFolder));
    assert_eq!(
        app_folder.dropbox_shared_folders().await.unwrap_err().failure(),
        StorageFailure::DropboxAppFolderNotShareable
    );
    fake.consumed();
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
    let fake = ProviderApiFake::new().await;
    let folders = folders_waiting(&fake, OAuthAccess::OneDrive, Arc::new(Asleep::default()));
    let slow_down = get("/me/drive/root", json!({"error":{"code":"activityLimitReached"}}));
    fake.expect(slow_down.status(429).retry(60));
    let error = folders.onedrive_root().await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::RateLimited);
    let held = folders.onedrive_root().await.unwrap_err();
    assert!(std::error::Error::source(&held).unwrap().is::<crate::CoolingDown>());
    fake.consumed();
}
