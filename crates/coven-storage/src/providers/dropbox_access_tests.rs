use super::*;
use crate::recording_clock::RecordingClock;
use crate::test_utils::STORE_ID;

async fn removal_result(status: Value) -> Result<Vec<RetainedAccess>, StorageError> {
    let mut remote = Remote::default();
    remote.members.insert("member".into(), "editor".into());
    remote.removal_job = Some(RemovalJob { member: "member".into(), statuses: [status].into() });
    let state = Arc::new(Mutex::new(remote));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let result = provider(&server.url).revoke_access("member").await;
    assert_eq!(state.lock().unwrap().sharing_mutations, ["remove"]);
    result
}

/// Dropbox's check_remove_member_job_status example is {".tag":"complete"}.
/// MemberAccessLevelResult's fields are all optional and live beside the tag.
async fn a_completion_without_parent_access_is_revoked(status: Value) {
    assert_eq!(removal_result(status).await.unwrap(), Vec::<RetainedAccess>::new());
}

coven_foundation::test_cases! {
    tokio::test;
    a_completion_without_parent_access_is_revoked;
    a_bare_completion_is_revoked(json!({".tag":"complete"}));
    a_completion_with_null_fields_is_revoked(
        json!({".tag":"complete","access_level":null,"warning":null,"access_details":null})
    );
    a_completion_with_empty_fields_is_revoked(
        json!({".tag":"complete","warning":"","access_details":[]})
    );
}

async fn a_parent_access_level_is_reported(level: &str, details: Option<Value>) {
    let mut status = json!({".tag":"complete","access_level":{".tag":level}});
    if let Some(details) = details {
        status["access_details"] = details;
    }
    assert_eq!(
        removal_result(status).await.unwrap(),
        vec![RetainedAccess {
            provider_id: "dbid:member".into(),
            reason: RetainedAccessReason::Inherited,
        }]
    );
}

coven_foundation::test_cases! {
    tokio::test;
    a_parent_access_level_is_reported;
    a_parents_owner_level_without_details_is_reported("owner", None);
    a_parents_owner_level_with_null_details_is_reported("owner", Some(Value::Null));
    a_parents_owner_level_with_empty_details_is_reported("owner", Some(json!([])));
    a_parents_editor_level_without_details_is_reported("editor", None);
    a_parents_editor_level_with_null_details_is_reported("editor", Some(Value::Null));
    a_parents_editor_level_with_empty_details_is_reported("editor", Some(json!([])));
    a_parents_viewer_level_without_details_is_reported("viewer", None);
    a_parents_viewer_level_with_null_details_is_reported("viewer", Some(Value::Null));
    a_parents_viewer_level_with_empty_details_is_reported("viewer", Some(json!([])));
    a_parents_viewer_no_comment_level_without_details_is_reported("viewer_no_comment", None);
    a_parents_viewer_no_comment_level_with_null_details_is_reported(
        "viewer_no_comment",
        Some(Value::Null)
    );
    a_parents_viewer_no_comment_level_with_empty_details_is_reported(
        "viewer_no_comment",
        Some(json!([]))
    );
    a_parents_traverse_level_without_details_is_reported("traverse", None);
    a_parents_traverse_level_with_null_details_is_reported("traverse", Some(Value::Null));
    a_parents_traverse_level_with_empty_details_is_reported("traverse", Some(json!([])));
    a_parents_no_access_level_without_details_is_reported("no_access", None);
    a_parents_no_access_level_with_null_details_is_reported("no_access", Some(Value::Null));
    a_parents_no_access_level_with_empty_details_is_reported("no_access", Some(json!([])));
}

/// ParentFolderAccessInfo's documented example, repeated for two parents.
async fn a_completion_reports_its_parent_folders(level: Option<Value>) {
    let mut status = json!({".tag":"complete","warning":"Access through a parent folder",
    "access_details":[
        {"folder_name":"Shared Folder","shared_folder_id":"84528192421","permissions":[],"path":"/Shared Folder"},
        {"folder_name":"Another Folder","shared_folder_id":"84528192422","permissions":[],"path":"/Another Folder"}
    ]});
    if let Some(level) = level {
        status["access_level"] = level;
    }
    assert_eq!(
        removal_result(status).await.unwrap(),
        vec![
            RetainedAccess {
                provider_id: "84528192421".into(),
                reason: RetainedAccessReason::Inherited
            },
            RetainedAccess {
                provider_id: "84528192422".into(),
                reason: RetainedAccessReason::Inherited
            },
        ]
    );
}

coven_foundation::test_cases! {
    tokio::test;
    a_completion_reports_its_parent_folders;
    a_completion_without_a_level_reports_its_parent_folders(None);
    a_completion_with_a_null_level_reports_its_parent_folders(Some(Value::Null));
    a_completion_with_a_level_reports_its_parent_folders(Some(json!({".tag":"viewer"})));
}

async fn a_malformed_completion_is_rejected(status: Value) {
    assert_eq!(
        removal_result(status.clone()).await.unwrap_err().failure(),
        StorageFailure::Protocol,
        "{status}"
    );
}

coven_foundation::test_cases! {
    tokio::test;
    a_malformed_completion_is_rejected;
    a_null_removal_status_is_rejected(Value::Null);
    a_bare_text_removal_status_is_rejected(json!("complete"));
    an_untagged_removal_status_is_rejected(json!({}));
    an_unknown_removal_status_is_rejected(json!({".tag":"unknown"}));
    a_completion_with_a_nested_result_is_rejected(json!({".tag":"complete","complete":{}}));
    a_completion_with_an_unexpected_field_is_rejected(json!({".tag":"complete","unexpected":{}}));
    a_completion_with_an_unknown_level_is_rejected(
        json!({".tag":"complete","access_level":{".tag":"unknown"}})
    );
    a_completion_with_an_untagged_level_is_rejected(json!({".tag":"complete","access_level":{}}));
    a_completion_with_a_bare_text_level_is_rejected(
        json!({".tag":"complete","access_level":"viewer"})
    );
    a_completion_with_a_malformed_warning_is_rejected(json!({".tag":"complete","warning":false}));
    a_completion_with_details_that_are_no_list_is_rejected(
        json!({".tag":"complete","access_details":{}})
    );
    a_completion_with_an_empty_detail_is_rejected(json!({".tag":"complete","access_details":[{}]}));
    a_completion_with_an_empty_folder_id_is_rejected(
        json!({".tag":"complete","access_details":[{"shared_folder_id":""}]})
    );
}

/// remove_folder_member returns async.LaunchResultBase, with no sync variant:
/// https://github.com/dropbox/dropbox-api-spec/blob/main/sharing.stone
async fn a_launch_without_a_job_id_is_rejected(launch: Value) {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("member".into(), "editor".into());
    let server = TestServer::new(
        Router::new()
            .route(
                "/2/sharing/remove_folder_member",
                axum::routing::post(move || {
                    let launch = launch.clone();
                    async move { reply(launch) }
                }),
            )
            .fallback(endpoint)
            .with_state(state.clone()),
    )
    .await;
    assert_eq!(
        provider(&server.url).revoke_access("member").await.unwrap_err().failure(),
        StorageFailure::Protocol
    );
    assert!(state.lock().unwrap().members.contains_key("member"));
}

coven_foundation::test_cases! {
    tokio::test;
    a_launch_without_a_job_id_is_rejected;
    a_null_removal_launch_is_rejected(Value::Null);
    an_untagged_removal_launch_is_rejected(json!({}));
    a_removal_launch_that_says_complete_is_rejected(json!({".tag":"complete"}));
    an_unknown_removal_launch_is_rejected(json!({".tag":"unknown"}));
    a_removal_launch_without_its_job_id_is_rejected(json!({".tag":"async_job_id"}));
    a_removal_launch_with_an_empty_job_id_is_rejected(
        json!({".tag":"async_job_id","async_job_id":""})
    );
}

#[tokio::test]
async fn account_removal_preserves_parent_and_group_access() {
    let state = Arc::new(Mutex::new(Remote::default()));
    {
        let mut remote = state.lock().unwrap();
        remote.members.insert("member".into(), "editor".into());
        remote.members.insert("other".into(), "editor".into());
        remote.inherited_members.insert("member".into(), "viewer".into());
        remote.groups.push(json!({"group":{"group_id":"group-1"},"access_type":{".tag":"editor"}}));
    }
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    let shares = storage.revoke_access("member").await.unwrap();
    assert!(shares.iter().any(|share| share.provider_id == "group-1"
        && share.reason == RetainedAccessReason::OtherAccounts));
    assert!(shares.iter().any(|share| share.reason == RetainedAccessReason::Inherited));
    assert!(!storage.revoke_access("member").await.unwrap().is_empty());
    let remote = state.lock().unwrap();
    assert!(!remote.members.contains_key("member"));
    assert!(remote.members.contains_key("other"));
    assert!(remote.inherited_members.contains_key("member"));
    assert_eq!(remote.groups.len(), 1);
    assert_eq!(remote.sharing_mutations, ["remove"]);
}

#[tokio::test]
async fn account_removal_leaves_the_store_owner() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("owner".into(), "owner".into());
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    let shares = storage.revoke_access("owner").await.unwrap();
    assert_eq!(
        shares,
        [RetainedAccess {
            provider_id: "dbid:owner".into(),
            reason: RetainedAccessReason::StoreOwner
        }]
    );
    assert!(state.lock().unwrap().sharing_mutations.is_empty());
}

#[tokio::test]
async fn pending_invite_matches_the_invited_alias_and_removes_only_that_account() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().invitees.push(json!({"invitee":{".tag":"email","email":"alias"},"user":{"account_id":"dbid:canonical","email":"canonical"},"access_type":{".tag":"editor"}}));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    assert!(storage.revoke_access("canonical").await.unwrap().is_empty());
    assert!(state.lock().unwrap().invitees.is_empty());
    assert_eq!(state.lock().unwrap().sharing_mutations, ["remove"]);
}

#[tokio::test]
async fn lost_removal_reply_can_be_retried_without_changing_other_accounts() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("member".into(), "editor".into());
    state.lock().unwrap().lose_remove_reply = true;
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    assert_eq!(
        storage.revoke_access("member").await.err().unwrap().failure(),
        StorageFailure::Network
    );
    assert!(storage.revoke_access("member").await.unwrap().is_empty());
    assert_eq!(state.lock().unwrap().sharing_mutations, ["remove"]);
}

#[tokio::test]
async fn a_pending_viewer_without_an_account_id_keeps_their_invitation() {
    let state = Arc::new(Mutex::new(Remote::default()));
    let invite =
        json!({"invitee":{".tag":"email","email":"member"},"access_type":{".tag":"viewer"}});
    state.lock().unwrap().invitees.push(invite.clone());
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    let error = storage.grant_access("member").await.err().unwrap();
    assert_eq!(error.failure(), StorageFailure::AccountIdUnavailable);
    assert_eq!(state.lock().unwrap().invitees, [invite]);
    assert!(state.lock().unwrap().sharing_mutations.is_empty());
    assert!(storage.revoke_access("member").await.unwrap().is_empty());
    assert!(state.lock().unwrap().invitees.is_empty());
}

#[tokio::test]
async fn sharing_requires_the_store_owners_account() {
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    storage.grant_access("kept@example.test").await.unwrap();
    state.lock().unwrap().non_owner = true;
    crate::test_utils::Conformance::new(Arc::new(storage), STORE_ID).owner_only_sharing().await;
    assert_eq!(
        state.lock().unwrap().members.keys().cloned().collect::<Vec<_>>(),
        ["kept@example.test"]
    );
}

#[tokio::test]
async fn viewer_upgrade_preserves_access_when_the_provider_refuses_it() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("member@example.test".into(), "viewer".into());
    state.lock().unwrap().refuse_share = true;
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    assert_eq!(
        storage.grant_access("member@example.test").await.err().unwrap().failure(),
        StorageFailure::PermissionDenied
    );
    assert_eq!(
        state.lock().unwrap().members.get("member@example.test").map(String::as_str),
        Some("viewer")
    );
    assert_eq!(state.lock().unwrap().sharing_mutations, ["update"]);
    state.lock().unwrap().refuse_share = false;
    storage.grant_access("member@example.test").await.unwrap();
    assert_eq!(state.lock().unwrap().members["member@example.test"], "editor");
    assert_eq!(state.lock().unwrap().sharing_mutations, ["update", "update"]);
}

#[tokio::test]
async fn viewer_upgrade_retries_a_lost_reply_without_removing_access() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("member@example.test".into(), "viewer_no_comment".into());
    state.lock().unwrap().lose_update_reply = true;
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    assert_eq!(
        storage.grant_access("member@example.test").await.err().unwrap().failure(),
        StorageFailure::Network
    );
    storage.grant_access("member@example.test").await.unwrap();
    assert_eq!(state.lock().unwrap().members["member@example.test"], "editor");
    assert_eq!(state.lock().unwrap().sharing_mutations, ["update"]);
}

#[tokio::test]
async fn sharing_with_the_store_owners_account_is_refused_before_any_change() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().members.insert("owner@example.test".into(), "owner".into());
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    assert_eq!(
        storage.grant_access("Owner@example.test").await.err().unwrap().failure(),
        StorageFailure::InviteeIsStoreOwner
    );
    assert_eq!(state.lock().unwrap().members["owner@example.test"], "owner");
    assert!(state.lock().unwrap().sharing_mutations.is_empty());
}

mod app_folder_tests {
    use super::*;

    async fn app_folder(url: &str) -> StorageConnection<DropboxStorage> {
        let session = session(PROVIDER);
        session
            .set_tokens(OAuthTokens {
                client_id: "folder-key".into(),
                access: OAuthAccess::Dropbox(DropboxAccess::AppFolder),
                access_token: SecretText::new("token".into()),
                refresh_token: None,
            })
            .await;
        let mut provider = DropboxStorage::new(
            StorageConfig::Dropbox {
                account_label: None,
                location: DropboxLocation::AppFolder,
                folder_label: None,
            },
            session,
        )
        .unwrap();
        provider.api = format!("{url}/2");
        provider.content = provider.api.clone();
        StorageConnection::from_provider(Arc::new(provider))
    }

    #[tokio::test]
    async fn app_folder_objects_and_sessions_use_relative_paths_without_namespace_headers() {
        let state = Arc::new(Mutex::new(Remote { app_folder: true, ..Remote::default() }));
        let server =
            TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
        let storage = Arc::new(app_folder(&server.url).await);
        crate::test_utils::Conformance::new(storage.clone(), STORE_ID).run().await.unwrap();
        let path = ObjectPath::slot(STORE_ID, std::num::NonZeroU64::MIN);
        assert!(storage.status(&path).await.unwrap().is_none());
        let mut upload = storage.begin_upload(&path, 4).await.unwrap();
        storage.upload_part(&mut upload, b"data").await.unwrap();
        let mut upload = UploadSession::decode(upload.encode().unwrap().as_bytes()).unwrap();
        storage.resume_upload(&mut upload).await.unwrap();
        storage.finish_upload(&mut upload).await.unwrap();
        assert_eq!(storage.read(&path).await.unwrap(), b"data");
        assert_eq!(storage.config(), upload.location);
        assert!(state.lock().unwrap().objects.contains_key(&path.absolute()));
    }

    #[tokio::test]
    async fn app_folder_sharing_fails_before_any_provider_request() {
        let state = Arc::new(Mutex::new(Remote { app_folder: true, ..Remote::default() }));
        let server =
            TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
        let storage = app_folder(&server.url).await;
        assert!(
            matches!(storage.grant_access("member@example.test").await, Err(error) if error.failure() == StorageFailure::DropboxAppFolderNotShareable)
        );
        assert!(
            matches!(storage.revoke_access("member@example.test").await, Err(error) if error.failure() == StorageFailure::DropboxAppFolderNotShareable)
        );
        assert!(
            matches!(StorageInvitation::for_account(storage.config()), Err(error) if error.failure() == StorageFailure::DropboxAppFolderNotShareable)
        );
        assert_eq!(state.lock().unwrap().requests, 0);
    }
}

#[tokio::test]
async fn asynchronous_removal_keeps_the_native_failure_and_previous_access() {
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let storage = provider(&server.url);
    storage.grant_access("member").await.unwrap();
    for (failed, expected) in [
        (json!({".tag":"no_permission"}), StorageFailure::PermissionDenied),
        (
            json!({".tag":"access_error","access_error":{".tag":"not_a_member"}}),
            StorageFailure::PermissionDenied,
        ),
        (json!({".tag":"team_folder"}), StorageFailure::Refused),
    ] {
        let body = json!({".tag":"failed","failed":failed});
        state.lock().unwrap().removal_job =
            Some(RemovalJob { member: "member".into(), statuses: [body.clone()].into() });
        let error = storage.revoke_access("member").await.err().unwrap();
        assert_eq!(error.failure(), expected);
        let StorageError::Provider { source, .. } = error else {
            panic!("native removal failure discarded")
        };
        let response = source.downcast_ref::<http::ProviderResponse>().unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(serde_json::from_slice::<Value>(response.body().unwrap()).unwrap(), body);
        assert!(state.lock().unwrap().members.contains_key("member"));
    }
}

#[tokio::test]
async fn asynchronous_removal_waits_for_publication_and_retries_after_completion() {
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let clock = Arc::new(RecordingClock::default());
    let mut storage = provider(&server.url);
    Arc::get_mut(storage.provider_mut()).unwrap().session =
        crate::providers::tests::session_with_clock(PROVIDER, clock.clone());
    storage.grant_access("member").await.unwrap();
    state.lock().unwrap().removal_job = Some(RemovalJob {
        member: "member".into(),
        statuses: [json!({".tag":"in_progress"}), json!({".tag":"complete"})].into(),
    });
    storage.revoke_access("member").await.unwrap();
    storage.revoke_access("member").await.unwrap();
    assert!(!state.lock().unwrap().members.contains_key("member"));
    assert_eq!(state.lock().unwrap().sharing_mutations, ["add", "remove"]);
    assert_eq!(clock.waits(), [std::time::Duration::from_secs(1)]);
}

/// A job Dropbox still runs after many checks is followed until it
/// completes, however long that takes, with checks spaced by the backoff of
/// §6.7.
#[tokio::test]
async fn asynchronous_removal_is_followed_until_it_completes() {
    let state = Arc::new(Mutex::new(Remote::default()));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let clock = Arc::new(RecordingClock::default());
    let mut storage = provider(&server.url);
    Arc::get_mut(storage.provider_mut()).unwrap().session =
        crate::providers::tests::session_with_clock(PROVIDER, clock.clone());
    storage.grant_access("member").await.unwrap();
    let mut statuses = vec![json!({".tag":"in_progress"}); 11];
    statuses.push(json!({".tag":"complete"}));
    state.lock().unwrap().removal_job =
        Some(RemovalJob { member: "member".into(), statuses: statuses.into() });
    storage.revoke_access("member").await.unwrap();
    assert!(!state.lock().unwrap().members.contains_key("member"));
    assert_eq!(
        clock.waits(),
        [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300].map(std::time::Duration::from_secs)
    );
}

/// Dropbox writes an absent optional field as null too: a members page whose
/// cursor is null is the last, as it is for the shared-folder listing.
#[tokio::test]
async fn a_null_members_cursor_ends_the_listing() {
    let mut remote = Remote::default();
    remote.members.insert("member".into(), "editor".into());
    remote.members.insert("other".into(), "editor".into());
    remote.null_member_cursor = true;
    remote.removal_job =
        Some(RemovalJob { member: "member".into(), statuses: [json!({".tag":"complete"})].into() });
    let state = Arc::new(Mutex::new(remote));
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    provider(&server.url).revoke_access("member").await.unwrap();
}

/// A shared link as `list_shared_links` lists it, to the store's folder or
/// one of its parents, with the audience fields `link_permissions` carries.
fn link(id: &str, permissions: Value) -> Value {
    json!({".tag":"folder","url":format!("https://www.dropbox.com/scl/fo/{id}"),"id":id,
        "name":"Household","link_permissions":permissions})
}

/// Removing Dan leaves the store folder's shared links in place: a link
/// whose audience reaches accounts beyond the folder's members still reaches
/// his, so revocation reports it as a grant that also reaches other
/// accounts, and one whose audience it can't tell as unidentified. A link
/// only the folder's members, the caller or no one can use is not reported,
/// and no link is changed (§20.9).
#[tokio::test]
async fn revocation_reports_the_links_left_in_place() {
    let state = Arc::new(Mutex::new(Remote::default()));
    {
        let mut remote = state.lock().unwrap();
        remote.members.insert("member".into(), "editor".into());
        remote.links = vec![
            link("id:public", json!({"effective_audience":{".tag":"public"}})),
            link("id:parent", json!({"resolved_visibility":{".tag":"team_only"}})),
            link("id:password", json!({"resolved_visibility":{".tag":"password"}})),
            link("id:signed-in", json!({"effective_audience":{".tag":"public_logged_in_only"}})),
            link("id:pointer", json!({"effective_audience":{".tag":"no_one"}})),
            link("id:members", json!({"effective_audience":{".tag":"members"}})),
            link("id:folder-only", json!({"resolved_visibility":{".tag":"shared_folder_only"}})),
            link("id:mine", json!({"resolved_visibility":{".tag":"only_you"}})),
            link("id:unstated", json!({"can_revoke":false})),
            link("id:newer", json!({"effective_audience":{".tag":"a_later_audience"}})),
        ];
    }
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    let shares = provider(&server.url).revoke_access("member").await.unwrap();
    let retained = |id: &str, reason| RetainedAccess { provider_id: id.into(), reason };
    assert_eq!(
        shares,
        [
            retained("id:public", RetainedAccessReason::OtherAccounts),
            retained("id:parent", RetainedAccessReason::OtherAccounts),
            retained("id:password", RetainedAccessReason::OtherAccounts),
            retained("id:signed-in", RetainedAccessReason::OtherAccounts),
            retained("id:unstated", RetainedAccessReason::UnidentifiedAccount),
            retained("id:newer", RetainedAccessReason::UnidentifiedAccount),
        ]
    );
    let remote = state.lock().unwrap();
    assert!(!remote.members.contains_key("member"));
    assert_eq!(remote.sharing_mutations, ["remove"]);
}

/// A path's links come in one reply, with no cursor for the rest: when
/// Dropbox says more exist, revocation can't tell who they reach, and
/// reports the store's folder as reached by grants it can't identify.
#[tokio::test]
async fn revocation_reports_links_it_could_not_list() {
    let state = Arc::new(Mutex::new(Remote::default()));
    state.lock().unwrap().more_links = true;
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state.clone())).await;
    assert_eq!(
        provider(&server.url).revoke_access("member").await.unwrap(),
        [RetainedAccess {
            provider_id: "ns:namespace".into(),
            reason: RetainedAccessReason::UnidentifiedAccount
        }]
    );
}
