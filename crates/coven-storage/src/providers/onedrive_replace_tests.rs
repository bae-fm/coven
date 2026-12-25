use super::*;

pub(super) struct Upload {
    path: String,
    revision: u64,
    bytes: Vec<u8>,
    deferred: bool,
}

pub(super) fn begin(
    state: &mut Remote,
    id: &str,
    value: &Value,
    headers: &HeaderMap,
    host: &str,
) -> Response<Body> {
    let decoded = url::form_urlencoded::parse(id.as_bytes()).next().unwrap().0;
    let path = decoded.strip_prefix("file:").unwrap();
    if !state.files.contains_key(path) {
        return response(404, json!({"error":{"code":"itemNotFound"}}).to_string());
    }
    let Some(revision) = state.revisions.get(path).copied() else {
        return response(404, json!({"error":{"code":"itemNotFound"}}).to_string());
    };
    assert_eq!(value["item"], json!({"@microsoft.graph.conflictBehavior":"replace"}));
    if headers["if-match"] != revision.to_string() {
        return response(412, json!({"error":{"code":"resourceModified"}}).to_string());
    }
    state.next += 1;
    let id = state.next.to_string();
    state.replacements.insert(
        id.clone(),
        Upload {
            path: path.into(),
            revision,
            bytes: Vec::new(),
            deferred: value["deferCommit"] == true,
        },
    );
    reply(json!({"uploadUrl":format!("http://{host}/replace-session/{id}")}))
}

pub(super) fn transfer(
    state: &mut Remote,
    id: &str,
    method: &Method,
    headers: &HeaderMap,
    body: &[u8],
    host: &str,
) -> Response<Body> {
    assert!(headers.get("authorization").is_none());
    if method == Method::DELETE {
        state.replacements.remove(id);
        return response(204, Vec::new());
    }
    let Some(upload) = state.replacements.get_mut(id) else {
        return response(404, json!({"error":{"code":"itemNotFound"}}).to_string());
    };
    if state.revisions.get(&upload.path) != Some(&upload.revision) {
        state.replacements.remove(id);
        return response(404, json!({"error":{"code":"itemNotFound"}}).to_string());
    }
    if method == Method::GET {
        return reply(json!({"nextExpectedRanges":[format!("{}-", upload.bytes.len())]}));
    }
    assert_eq!(headers["content-length"], body.len().to_string());
    if method == Method::POST {
        assert!(upload.deferred);
        assert_eq!(headers["if-match"], upload.revision.to_string());
        assert!(body.is_empty());
        assert!(headers.get("content-range").is_none());
    } else {
        assert_eq!(method, Method::PUT);
        assert!(headers.get("if-match").is_none());
        let range = headers["content-range"].to_str().unwrap().strip_prefix("bytes ").unwrap();
        let (bounds, total) = range.split_once('/').unwrap();
        let (start, end) = bounds.split_once('-').unwrap();
        assert_eq!(start.parse::<usize>().unwrap(), upload.bytes.len());
        upload.bytes.extend_from_slice(body);
        assert_eq!(end.parse::<usize>().unwrap() + 1, upload.bytes.len());
        if upload.bytes.len() < total.parse::<usize>().unwrap() || upload.deferred {
            return response(
                202,
                json!({"nextExpectedRanges":[format!("{}-", upload.bytes.len())]}).to_string(),
            );
        }
    }
    let upload = state.replacements.remove(id).unwrap();
    *state.revisions.get_mut(&upload.path).unwrap() += 1;
    let result = file(&upload.path, &upload.bytes, host, state);
    state.files.insert(upload.path, upload.bytes);
    if std::mem::take(&mut state.fail_reply) {
        return response(503, "{}");
    }
    reply(result)
}

/// An empty body completes a deferred session with its own request.
async fn simultaneous_replacements_store_one(first: &[u8], second: &[u8]) {
    let state = remote();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, mut headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            let gate = gate.clone();
            async move {
                if method == Method::PUT && headers.contains_key("if-match") {
                    // Graph's direct content PUT admits both requests using the old
                    // revision, then applies both writes without another comparison.
                    gate.wait().await;
                    let remote = state.lock().unwrap();
                    let path = ObjectPath::floor(STORE_ID);
                    let current = remote.revisions[path.as_str()].to_string();
                    headers.insert("if-match", current.parse().unwrap());
                    drop(remote);
                }
                let created =
                    method == Method::POST && uri.path().ends_with("/createUploadSession");
                let response = endpoint(State(state), method, uri, headers, body).await;
                if created {
                    gate.wait().await;
                }
                response
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let before = storage.status(&path).await.unwrap().unwrap();
    let (a, b) = tokio::join!(storage.replace(&before, first), storage.replace(&before, second));
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let (loser, winner) = if a.is_ok() { (b, first) } else { (a, second) };
    let loser = loser.unwrap_err();
    assert_eq!(loser.failure(), StorageFailure::Conflict);
    let StorageError::Provider { source, .. } = loser else { panic!("native cause discarded") };
    assert_eq!(source.downcast_ref::<http::ProviderResponse>().unwrap().status(), 404);
    assert_eq!(storage.read(&path).await.unwrap(), winner);
    assert!(state.lock().unwrap().replacements.is_empty());
}

coven_foundation::test_cases! {
    tokio::test;
    simultaneous_replacements_store_one;
    simultaneous_floor_replacements_use_the_sessions_revision_condition(
        b"writer-a".as_slice(),
        b"writer-b".as_slice()
    );
    a_simultaneous_empty_replacement_uses_the_sessions_revision_condition(b"", b"writer-b");
}

async fn a_replacements_fragments_leave_the_old_bytes_visible(intervening: bool) {
    let state = remote();
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            async move {
                let fragment = method == Method::PUT && uri.path().starts_with("/replace-session/");
                let reply = endpoint(State(state.clone()), method, uri, headers, body).await;
                if fragment && reply.status().as_u16() == 202 {
                    let path = ObjectPath::floor(STORE_ID);
                    let mut remote = state.lock().unwrap();
                    assert_eq!(remote.files[path.as_str()], b"original");
                    if intervening {
                        remote.files.insert(path.as_str().into(), b"newer".to_vec());
                        *remote.revisions.get_mut(path.as_str()).unwrap() += 1;
                    }
                }
                reply
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    let bytes = vec![19; crate::session::ONEDRIVE_PART_SIZE + 17];
    let result = storage.replace(&previous, &bytes).await;
    if intervening {
        assert_eq!(result.unwrap_err().failure(), StorageFailure::Conflict);
        assert_eq!(storage.read(&path).await.unwrap(), b"newer");
    } else {
        result.unwrap();
        assert_eq!(storage.read(&path).await.unwrap(), bytes);
    }
    assert!(state.lock().unwrap().replacements.is_empty());
}

coven_foundation::test_cases! {
    tokio::test;
    a_replacements_fragments_leave_the_old_bytes_visible;
    replacement_fragments_leave_the_old_bytes_visible_until_completion(false);
    replacement_fragments_give_way_to_an_intervening_write(true);
}

async fn a_refused_replacement_keeps_its_cause_and_cancels(
    status: u16,
    code: &'static str,
    failure: StorageFailure,
) {
    let state = remote();
    let remote_state = state.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let received = requests.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            let requests = received.clone();
            async move {
                if uri.path().starts_with("/replace-session/") {
                    assert!(headers.get("authorization").is_none());
                    requests.lock().unwrap().push(method.clone());
                    if method == Method::PUT {
                        return response(status, json!({"error":{"code":code}}).to_string());
                    }
                }
                endpoint(State(state), method, uri, headers, body).await
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    let error = storage.replace(&previous, b"candidate").await.unwrap_err();
    assert_eq!(error.failure(), failure);
    let StorageError::Provider { source, .. } = error else { panic!("native cause discarded") };
    let native = source.downcast_ref::<http::ProviderResponse>().unwrap();
    assert_eq!(native.status(), status);
    assert_eq!(
        serde_json::from_slice::<Value>(native.body().unwrap()).unwrap()["error"]["code"],
        code
    );
    assert_eq!(*requests.lock().unwrap(), [Method::PUT, Method::DELETE]);
    assert_eq!(storage.read(&path).await.unwrap(), b"original");
    assert!(state.lock().unwrap().replacements.is_empty());
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_replacement_keeps_its_cause_and_cancels;
    a_replacement_of_a_missing_item_is_a_conflict_and_cancels(
        404,
        "itemNotFound",
        StorageFailure::Conflict
    );
    a_replacement_of_a_modified_item_is_a_conflict_and_cancels(
        409,
        "resourceModified",
        StorageFailure::Conflict
    );
    a_replacement_failing_its_precondition_is_a_conflict_and_cancels(
        412,
        "preconditionFailed",
        StorageFailure::Conflict
    );
    a_replacement_of_a_locked_item_is_a_conflict_and_cancels(
        423,
        "resourceLocked",
        StorageFailure::Conflict
    );
    a_denied_replacement_keeps_its_cause_and_cancels(
        403,
        "accessDenied",
        StorageFailure::PermissionDenied
    );
    a_replacement_of_an_invalid_range_keeps_its_cause_and_cancels(
        416,
        "invalidRange",
        StorageFailure::InvalidRange
    );
    a_throttled_replacement_keeps_its_cause_and_cancels(
        429,
        "activityLimitReached",
        StorageFailure::RateLimited
    );
    an_unavailable_replacement_keeps_its_cause_and_cancels(
        503,
        "generalException",
        StorageFailure::Network
    );
}

#[tokio::test]
async fn a_pending_final_reply_is_not_success_and_both_cleanup_causes_survive() {
    let state = remote();
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            async move {
                if uri.path().starts_with("/replace-session/") {
                    if method == Method::PUT {
                        return response(202, json!({"nextExpectedRanges":["0-"]}).to_string());
                    }
                    if method == Method::DELETE {
                        return response(403, json!({"error":{"code":"accessDenied"}}).to_string());
                    }
                }
                endpoint(State(state), method, uri, headers, body).await
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    let StorageError::Cleanup { operation, cleanup } =
        storage.replace(&previous, b"candidate").await.unwrap_err()
    else {
        panic!("cleanup failure discarded")
    };
    assert_eq!(operation.failure(), StorageFailure::Protocol);
    assert_eq!(cleanup.failure(), StorageFailure::PermissionDenied);
    assert_eq!(storage.read(&path).await.unwrap(), b"original");
}

#[tokio::test]
async fn withdrawn_publication_authority_still_allows_session_cancellation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Gate(AtomicBool);
    impl PublicationGate for Gate {
        fn check(&self, _: &ObjectPath) -> Result<(), StorageError> {
            if self.0.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(StorageFailure::PermissionDenied.into())
            }
        }
    }
    let gate = Arc::new(Gate(AtomicBool::new(true)));
    let authority = gate.clone();
    let state = remote();
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            let gate = authority.clone();
            async move {
                let created = uri.path().ends_with("/createUploadSession");
                let reply = endpoint(State(state), method, uri, headers, body).await;
                if created {
                    gate.0.store(false, Ordering::SeqCst);
                }
                reply
            }
        },
    ))
    .await;
    let mut storage = provider(&server.url);
    storage.set_publications(gate);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    assert_eq!(
        storage.replace(&previous, b"candidate").await.unwrap_err().failure(),
        StorageFailure::PermissionDenied
    );
    assert_eq!(storage.read(&path).await.unwrap(), b"original");
    let state = state.lock().unwrap();
    assert!(state.replacements.is_empty());
    assert!(!state
        .requests
        .iter()
        .any(|(method, uri)| *method == Method::PUT && uri.starts_with("/replace-session/")));
}

#[tokio::test]
async fn a_lost_replacement_reply_is_not_retried_against_a_new_revision() {
    let state = remote();
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            async move {
                let final_request =
                    method == Method::PUT && uri.path().starts_with("/replace-session/");
                let reply = endpoint(State(state), method, uri, headers, body).await;
                if final_request && reply.status().is_success() {
                    response(503, json!({"error":{"code":"generalException"}}).to_string())
                } else {
                    reply
                }
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    assert_eq!(
        storage.replace(&previous, b"candidate").await.unwrap_err().failure(),
        StorageFailure::Network
    );
    assert_eq!(
        storage.replace(&previous, b"candidate").await.unwrap_err().failure(),
        StorageFailure::Conflict
    );
    assert_eq!(storage.read(&path).await.unwrap(), b"candidate");
    let state = state.lock().unwrap();
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|(method, uri)| *method == Method::PUT && uri.starts_with("/replace-session/"))
            .count(),
        1
    );
    assert!(state.replacements.is_empty());
}

/// A replacement of `bytes` whose first fragment is answered with `status`
/// and `reply` fails, sends no other fragment and cancels its session. Before
/// the last byte the answer must be a 202 asking for exactly the next byte,
/// and after it the observed item, still a file, at the new size.
async fn an_unacknowledging_reply_is_a_protocol_error(bytes: Vec<u8>, status: u16, reply: Value) {
    let floor = ObjectPath::floor(STORE_ID);
    let state = remote();
    let remote_state = state.clone();
    let substitute = reply.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            let reply = substitute.clone();
            async move {
                if method == Method::PUT && uri.path().starts_with("/replace-session/") {
                    state.lock().unwrap().requests.push((method, uri.to_string()));
                    return response(status, reply.to_string());
                }
                endpoint(State(state), method, uri, headers, body).await
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    storage.create(&floor, b"original").await.unwrap();
    let previous = storage.status(&floor).await.unwrap().unwrap();

    let error = storage.replace(&previous, &bytes).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Protocol);
    let StorageError::Provider { source, .. } = error else { panic!("provider reply discarded") };
    let native = source.downcast_ref::<http::ProviderResponse>().unwrap();
    assert_eq!(native.status(), status);
    assert_eq!(serde_json::from_slice::<Value>(native.body().unwrap()).unwrap(), reply);
    assert_eq!(storage.read(&floor).await.unwrap(), b"original");
    let state = state.lock().unwrap();
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|(method, uri)| *method == Method::PUT && uri.starts_with("/replace-session/"))
            .count(),
        1,
        "no fragment follows an unacknowledged one"
    );
    assert!(state.replacements.is_empty(), "the session was cancelled");
}

/// Bytes one past a fragment.
fn two_fragments() -> Vec<u8> {
    vec![3; crate::session::ONEDRIVE_PART_SIZE + 1]
}

/// A 202's body, asking for the bytes from `start` on.
fn next_range(start: usize) -> Value {
    json!({"nextExpectedRanges": [format!("{start}-")]})
}

const CANDIDATE: &[u8] = b"candidate";

/// The floor's item, as the provider answers a completed replacement.
fn floor_item() -> Value {
    json!({
        "id": format!("file:{}", ObjectPath::floor(STORE_ID).as_str()),
        "name": "floor",
        "size": CANDIDATE.len(),
        "file": {},
    })
}

/// [`floor_item`] with its `field` changed to `value`.
fn floor_item_with(field: &str, value: Value) -> Value {
    let mut item = floor_item();
    item[field] = value;
    item
}

/// [`floor_item`] without its file facet.
fn floor_item_without_a_file() -> Value {
    let mut item = floor_item();
    item.as_object_mut().unwrap().remove("file");
    item
}

coven_foundation::test_cases! {
    tokio::test;
    an_unacknowledging_reply_is_a_protocol_error;
    a_fragment_reply_asking_for_the_first_byte_again_is_a_protocol_error(
        two_fragments(),
        202,
        next_range(0)
    );
    a_fragment_reply_asking_for_no_range_is_a_protocol_error(
        two_fragments(),
        202,
        json!({"nextExpectedRanges": []})
    );
    a_fragment_reply_without_ranges_is_a_protocol_error(two_fragments(), 202, json!({}));
    a_fragment_reply_asking_past_the_next_byte_is_a_protocol_error(
        two_fragments(),
        202,
        next_range(crate::session::ONEDRIVE_PART_SIZE + 1)
    );
    a_fragment_reply_with_a_completions_status_is_a_protocol_error(
        two_fragments(),
        200,
        next_range(crate::session::ONEDRIVE_PART_SIZE)
    );
    a_completion_naming_another_item_is_a_protocol_error(
        CANDIDATE.to_vec(),
        200,
        floor_item_with("id", json!("file:other"))
    );
    a_completion_with_another_name_is_a_protocol_error(
        CANDIDATE.to_vec(),
        200,
        floor_item_with("name", json!("other"))
    );
    a_completion_of_another_size_is_a_protocol_error(
        CANDIDATE.to_vec(),
        201,
        floor_item_with("size", json!(CANDIDATE.len() - 1))
    );
    a_completion_that_is_no_file_is_a_protocol_error(
        CANDIDATE.to_vec(),
        200,
        floor_item_without_a_file()
    );
}

async fn a_write_after_session_creation_keeps_its_bytes(bytes: &[u8]) {
    let state = remote();
    let remote_state = state.clone();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            async move {
                let created = uri.path().ends_with("/createUploadSession");
                let reply = endpoint(State(state.clone()), method, uri, headers, body).await;
                if created {
                    let path = ObjectPath::floor(STORE_ID);
                    let mut remote = state.lock().unwrap();
                    remote.files.insert(path.as_str().into(), b"newer".to_vec());
                    *remote.revisions.get_mut(path.as_str()).unwrap() += 1;
                }
                reply
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    let error = storage.replace(&previous, bytes).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Conflict);
    let StorageError::Provider { source, .. } = error else { panic!("native cause discarded") };
    let native = source.downcast_ref::<http::ProviderResponse>().unwrap();
    assert_eq!(native.status(), 404);
    assert_eq!(
        serde_json::from_slice::<Value>(native.body().unwrap()).unwrap()["error"]["code"],
        "itemNotFound"
    );
    assert_eq!(storage.read(&path).await.unwrap(), b"newer");
    // Only the creation names the item; the floor is never written again.
    let state = state.lock().unwrap();
    assert!(state.replacements.is_empty());
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|(_, uri)| uri.starts_with("/graph/") && uri.contains("floor"))
            .filter(|(method, _)| *method != Method::GET)
            .count(),
        2,
        "one create, one session creation"
    );
}

coven_foundation::test_cases! {
    tokio::test;
    a_write_after_session_creation_keeps_its_bytes;
    a_write_after_session_creation_refuses_an_empty_replacement(b"".as_slice());
    a_write_after_session_creation_refuses_completion_and_keeps_its_bytes(b"candidate");
}

/// A losing final fragment's refusal, as OneDrive answered it live, with a
/// 409.
fn refusal() -> Value {
    json!({"error":{"code":"resourceModified"}})
}

/// A replacement's final fragment loses, and the cancellation of its session
/// is refused with `cancel_status` and `cancel_body`: `cleanup` is the
/// failure it adds. Live, the same refusal answers the cancellation, since
/// the session is bound to the old eTag, and it adds none.
async fn a_refused_cancellation_adds_its_failure(
    cancel_status: u16,
    cancel_body: Value,
    cleanup: Option<StorageFailure>,
) {
    let state = remote();
    let remote_state = state.clone();
    let refused = refusal();
    let server = TestServer::new(Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = remote_state.clone();
            let refused = refused.clone();
            let cancel_body = cancel_body.clone();
            async move {
                if uri.path().starts_with("/replace-session/") {
                    if method == Method::PUT {
                        return response(409, refused.to_string());
                    }
                    if method == Method::DELETE {
                        return response(cancel_status, cancel_body.to_string());
                    }
                }
                endpoint(State(state), method, uri, headers, body).await
            }
        },
    ))
    .await;
    let storage = provider(&server.url);
    let path = ObjectPath::floor(STORE_ID);
    storage.create(&path, b"original").await.unwrap();
    let previous = storage.status(&path).await.unwrap().unwrap();
    let error = storage.replace(&previous, b"candidate").await.unwrap_err();
    match (cleanup, error) {
        (None, StorageError::Provider { failure, source, .. }) => {
            assert_eq!(failure, StorageFailure::Conflict);
            let native = source.downcast_ref::<http::ProviderResponse>().unwrap();
            assert_eq!(native.status(), 409);
        }
        (Some(expected), StorageError::Cleanup { operation, cleanup }) => {
            // The refusal stays a replacement conflict inside the cleanup error.
            assert_eq!(operation.failure(), StorageFailure::Conflict);
            assert_eq!(cleanup.failure(), expected);
        }
        (cleanup, error) => panic!("unexpected {error:?} for expected cleanup {cleanup:?}"),
    }
    assert_eq!(storage.read(&path).await.unwrap(), b"original");
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_cancellation_adds_its_failure;
    a_cancellation_refused_by_the_sessions_own_condition_is_not_a_cleanup_failure(
        409,
        refusal(),
        None
    );
    a_cancellation_refused_without_a_code_is_a_cleanup_failure(
        409,
        json!({}),
        Some(StorageFailure::AlreadyExists)
    );
    a_cancellation_refused_by_a_lock_is_a_cleanup_failure(
        423,
        json!({"error":{"code":"resourceLocked"}}),
        Some(StorageFailure::Conflict)
    );
}

#[tokio::test]
async fn competing_floor_pointer_writes_keep_onedrive_revision_conditions() {
    let state = remote();
    let server = TestServer::new(Router::new().fallback(endpoint).with_state(state)).await;
    crate::test_utils::Conformance::new(Arc::new(provider(&server.url)), STORE_ID)
        .conditional_floor_replace()
        .await;
}
