//! Steps and probes of a store's tests.
use super::*;

/// A cancel nobody sends, for a call that takes one.
pub fn uncancelled() -> tokio::sync::watch::Receiver<bool> {
    tokio::sync::watch::channel(false).1
}

/// Wait until the last pass, as the app's SQL reads it, is one `expected`
/// accepts.
pub async fn last_pass(
    handle: &CovenHandle,
    expected: impl FnMut(&Option<LastPass>) -> bool,
) -> Option<LastPass> {
    handle.test_last_pass().wait_for(expected).await
}

/// Wait for a pass to end synced, where the last pass before it was none,
/// a failure, or the first after setup.
pub async fn synced(handle: &CovenHandle) {
    last_pass(handle, |last| *last == Some(LastPass::Synced)).await;
}

/// Wait for the first pass that begins after the request, and check it ended
/// synced.
pub async fn passed(handle: &CovenHandle) {
    match handle.retry_now().await.unwrap().await {
        RetryOutcome::Synced { .. } => {}
        outcome => panic!("the pass: {outcome:?}"),
    }
}

/// The device that keeps the store as `handle`'s app reads it, if one does:
/// `coven_devices` and `members()` name the same one.
pub async fn keeping_device(handle: &CovenHandle) -> Option<DeviceId> {
    let named: Vec<DeviceId> = handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query(
                "SELECT device FROM coven_devices WHERE keeps_store=1",
                [],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    let members = handle.members().await.unwrap();
    let devices = members.into_iter().flat_map(|member| member.devices);
    let listed: Vec<DeviceId> =
        devices.filter(|device| device.keeps_store).map(|device| device.id).collect();
    assert_eq!(listed, named);
    assert!(named.len() <= 1, "one device keeps the store: {named:?}");
    named.first().copied()
}

/// The device of `handle`, as `MemberKeysReplaced` names it when it wrote a
/// member's new keys (§12.3).
pub async fn replacer(handle: &CovenHandle) -> ReplacingDevice {
    let members = handle.members().await.unwrap();
    let own = members.into_iter().find(|member| member.is_self).expect("the device's member");
    let device = own.devices.into_iter().find(|device| device.is_self).expect("its device");
    ReplacingDevice { device: NamedDevice { id: device.id, name: device.name }, member: own.id }
}

/// How many cache files the device keeps.
pub fn cached(device: &Device) -> usize {
    let cache =
        device.app.store_dir(&device.store).area_path(coven_foundation::files::FileArea::Cache);
    std::fs::read_dir(cache)
        .expect("the store's cache folder is readable")
        .collect::<std::io::Result<Vec<_>>>()
        .expect("every cache entry is readable")
        .len()
}

/// The stored path of a file whose record says it is in storage.
pub fn stored_path(store: StoreId, file: &FileRef) -> coven_storage::ObjectPath {
    match file.place() {
        FilePlace::Cloud { location, .. } => location.path(store),
        FilePlace::DeviceOnly { .. } => panic!("the file is not stored"),
    }
}

/// Stage `bytes` in the app's `files` namespace for the cloud, in row `id`
/// of `table`.
pub async fn stage(device: &Device, table: &'static str, id: &str, bytes: Vec<u8>) -> FileId {
    let id = id.to_owned();
    device
        .handle
        .test_staged_write(
            move |batch| Ok::<_, CovenError>(batch.put_file("files", bytes, Place::Cloud)),
            move |sql, file| {
                sql.execute(&format!("INSERT INTO {table}(id,file) VALUES(?1,?2)"), (&id, file))?;
                Ok(file)
            },
        )
        .await
        .unwrap()
}

/// Wait for committed writes to land. A pass that captured its queue before
/// the write can finish afterward, so its finish time cannot confirm upload:
/// the upload queue itself is followed.
pub async fn wait_for_sent(handle: &CovenHandle) {
    let mut unsent = coven_database::test_utils::Followed::new(handle.subscribe_unsent_work());
    unsent.wait_for(|work| work.writes == 0).await;
}

/// The persisted wait of `file`'s queued upload, once one `ready` accepts
/// is armed.
pub async fn upload_wait(
    handle: &CovenHandle,
    file: FileId,
    ready: impl Fn(&coven_database::RetryWait) -> bool,
) -> coven_database::RetryWait {
    let position: i64 = handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT position FROM coven_uploads WHERE file=?1",
                [file],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    let mut wait = handle.test_follow_retry_wait(coven_database::RetrySubject::Upload(position));
    coven_foundation::clock::within(wait.wait_for(|wait| wait.as_ref().is_some_and(&ready)))
        .await
        .expect("the upload's wait is armed")
        .expect("the upload's wait")
}

/// The connection's persisted wait, once one `ready` accepts is armed.
pub async fn connection_wait(
    handle: &CovenHandle,
    ready: impl Fn(&coven_database::RetryWait) -> bool,
) -> coven_database::RetryWait {
    let mut wait = handle.test_follow_retry_wait(coven_database::RetrySubject::Sync);
    coven_foundation::clock::within(wait.wait_for(|wait| wait.as_ref().is_some_and(&ready)))
        .await
        .expect("the connection's wait is armed")
        .expect("the connection's wait")
}

/// Wait for the operation a write journaled to end, as an app waiting in
/// place does, and return its outcome, read in the outcome type of its kind.
pub async fn outcome<O: types::FromSql + Clone + PartialEq + Send + 'static>(
    handle: &CovenHandle,
    journaled: Option<OperationId>,
) -> O {
    handle.operation_outcome(journaled.expect("the write journaled an operation")).await.unwrap()
}

/// Wait for the admin change a write journaled to land, and return its
/// slot.
pub async fn landed(handle: &CovenHandle, journaled: Option<OperationId>) -> Slot {
    match outcome(handle, journaled).await {
        ChangeOutcome::Landed(slot) => slot,
        outcome => panic!("the operation ended {outcome:?}"),
    }
}

/// The circle name joins in the tests give.
pub const CIRCLE: &str = "Circle";

/// The name joining with `code` gives: Carol's, typed, when it admits a new
/// person; none when it admits a member's new keys.
pub fn carol_joins(code: &str) -> Option<String> {
    let Ok(CodeInfo::Invite(info)) = decode_code_info(code) else {
        panic!("an invite code");
    };
    match info.admits {
        InviteAdmits::NewPerson => Some("Carol".into()),
        InviteAdmits::MemberKeys => None,
    }
}

/// Make an invite for a new person, as an app does in a write of its own,
/// and wait for the pass that grants its access to show its code.
pub async fn invite(
    owner: &CovenHandle,
    role: MemberRole,
    access: InviteAccess,
    lifetime: InviteLifetime,
) -> Invite {
    let (id, _, _) = owner.create_invite(role, access, lifetime, "Ana".into()).await.unwrap();
    shown_invite(owner, id).await
}

/// Make an invite that adds a device to `member`, as `invite` does.
pub async fn device_invite(
    owner: &CovenHandle,
    member: MemberId,
    access: InviteAccess,
    lifetime: InviteLifetime,
) -> Invite {
    let (id, _, _) = owner.add_device_for(member, access, lifetime, "Ana".into()).await.unwrap();
    shown_invite(owner, id).await
}

async fn shown_invite(owner: &CovenHandle, id: InviteId) -> Invite {
    owner
        .test_invites()
        .wait_for(|invites| {
            invites
                .iter()
                .any(|invite| invite.id == id && !matches!(invite.stage, InviteStage::Granting))
        })
        .await
        .into_iter()
        .find(|invite| invite.id == id)
        .expect("the invite is listed")
}

/// Approve a join request, as an app does in a write of its own, and wait
/// for its binding to land, which the joining device's admission needs.
pub async fn approve(owner: &CovenHandle, request: &JoinRequest) -> Slot {
    landed(owner, Some(owner.approve_join_request(request).await.unwrap())).await
}

/// Make a circle, as an app does in a write of its own, and wait for it to
/// land, as the app's rows in it need.
pub async fn circle(handle: &CovenHandle, name: &str) -> CircleId {
    let (circle, operation) = handle.circles().create(name).await.unwrap();
    landed(handle, Some(operation)).await;
    circle
}

/// What this installation's keychain holds for a store.
#[derive(Debug, PartialEq)]
pub struct Held {
    pub device: Option<DeviceId>,
    pub keys: MemberPublicKeys,
    pub code: Option<Vec<u8>>,
    pub credentials: Option<Vec<u8>>,
}

pub fn held(app: &Coven, store: StoreId) -> Held {
    use coven_crypto::custody::KeyringCustody;
    let keychain = Arc::new(app.store_keychain(store));
    let identity =
        Custody::<MemberIdentity>::unlock(&KeyringCustody::new(keychain.clone())).unwrap().unwrap();
    let bytes = |value: Option<SecretBytes>| value.map(|value| value.as_bytes().to_vec());
    Held {
        device: keychain.device_id().unwrap(),
        keys: identity.keys().public_keys(),
        code: bytes(app.person_entries(store).restore_code().unwrap()),
        credentials: bytes(keychain.storage_credentials().unwrap()),
    }
}

/// The first checked request among the owner's open invites.
/// Where `invite`'s join request goes: under the device that made it, as its
/// code names it (§13.2).
pub fn request_path(invite: &Invite) -> coven_storage::ObjectPath {
    coven_sync::read_invite_code(invite.shown_code()).unwrap().request_path()
}

/// Whether no join request is at `path`: nothing, or the marker an ended
/// invite leaves in the request's place (§13.2).
pub async fn no_request(
    storage: &coven_storage::test_utils::MemoryStorage,
    path: &coven_storage::ObjectPath,
) -> bool {
    use coven_storage::Storage;
    match storage.read(path).await {
        Ok(found) => coven_format::invite_end::InviteEnd::decode(&found).is_ok(),
        Err(error) if error.failure() == coven_storage::StorageFailure::NotFound => true,
        Err(error) => panic!("reading the request: {error}"),
    }
}

pub async fn next_join_request(owner: &CovenHandle) -> JoinRequest {
    let invites = owner
        .test_invites()
        .wait_for(|invites| invites.iter().any(|invite| invite.shown_request().cloned().is_some()))
        .await;
    invites.into_iter().find_map(|invite| invite.shown_request().cloned()).unwrap()
}

pub async fn join_with_response<T, U>(
    joining: impl std::future::Future<Output = T>,
    response: impl std::future::Future<Output = U>,
) -> (T, U) {
    tokio::time::timeout(HANG_GUARD, async { tokio::join!(joining, response) }).await.unwrap()
}

/// The objects in storage that `keep` selects, among everything the store holds.
pub async fn stored(
    storage: &MemoryStorage,
    store: StoreId,
    keep: impl Fn(&ObjectPath) -> bool,
) -> Vec<StoredObject> {
    storage
        .list(&ObjectPrefix::all(store))
        .await
        .unwrap()
        .into_iter()
        .filter(|object| keep(&object.path))
        .collect()
}

/// The snapshot bodies in storage.
pub async fn snapshots(storage: &MemoryStorage, store: StoreId) -> Vec<StoredObject> {
    stored(storage, store, |path| path.snapshot_file_id().is_some()).await
}

/// A restore code as coven saves it in iCloud Keychain, with the name its
/// fixture store was created with (§13.1).
pub fn keychain_entry(code: &coven_format::codes::RestoreCode) -> SecretBytes {
    SecretBytes::new(
        coven_format::codes::KeychainRestoreCode::encode("Household", coven_merge::slot(1), code)
            .unwrap()
            .to_vec(),
    )
}

/// The saved entry iCloud Keychain holds for `store`, decoded.
pub fn saved_entry(
    app: &Coven,
    store: StoreId,
) -> Option<coven_format::codes::KeychainRestoreCode> {
    app.person_entries(store)
        .restore_code()
        .unwrap()
        .map(|bytes| coven_sync::read_saved_code(store, bytes.as_bytes()).unwrap().0)
}

/// `location` as a code carries it: codes leave out the folder label setup
/// records (format.md D13).
pub fn as_coded(mut location: StorageConfig) -> StorageConfig {
    match &mut location {
        StorageConfig::Dropbox { folder_label, .. }
        | StorageConfig::OneDrive { folder_label, .. } => *folder_label = None,
        StorageConfig::S3 { .. }
        | StorageConfig::CloudKit { .. }
        | StorageConfig::OwnComputer { .. }
        | StorageConfig::StorageService { .. } => {}
    }
    location
}

/// `location` with its folder renamed `name`, as a device that read the
/// folder's label after the rename records it (§20.2).
pub fn folder_renamed(mut location: StorageConfig, name: &str) -> StorageConfig {
    match &mut location {
        StorageConfig::Dropbox { folder_label: Some(label), .. }
        | StorageConfig::OneDrive { folder_label: Some(label), .. } => {
            label.name = name.into();
        }
        other => panic!("a location with a folder label: {other:?}"),
    }
    location
}

/// The readable entries of a listing, for fixtures that save only codes coven
/// reads; an unreadable entry fails the test.
pub fn readable(entries: Vec<SavedRestoreEntry>) -> Vec<SavedRestoreCode> {
    entries
        .into_iter()
        .map(|entry| match entry {
            SavedRestoreEntry::Readable(saved) => saved,
            unreadable => panic!("expected a readable saved entry, got {unreadable:?}"),
        })
        .collect()
}

/// A code's `location` as a device connected to the memory provider's
/// folder keeps it: with the folder's label, where it has a folder.
pub fn with_folder_label(location: &StorageConfig) -> StorageConfig {
    match location {
        StorageConfig::Dropbox { account_label: Some(account), .. }
        | StorageConfig::OneDrive { account_label: Some(account), .. } => {
            recorded(location.clone(), account, "Household")
        }
        _ => location.clone(),
    }
}
