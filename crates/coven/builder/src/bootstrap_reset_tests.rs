use super::*;
use crate::tests::{held, last_pass, passed, synced, wait_for_sent, ConfigureSignIn, MadeStore};
use coven_crypto::custody::Passphrase;
use coven_foundation::clock::FixedClock;
use coven_storage::ObjectPath;
use coven_storage::{
    test_utils::{MemoryRequest, MemoryStorage},
    Storage,
};
use std::time::{Duration, UNIX_EPOCH};

pub(super) struct Fixture {
    pub(super) app: Coven,
    pub(super) handle: CovenHandle,
    pub(super) storage: Arc<MemoryStorage>,
    /// The connector over `storage` every handle opens with.
    pub(super) connector: Arc<crate::tests::Connector>,
    pub(super) clock: Arc<FixedClock>,
    pub(super) directory: StoreDir,
    _root: tempfile::TempDir,
}

impl Fixture {
    /// A new store with no storage set up.
    pub(super) async fn new() -> Self {
        Self::with(async |app, _| crate::tests::closed_store(app).await).await
    }

    /// A store set up on its storage, whose last pass ended synced: a copy of
    /// the one the test process makes once.
    pub(super) async fn synced() -> Self {
        static MADE: MadeStore = MadeStore::new();
        Self::copy_of(&MADE, async || {
            let f = Self::new().await;
            f.setup().await.unwrap();
            synced(&f.handle).await;
            f
        })
        .await
    }

    /// [`Self::synced`] with the note "kept" uploaded, a copy of the one the
    /// test process makes once.
    pub(super) async fn with_kept_note() -> Self {
        static MADE: MadeStore = MadeStore::new();
        Self::copy_of(&MADE, async || {
            let f = Self::synced().await;
            f.handle
                .write(|sql| {
                    sql.execute("INSERT INTO notes VALUES('kept','uploaded')", [])?;
                    Ok::<_, CovenError>(())
                })
                .await
                .unwrap();
            wait_for_sent(&f.handle).await;
            f
        })
        .await
    }

    /// A copy of the store `made` keeps, open, with a pass of its own ended
    /// synced. `make` makes that store.
    async fn copy_of(made: &MadeStore, make: impl AsyncFnOnce() -> Self) -> Self {
        let f = Self::with(async |app, storage| {
            made.copy(app, storage, || async {
                let f = make().await;
                f.handle.close().await.unwrap();
                (f.app.copy().await.unwrap(), f.storage.copy().await)
            })
            .await
        })
        .await;
        f.handle.start_sync().await.unwrap();
        passed(&f.handle).await;
        f
    }

    /// The store that `store` puts in a new installation and its storage,
    /// open.
    async fn with(store: impl AsyncFnOnce(&Coven, &MemoryStorage) -> StoreDir) -> Self {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let storage = Arc::new(
            MemoryStorage::builder()
                .clock(clock.clone())
                .transfer_limits(1024 * 1024, 64 * 1024)
                .build()
                .unwrap(),
        );
        let directory = store(&app, &storage).await;
        let connector = crate::tests::Connector::new(storage.clone());
        let handle = builder(&app, &clock, &connector).open(directory.id(), |_| ()).await.unwrap();

        Self { app, handle, storage, connector, clock, directory, _root: root }
    }

    pub(super) async fn setup(&self) -> Result<StorageSetup, StorageSetupError> {
        self.handle
            .setup_s3_storage(
                self.storage.config(),
                "member-key".into(),
                SecretText::new("secret".into()),
                |_| {},
            )
            .await
    }
}

pub(super) fn builder(
    app: &Coven,
    clock: &Arc<FixedClock>,
    connector: &Arc<crate::tests::Connector>,
) -> CovenBuilder {
    app.builder()
        .clock(clock.clone())
        .storage_connector(connector.clone())
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,body TEXT NOT NULL)",
        )])
}

pub(super) async fn notes(handle: &CovenHandle) -> Vec<String> {
    handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query("SELECT id FROM notes ORDER BY id", [], |r| r.get(0))?)
        })
        .await
        .unwrap()
}

pub(super) fn reopen(f: &Fixture) -> CovenBuilder {
    builder(&f.app, &f.clock, &f.connector)
}

/// The hidden directory a replacement loads in, inside the store's (§19.3).
fn loading_area(f: &Fixture) -> std::path::PathBuf {
    f.directory.database_path().parent().unwrap().join(".coven-replacement")
}

/// The installation's id in device-only custody, which a backup doesn't carry
/// to another device.
pub(super) fn custody(f: &Fixture) -> coven_crypto::custody::StoreKeychain {
    f.app.store_keychain(f.directory.id())
}

#[tokio::test]
async fn reset_keeps_passphrase_sessions_until_the_replacement_handle_closes() {
    use coven_crypto::custody::{KeyringCustody, PassphraseCustody};
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let keychain = Arc::new(custody(&f));
    let member =
        Custody::<MemberIdentity>::unlock(&KeyringCustody::new(keychain.clone())).unwrap().unwrap();
    let ring = Custody::<StoreKeyring>::unlock(&KeyringCustody::new(keychain)).unwrap().unwrap();
    let member_session = KeySession::open(Arc::new(PassphraseCustody::new(
        Passphrase::new("member secret".into()),
        f.directory.owned_file(StoreFile::MemberKeys),
        f.directory.id(),
    )))
    .unwrap();
    member_session.persist(&member).unwrap();
    let key_session = KeySession::open(Arc::new(PassphraseCustody::new(
        Passphrase::new("store secret".into()),
        f.directory.owned_file(StoreFile::StoreKeys),
        f.directory.id(),
    )))
    .unwrap();
    key_session.persist(&ring).unwrap();
    drop((member_session, key_session));
    let configured = || {
        reopen(&f)
            .identity_custody(CustodyChoice::Passphrase(Passphrase::new("member secret".into())))
            .key_custody(CustodyChoice::Passphrase(Passphrase::new("store secret".into())))
    };
    let handle = configured().reset_device(f.directory.id(), "Replacement", |_| ()).await.unwrap();
    assert_eq!(notes(&handle).await, ["kept"]);
    assert_eq!(handle.store_key_state().unwrap(), StoreKeyState::Available);
    handle.close().await.unwrap();
    let reopened = configured().open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(notes(&reopened).await, ["kept"]);
    assert_eq!(reopened.store_key_state().unwrap(), StoreKeyState::Available);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn missing_custody_resets_as_a_new_device_and_keeps_the_notice() {
    let f = Fixture::with_kept_note().await;
    f.connector.stop(&f.handle).await;
    f.handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('unsent','local')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap().device_id;
    custody(&f).delete_device_id().unwrap();
    let before = f.storage.request_count();
    // Opening refuses and changes nothing: no reset is recorded, nothing sent.
    for _ in 0..2 {
        assert!(matches!(
            reopen(&f).open(f.directory.id(), |_| ()).await,
            Err(CovenError::DeviceKeyMissing { store }) if store == f.directory.id()
        ));
    }
    assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
    assert_eq!(f.directory.settings().unwrap().device_id, old);
    assert_eq!(f.storage.request_count(), before);
    // Calling reset_device is the app's approval, and the app hears how far
    // the new device has come.
    let reported = std::cell::RefCell::new(Vec::new());
    let handle = reopen(&f)
        .reset_device(f.directory.id(), "Restored phone", |status| {
            reported.borrow_mut().push(status)
        })
        .await
        .unwrap();
    // The new installation's open runs its migration first.
    let reported = reported.into_inner();
    let opened =
        reported.iter().take_while(|status| matches!(status, BootstrapStatus::Opening(_))).count();
    assert_eq!(
        reported[..opened].last(),
        Some(&BootstrapStatus::Opening(Progress { step: OpenStep::Migrating, done: 1, total: 1 })),
        "{reported:?}"
    );
    // Then it connects, and loads the store.
    assert_eq!(reported.get(opened), Some(&BootstrapStatus::Connecting));
    // Then it registers, and keeps its keys and publishes the store.
    let [loading @ .., BootstrapStatus::Registering, BootstrapStatus::Committing] =
        &reported[opened + 1..]
    else {
        panic!("{reported:?}");
    };
    assert!(!loading.is_empty(), "{reported:?}");
    assert!(
        loading.iter().all(|status| matches!(status, BootstrapStatus::Loading(_))),
        "{reported:?}"
    );
    let reset = handle.device_reset().await.unwrap().unwrap();
    assert_eq!(reset.old_device, old);
    assert_ne!(reset.new_device, old);
    assert_eq!(f.directory.settings().unwrap().device_id, reset.new_device);
    assert_eq!(custody(&f).device_id().unwrap(), Some(reset.new_device));
    // Stored history loads; the unsent edit is discarded, not renumbered.
    assert_eq!(notes(&handle).await, ["kept"]);
    let devices: Vec<_> = handle
        .members()
        .await
        .unwrap()
        .into_iter()
        .flat_map(|member| member.devices)
        .map(|device| (device.id, device.state))
        .collect();
    // The registration names the old id it replaces; both ids stay listed (E9).
    assert!(devices.contains(&(reset.new_device, crate::DeviceState::Active)));
    assert!(devices.contains(&(reset.old_device, crate::DeviceState::Replaced)));
    let mut notices = handle.subscribe_device_reset();
    assert_eq!(notices.next_inline().await.expect("the live query answers").unwrap(), Some(reset));
    handle.close().await.unwrap();
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), Some(reset));
    handle.close().await.unwrap();
}

fn sends(f: &Fixture) -> usize {
    f.storage
        .request_trace()
        .iter()
        .filter(|r| matches!(r, MemoryRequest::Create(_) | MemoryRequest::Replace(_)))
        .count()
}

/// A backup restored after its device uploaded more: another copy used this
/// device's id. Sync stops sending, says why and records the stop; the
/// database keeps working, reopening finds the same evidence, and calling
/// reset_device registers a new device beside the old id (§19.3).
#[tokio::test]
async fn a_restored_copy_behind_storage_stops_until_the_app_resets_it() {
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let store = f.directory.database_path().parent().unwrap().to_owned();
    let backup = tempfile::tempdir().unwrap();
    coven_foundation::files::copy_tree(&store, backup.path());
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    // The first pass captures an empty queue before this write commits. Its
    // later completion must not let closing discard the write's upload.
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage.hold_next_read(ObjectPath::floor(f.directory.id()), entered, resumed).await;
    handle.start_sync().await.unwrap();
    entering.await.unwrap();
    handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('newer','uploaded')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    resume.send(()).unwrap();
    wait_for_sent(&handle).await;
    assert!(handle.test_queued_writes().await.unwrap().is_empty());
    handle.close().await.unwrap();
    std::fs::remove_dir_all(&store).unwrap();
    coven_foundation::files::copy_tree(backup.path(), &store);
    let old = f.directory.settings().unwrap().device_id;
    let before = sends(&f);
    for opening in 0..2 {
        let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
        // Nothing recorded holds a pass as the store opens, so the start's
        // own pass looks again; the kept last pass below can't show that.
        let mut effect = handle.test_retry_effect();
        assert_eq!(effect.latest().await, RetryEffect::NotSyncing);
        handle.start_sync().await.unwrap();
        // The evidence that pass finds holds every later one.
        effect.wait_for(|effect| *effect == RetryEffect::Failed).await;
        last_pass(&handle, |last| {
            matches!(
                last,
                Some(LastPass::Failed {
                    failure: StatusFailure::DeviceIdInUse(DeviceIdEvidence::UnattemptedSlot { .. }),
                    ..
                })
            )
        })
        .await;
        // The app shows the device needs a reset once that pass has written
        // how it ended; the effect is written before it.
        handle
            .test_sync_status()
            .wait_for(|shown| {
                matches!(
                    shown.state,
                    SyncState::NeedsReset { reason: crate::ResetReason::DeviceIdInUse, .. }
                )
            })
            .await;
        // Reads and local writes still work; no reset notice is recorded.
        assert_eq!(notes(&handle).await, ["kept"]);
        assert_eq!(handle.device_reset().await.unwrap(), None);
        if opening == 1 {
            handle
                .write(|sql| {
                    sql.execute("INSERT INTO notes VALUES('unsent','local')", [])?;
                    Ok::<_, CovenError>(())
                })
                .await
                .unwrap();
        }
        handle.close().await.unwrap();
        assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
        assert_eq!(f.directory.settings().unwrap().device_id, old);
    }
    assert_eq!(sends(&f), before);
    // The stop is in the old database before the app resets the copy.
    let recorded =
        coven_database::read_device_id_in_use(f.directory.database_path(), f.directory.bugs())
            .await
            .unwrap();
    assert!(recorded.is_some());
    let handle = reopen(&f).reset_device(f.directory.id(), "Restored phone", |_| ()).await.unwrap();
    let reset = handle.device_reset().await.unwrap().unwrap();
    assert_eq!(reset.old_device, old);
    assert_ne!(reset.new_device, old);
    assert_eq!(f.directory.settings().unwrap().device_id, reset.new_device);
    // Stored history loads; the copy's unsent edit is discarded.
    assert_eq!(notes(&handle).await, ["kept", "newer"]);
    // The old id stays an active device and the fresh one joined it under
    // the name given: the reset replaced nothing.
    let members = handle.members().await.unwrap();
    let devices: Vec<_> = members.iter().flat_map(|member| &member.devices).collect();
    let state = |id| devices.iter().find(|device| device.id == id).map(|device| device.state);
    assert_eq!(state(old), Some(coven_database::DeviceState::Active), "{devices:?}");
    assert_eq!(state(reset.new_device), Some(coven_database::DeviceState::Active), "{devices:?}");
    let named = devices.iter().find(|device| device.id == reset.new_device).unwrap();
    assert_eq!(named.name, "Restored phone");
    handle.close().await.unwrap();
}

/// A reset stopped right after its swap names its decision, and the store
/// waits for it: opening names reset_device, and the store still lists with
/// its name and that state. A restore is refused and changes nothing; the
/// next reset finishes it with the same fresh id (§19.3).
#[tokio::test]
async fn a_reset_interrupted_after_its_swap_is_finished_by_the_next_reset() {
    let f = Fixture::with_kept_note().await;
    let code = f.handle.restore_code().await.unwrap();
    f.handle.close().await.unwrap();
    custody(&f).delete_device_id().unwrap();
    assert!(matches!(
        reopen(&f)
            .interrupt_after_swap()
            .reset_device(f.directory.id(), "Restored phone", |_| ())
            .await,
        Err(BootstrapError::Cancelled)
    ));
    let decided = f.directory.unfinished_replacement().unwrap().unwrap();
    assert_eq!(decided.by, ReplacedBy::Reset);
    let store = f.directory.id();
    let unfinished = |error: &StoreLockError| matches!(error, StoreLockError::ReplacementUnfinished { store: named, by: ReplacedBy::Reset } if *named == store);
    assert!(matches!(
        reopen(&f).open(store, |_| ()).await,
        Err(CovenError::Lock(error)) if unfinished(&error)
    ));
    assert_eq!(
        f.app.readable_stores().await,
        [StoreInfo {
            id: store,
            name: "Household".into(),
            unfinished: Some(Unfinished::Replacement(ReplacedBy::Reset)),
        }]
    );
    // A restore would commit the code's pair and remove the old copy.
    let path = f.directory.database_path().parent().unwrap().to_owned();
    let files = files_under(&path);
    let device = custody(&f).device_id().unwrap();
    let (_, cancel) = watch::channel(false);
    let refused = reopen(&f)
        .restore_device(
            store,
            &code,
            Some(S3Credentials {
                access_key_id: "member-key".into(),
                secret_access_key: SecretText::new("secret".into()),
            }),
            "Restored phone",
            |_| Ok(()),
            |_| {},
            &cancel,
        )
        .await;
    assert!(
        matches!(&refused, Err(BootstrapError::Directory(BootstrapDirectoryError::Lock(error))) if unfinished(error)),
        "{:?}",
        refused.as_ref().err()
    );
    assert_eq!(files_under(&path), files);
    assert_eq!(custody(&f).device_id().unwrap(), device);
    let handle = reopen(&f).reset_device(store, "Restored phone", |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), Some(decided.reset));
    assert_eq!(notes(&handle).await, ["kept"]);
    assert!(!loading_area(&f).exists());
    handle.close().await.unwrap();
    assert_eq!(f.app.readable_stores().await[0].unfinished, None);
}

/// A reset stopped right after its fresh device registered, before its
/// swap, leaves the store refusing opens and listed as the reset's: the old
/// installation, which history now names as replaced, never opens again to
/// stop on its own replacement. Resuming with nothing from the app finishes
/// it with the fresh device it registered (§19.3).
#[tokio::test]
async fn a_reset_stopped_after_registering_is_finished_by_resuming() {
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let store = f.directory.id();
    assert!(matches!(
        reopen(&f)
            .interrupt_after_registering()
            .reset_device(store, "Restored phone", |_| ())
            .await,
        Err(BootstrapError::Cancelled)
    ));
    let decided = f.directory.unfinished_replacement().unwrap().unwrap();
    assert_eq!(decided.by, ReplacedBy::Reset);
    let unfinished = |error: &StoreLockError| matches!(error, StoreLockError::ReplacementUnfinished { store: named, by: ReplacedBy::Reset } if *named == store);
    assert!(matches!(
        reopen(&f).open(store, |_| ()).await,
        Err(CovenError::Lock(error)) if unfinished(&error)
    ));
    assert_eq!(
        f.app.readable_stores().await[0].unfinished,
        Some(Unfinished::Replacement(ReplacedBy::Reset))
    );
    let (_, cancel) = watch::channel(false);
    let handle = reopen(&f).resume_replacement(store, |_| (), &cancel).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), Some(decided.reset));
    assert_eq!(notes(&handle).await, ["kept"]);
    assert!(!loading_area(&f).exists());
    handle.close().await.unwrap();
    assert!(custody(&f).replacement_record().unwrap().is_none());
    assert_eq!(f.app.readable_stores().await[0].unfinished, None);
}

/// Ana's laptop stopped its reset on Dropbox after registering, and Dropbox
/// now refuses the sign-in the store kept, which can't be refreshed.
/// Finishing the reset asks for a new sign-in with `OAuthError::Reauthorize`
/// and leaves it unfinished. Once she signs in to Dropbox again, finishing it
/// connects through that sign-in, which the store keeps (§19.3).
#[tokio::test]
async fn a_reset_whose_kept_sign_in_is_refused_finishes_after_a_new_one() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
    let config = StorageConfig::Dropbox {
        account_label: None,
        location: coven_storage::DropboxLocation::SharedFolder { namespace_id: "reset".into() },
        folder_label: None,
    };
    let storage = Arc::new(
        MemoryStorage::builder()
            .location(config.clone())
            .clock(clock.clone())
            .transfer_limits(1024 * 1024, 64 * 1024)
            .build()
            .unwrap(),
    );
    let connector = crate::tests::Connector::new(storage.clone());
    let sign_in = crate::tests::SignIn::new().await;
    let reopen = || sign_in.configure(builder(&app, &clock, &connector));
    let directory = crate::tests::closed_store(&app).await;
    let store = directory.id();
    let handle = reopen().open(store, |_| ()).await.unwrap();
    let access = config.oauth_access().unwrap();
    handle.authenticate(access).await.unwrap();
    handle.setup_oauth_storage(config, |_| {}).await.unwrap();
    synced(&handle).await;
    handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('kept','uploaded')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    wait_for_sent(&handle).await;
    handle.close().await.unwrap();
    assert!(matches!(
        reopen().interrupt_after_registering().reset_device(store, "Ana's laptop", |_| ()).await,
        Err(BootstrapError::Cancelled)
    ));
    let decided = directory.unfinished_replacement().unwrap().unwrap();
    let custody = app.store_keychain(store);
    let kept = || {
        let bytes = custody.storage_credentials().unwrap().unwrap();
        match StorageCredentials::decode(bytes.as_bytes()).unwrap() {
            StorageCredentials::OAuth(tokens) => tokens,
            _ => panic!("OAuth credentials"),
        }
    };
    // Without a refresh token, the provider's rejection can't be refreshed.
    let mut refused = kept();
    refused.access_token = SecretText::new("refused-access".into());
    refused.refresh_token = None;
    custody.set_storage_credentials(&StorageCredentials::OAuth(refused).encode().unwrap()).unwrap();
    storage.reject_access_token("refused-access").await;
    let (_, cancel) = watch::channel(false);
    let asked = reopen().resume_replacement(store, |_| (), &cancel).await;
    assert!(
        matches!(
            asked,
            Err(BootstrapError::OAuth(OAuthError::Reauthorize(CloudProvider::Dropbox)))
        ),
        "{asked:?}"
    );
    assert_eq!(directory.unfinished_replacement().unwrap(), Some(decided.clone()));
    let mut signed_in = reopen();
    signed_in.authenticate(access).await.unwrap();
    let new_sign_in = format!("access-{}", sign_in.request_count() - 1);
    let handle = signed_in.resume_replacement(store, |_| (), &cancel).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), Some(decided.reset));
    assert_eq!(notes(&handle).await, ["kept"]);
    handle.close().await.unwrap();
    assert_eq!(kept().access_token.as_str(), new_sign_in);
    assert_eq!(directory.unfinished_replacement().unwrap(), None);
}

/// A connected reset stopped after its record keeps the device name it was
/// given in the keychain. With that entry lost, resuming refuses, as a
/// restore's resume does, and registers nothing: the fresh device is never
/// registered under an empty name.
#[tokio::test]
async fn resuming_a_connected_reset_whose_kept_record_is_lost_is_refused() {
    let f = Fixture::synced().await;
    f.handle.close().await.unwrap();
    let store = f.directory.id();
    assert!(matches!(
        reopen(&f)
            .interrupt_after_registering()
            .reset_device(store, "Restored phone", |_| ())
            .await,
        Err(BootstrapError::Cancelled)
    ));
    custody(&f).delete_replacement_record().unwrap();
    let (_, cancel) = watch::channel(false);
    assert!(matches!(
        reopen(&f).resume_replacement(store, |_| (), &cancel).await,
        Err(BootstrapError::NoUnfinishedReplacement(named)) if named == store
    ));
    assert!(f.directory.unfinished_replacement().unwrap().is_some());
}

/// A reset that fails while its new device loads changes nothing: the store
/// opens as before, and the next reset continues the load (§19.3).
#[tokio::test]
async fn a_reset_failing_while_it_loads_leaves_the_store_as_it_was() {
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap().device_id;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage.hold_next_read(ObjectPath::floor(f.directory.id()), entered, resumed).await;
    let reset = tokio::spawn(reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()));
    entering.await.unwrap();
    f.storage.set_online(false);
    resume.send(()).unwrap();
    assert!(reset.await.unwrap().is_err());
    f.storage.set_online(true);
    assert!(loading_area(&f).exists());
    assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
    assert_eq!(f.directory.settings().unwrap().device_id, old);
    assert_eq!(custody(&f).device_id().unwrap(), Some(old));
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), None);
    assert_eq!(notes(&handle).await, ["kept"]);
    handle.close().await.unwrap();
    let handle = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await.unwrap();
    let reset = handle.device_reset().await.unwrap().unwrap();
    assert_eq!(reset.old_device, old);
    assert_eq!(notes(&handle).await, ["kept"]);
    assert!(!loading_area(&f).exists());
    handle.close().await.unwrap();
}

/// A store that never set up storage has nothing in storage to load, and its
/// creation names the device a reset would replace: the reset is refused with
/// `NoStorage` and changes nothing (§19.3).
#[tokio::test]
async fn a_store_that_never_set_up_storage_refuses_a_reset_and_changes_nothing() {
    let f = Fixture::new().await;
    f.handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('unsent','local')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap();
    let before = f.storage.request_count();
    let refused = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await;
    assert!(
        matches!(refused, Err(BootstrapError::Sync(SyncError::NoStorage))),
        "{:?}",
        refused.map(drop)
    );
    assert_eq!(f.directory.settings().unwrap(), old);
    assert_eq!(custody(&f).device_id().unwrap(), Some(old.device_id));
    assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
    assert_eq!(f.storage.request_count(), before);
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), None);
    assert_eq!(notes(&handle).await, ["unsent"]);
    handle.close().await.unwrap();
}

/// A connected reset carries a cut detection run's record too: the
/// replacement's next detection at the store's bucket cleans up after it
/// (§19.3, §20.7).
#[tokio::test]
async fn a_connected_reset_carries_a_cut_detection_run() {
    let f = Fixture::new().await;
    f.setup().await.unwrap();
    let cut = f.connector.detect(&f.handle, f.storage.config(), true).await;
    f.handle.close().await.unwrap();
    let handle = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await.unwrap();
    let next = f.connector.detect(&handle, f.storage.config(), false).await;
    assert_eq!(next.earlier, [cut.run]);
    handle.close().await.unwrap();
}

#[tokio::test]
async fn a_keychain_without_the_store_refuses_and_names_the_missing_member_keys() {
    let f = Fixture::synced().await;
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap().device_id;
    // Another keychain, as after the app changes its service name: neither the
    // device entry nor the member keys are there, so only a restore continues.
    let renamed = Coven::in_memory(f._root.path().into());
    assert!(matches!(
        builder(&renamed, &f.clock, &f.connector)
            .open(f.directory.id(), |_| ())
            .await,
        Err(CovenError::MemberKeysMissing { store }) if store == f.directory.id()
    ));
    assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
    assert_eq!(f.directory.settings().unwrap().device_id, old);
    // The original keychain still opens the untouched store.
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), None);
    handle.close().await.unwrap();
}

/// Ana replaces Carol's member keys with a pair Carol prepared elsewhere.
/// Carol's laptop still holds the old pair, so resetting it would register a
/// device with keys history no longer binds: the reset refuses before
/// anything moves, every retry refuses the same way, and the store still
/// opens with its keychain unchanged (§19.3).
#[tokio::test]
async fn a_reset_with_replaced_member_keys_refuses_and_changes_nothing() {
    let (network, replaced) = crate::tests::Network::with_keys_replaced().await;
    let crate::tests::KeysReplaced { carol, keys } = replaced;
    let directory = carol.app.store_dir(&carol.store);
    let settings = directory.settings().unwrap();
    let before = held(&carol.app, carol.store);
    let devices = network.devices[0].handle.members().await.unwrap();
    for _ in 0..2 {
        let reset =
            network.reopen(&carol).reset_device(carol.store, "Carol's laptop", |_| ()).await;
        assert!(
            matches!(&reset, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { member: found, .. })) if *found == keys.member),
            "{:?}",
            reset.as_ref().err()
        );
        assert_eq!(directory.unfinished_replacement().unwrap(), None);
        assert_eq!(directory.settings().unwrap(), settings);
        assert!(!directory.database_path().parent().unwrap().join(".coven-replacement").exists());
        assert_eq!(held(&carol.app, carol.store), before);
    }
    // Nothing was registered for a device that cannot count.
    network.sync(0).await;
    assert_eq!(network.devices[0].handle.members().await.unwrap(), devices);
    let handle = network.reopen(&carol).open(carol.store, |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap(), None);
    assert_eq!(handle.device_id(), settings.device_id);
    handle.close().await.unwrap();
    network.close().await;
}

/// A keychain that refuses a read while the reset unlocks its keys fails the
/// call with the keychain's error. The store's files, settings and custody
/// stay as they were, and the store opens as before (§19.3).
#[tokio::test]
async fn a_reset_whose_keychain_read_fails_changes_nothing() {
    for after in 0..3 {
        let f = Fixture::with_kept_note().await;
        f.handle.close().await.unwrap();
        let old = f.directory.settings().unwrap().device_id;
        let path = f.directory.database_path().parent().unwrap().to_owned();
        let files = files_under(&path);
        f.app.fail_keychain_operations_after(&[after]);
        let refused = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await;
        assert!(
            matches!(&refused, Err(BootstrapError::SecureStorage(_) | BootstrapError::Sync(_))),
            "after {after} reads: {:?}",
            refused.as_ref().err()
        );
        assert_eq!(files_under(&path), files, "after {after} reads");
        assert_eq!(f.directory.unfinished_replacement().unwrap(), None);
        assert_eq!(f.directory.settings().unwrap().device_id, old);
        assert_eq!(custody(&f).device_id().unwrap(), Some(old));
        assert!(!loading_area(&f).exists());
        let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
        assert_eq!(handle.device_reset().await.unwrap(), None);
        assert_eq!(notes(&handle).await, ["kept"]);
        handle.close().await.unwrap();
    }
}

/// A reset moves the replaced installation's local state aside whole, the
/// database and every other local entry, and no handle opens it as the
/// store (§19.3).
#[tokio::test]
async fn a_reset_keeps_the_old_installation_whole_for_inspection() {
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap().device_id;
    let path = f.directory.database_path().parent().unwrap().to_owned();
    std::fs::create_dir(path.join("local-sources")).unwrap();
    std::fs::write(path.join("local-sources").join("cover"), b"device-only bytes").unwrap();
    let handle = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await.unwrap();
    assert_eq!(notes(&handle).await, ["kept"]);
    let archive = path.join(format!("discarded-device-{}", old.0));
    assert!(archive.join("store.db").exists());
    assert_eq!(
        std::fs::read(archive.join("local-sources").join("cover")).unwrap(),
        b"device-only bytes"
    );
    assert!(!path.join("local-sources").exists());
    handle.close().await.unwrap();
    // The live store is the new installation; the archive is not a store.
    let handle = reopen(&f).open(f.directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap().unwrap().old_device, old);
    handle.close().await.unwrap();
}

/// A reset whose notice can't be stored fails and hands back no handle, so
/// no working handle hides the discarded installation (§19.3). The reset
/// fails once its replacement is recorded, so the store refuses opens until
/// the next reset finishes it, and the next reset records the notice.
#[tokio::test]
async fn a_reset_whose_notice_cannot_be_stored_returns_no_handle() {
    let f = Fixture::with_kept_note().await;
    f.handle.close().await.unwrap();
    let old = f.directory.settings().unwrap().device_id;
    let failed =
        reopen(&f).fail_device_reset_notice().reset_device(f.directory.id(), "Phone", |_| ()).await;
    assert!(failed.is_err(), "a handle came back");
    let opened = reopen(&f).open(f.directory.id(), |_| ()).await;
    let store = f.directory.id();
    assert!(
        matches!(&opened, Err(CovenError::Lock(StoreLockError::ReplacementUnfinished {
            store: named, by: ReplacedBy::Reset
        })) if *named == store),
        "{:?}",
        opened.map(drop)
    );
    let handle = reopen(&f).reset_device(f.directory.id(), "Phone", |_| ()).await.unwrap();
    assert_eq!(handle.device_reset().await.unwrap().unwrap().old_device, old);
    handle.close().await.unwrap();
}

#[path = "bootstrap_reset_tests/damage.rs"]
mod damage;

/// Carol resets her laptop, and the call fails to send its registration, which
/// stays journaled. Ana removes Carol, the store key rotates, and retention
/// writes a floor past the removal. Resuming fails with `Removed`, removing
/// the record and the new installation, and the old copy is the store again
/// (§13.1, §19.3).
#[tokio::test]
async fn a_reset_whose_member_is_removed_before_a_floor_leaves_the_old_copy() {
    let mut network = crate::tests::Network::new(2).await;
    let laptop = network.devices.remove(1);
    let members = laptop.handle.members().await.unwrap();
    let carol = members.into_iter().find(|member| member.is_self).unwrap().id;
    let laptop = laptop.close().await;
    let store = laptop.store;
    let before = held(&laptop.app, store);
    network.sync(0).await;
    let ana = &network.devices[0].handle;
    let slot = std::num::NonZeroU64::new(ana.applied_slot().await + 1).unwrap();
    laptop
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                ObjectPath::slot(store, slot),
                (coven_storage::StorageFailure::Network, 503),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    let failed = network.reopen(&laptop).reset_device(store, "Carol's laptop", |_| ()).await;
    assert!(
        matches!(failed, Err(BootstrapError::Sync(SyncError::Storage(_)))),
        "{:?}",
        failed.as_ref().err()
    );
    laptop.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let removal = ana.remove_member(&carol).await.unwrap();
    let removal = crate::tests::landed(ana, removal).await;
    for _ in 0..3 {
        network.move_clock(Duration::from_secs(31 * 24 * 60 * 60));
        network.sync(0).await;
    }
    let path = ObjectPath::slot(store, removal.into());
    assert!(
        laptop.storage.status(&path).await.unwrap().is_none(),
        "retention moved the floor past the removal"
    );
    let (_, cancel) = watch::channel(false);
    let resumed = network.reopen(&laptop).resume_replacement(store, |_| (), &cancel).await;
    assert!(
        matches!(
            resumed,
            Err(BootstrapError::Sync(SyncError::Removed(coven_database::Removal::Member)))
        ),
        "{:?}",
        resumed.as_ref().err()
    );
    assert_eq!(laptop.app.store_dir(&store).unfinished_replacement().unwrap(), None);
    assert_eq!(held(&laptop.app, store), before);
    let handle = network.reopen(&laptop).open(store, |_| ()).await.unwrap();
    assert_eq!(handle.device_id(), before.device.unwrap());
    handle.close().await.unwrap();
    network.close().await;
}
