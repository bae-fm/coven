use crate::*;
use coven_crypto::custody::CustodyChoice;
use coven_crypto::custody::Keychain;
use coven_crypto::custody::Passphrase;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::id_source::SequentialIds;
use coven_foundation::network_watch::NetworkWatchError;
use coven_storage::{test_utils::MemoryStorage, Storage};
use std::sync::{Arc, Mutex};

fn fail_publication_sync(
    pending: &coven_foundation::files::BootstrapStore,
) -> Result<(), coven_foundation::files::BootstrapDirectoryError> {
    pending.publish()?;
    Err(coven_foundation::files::DirectoryCreationError::Published {
        id: pending.directory().id(),
        source: std::io::Error::other("injected publication directory sync failure"),
    }
    .into())
}

/// Household, which Ana creates on the test device with her private circle
/// and no other.
fn household() -> super::Asked<fn(MemberId) -> String> {
    super::Asked {
        name: "Household".into(),
        device_name: "Test device".into(),
        person: "Ana".into(),
        circle: |_| "Private".into(),
        circles: vec![],
    }
}

#[tokio::test]
async fn publication_sync_failure_releases_the_store_before_returning() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || {
        app.builder().synced_tables(vec![]).migrations(vec![Migration::addition(
            1,
            "initial content",
            "CREATE TABLE initial_content (value TEXT NOT NULL PRIMARY KEY); \
                 INSERT INTO initial_content VALUES ('Household');",
        )])
    };
    let expected = StoreId(SequentialIds::new().new_id());
    let error = super::create(
        builder().id_source(Arc::new(SequentialIds::new())),
        household(),
        |_, _| Ok(()),
        fail_publication_sync,
    )
    .await
    .unwrap_err();
    let StoreCreationError::PublishedButNotSynced { store, source } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(*store, expected);
    assert!(matches!(source.as_ref(), StoreCreationError::Directory(
        coven_foundation::files::BootstrapDirectoryError::Create(
            coven_foundation::files::DirectoryCreationError::Published { id, source }
        )
    ) if *id == expected && source.to_string() == "injected publication directory sync failure"));
    let identity =
        coven_crypto::custody::KeyringCustody::new(Arc::new(app.store_keychain(expected)));
    let member = Custody::<MemberIdentity>::unlock(&identity).unwrap().unwrap();
    assert_eq!(
        app.readable_stores().await,
        [StoreInfo { id: expected, name: "Household".into(), unfinished: None }]
    );
    let reopened = builder().open(expected, |_| ()).await.unwrap();
    assert_eq!(reopened.store_id(), expected);
    let value: String = reopened
        .read(|context| {
            Ok::<_, CovenError>(context.query_row(
                "SELECT value FROM initial_content",
                [],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(value, "Household");
    assert_eq!(
        Custody::<MemberIdentity>::unlock(&identity).unwrap().unwrap().keys().public_keys(),
        member.keys().public_keys()
    );
    reopened.close().await.unwrap();
    app.discard_store(&app.store_dir(&expected), |_| ()).await.unwrap();
    assert!(app.stores().await.unwrap().is_empty());
    drop(error);
}

struct ClosingIdentity {
    keys: Mutex<Option<MemberIdentity>>,
    closing: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Custody<MemberIdentity> for ClosingIdentity {
    fn unlock(&self) -> Result<Option<MemberIdentity>, KeyError> {
        Ok(self.keys.lock().unwrap().clone())
    }

    fn persist(&self, identity: &MemberIdentity) -> Result<(), KeyError> {
        *self.keys.lock().unwrap() = Some(identity.clone());
        Ok(())
    }

    fn forget(&self) -> Result<(), KeyError> {
        panic!("publication failure must not roll back identity custody")
    }

    fn close(&self) {
        self.closing.notify_one();
        self.release.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        self.keys.lock().unwrap().take();
    }
}

#[tokio::test]
async fn publication_sync_failure_waits_for_close_and_releases_session_custody() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let expected = StoreId(SequentialIds::new().new_id());
    let (release, wait) = std::sync::mpsc::channel();
    let identity = Arc::new(ClosingIdentity {
        keys: Mutex::new(None),
        closing: tokio::sync::Notify::new(),
        release: Mutex::new(wait),
    });
    let creation = tokio::spawn(super::create(
        app.builder()
            .id_source(Arc::new(SequentialIds::new()))
            .synced_tables(vec![])
            .migrations(vec![])
            .identity_custody(CustodyChoice::Custom(identity.clone())),
        household(),
        |_, _| Ok(()),
        fail_publication_sync,
    ));
    tokio::time::timeout(HANG_GUARD, identity.closing.notified()).await.unwrap();
    assert!(!creation.is_finished(), "creation returned before custody closed");
    assert!(identity.keys.lock().unwrap().is_some());
    release.send(()).unwrap();
    let error = creation.await.unwrap().unwrap_err();
    assert!(matches!(
        &error,
        StoreCreationError::PublishedButNotSynced { store, .. } if *store == expected
    ));
    assert!(identity.keys.lock().unwrap().is_none());
    assert_eq!(Arc::strong_count(&identity), 1, "creation retained custody");
    app.discard_store(&app.store_dir(&expected), |_| ()).await.unwrap();
    assert!(app.stores().await.unwrap().is_empty());
    drop(error);
}

async fn creation_initializes_an_identity_custody(
    custody: CustodyChoice<coven_crypto::MemberIdentity>,
) {
    let persisted = !matches!(custody, CustodyChoice::InMemory);
    let passphrase = matches!(custody, CustodyChoice::Passphrase(_));
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let builder = || {
        app.builder().synced_tables(vec![]).migrations(vec![]).storage_connector(storage.clone())
    };
    let handle = builder()
        .identity_custody(custody)
        .create_store("Created", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let id = handle.store_id();
    assert_eq!(
        app.readable_stores().await,
        [StoreInfo { id, name: "Created".into(), unfinished: None }]
    );
    handle
        .setup_s3_storage(storage.config(), "key".into(), SecretText::new("secret".into()), |_| {})
        .await
        .unwrap();
    let code = handle.restore_code().await.unwrap();
    assert_eq!(coven_sync::read_restore_code(&code).unwrap().store, id);
    handle.close().await.unwrap();
    if persisted {
        let custody = if passphrase {
            CustodyChoice::Passphrase(Passphrase::new("member password".into()))
        } else {
            CustodyChoice::Keyring
        };
        let reopened = builder().identity_custody(custody).open(id, |_| ()).await.unwrap();
        assert_eq!(reopened.restore_code().await.unwrap(), code);
        reopened.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    creation_initializes_an_identity_custody;
    creation_initializes_the_keyrings_identity_custody_before_setup(CustodyChoice::Keyring);
    creation_initializes_an_in_memory_identity_custody_before_setup(CustodyChoice::InMemory);
    creation_initializes_a_passphrases_identity_custody_before_setup(
        CustodyChoice::Passphrase(Passphrase::new("member password".into()))
    );
}

struct FailAfterIdentity {
    keychain: Arc<Keychain>,
    identity: Mutex<Option<MemberIdentity>>,
    fail_cleanup: bool,
}
impl Custody<MemberIdentity> for FailAfterIdentity {
    fn unlock(&self) -> Result<Option<MemberIdentity>, KeyError> {
        Ok(self.identity.lock().unwrap().clone())
    }
    fn persist(&self, identity: &MemberIdentity) -> Result<(), KeyError> {
        *self.identity.lock().unwrap() = Some(identity.clone());
        self.keychain.fail_next_operation();
        Ok(())
    }
    fn forget(&self) -> Result<(), KeyError> {
        if self.fail_cleanup {
            return Err(KeyError::PassphraseAuthentication);
        }
        self.identity.lock().unwrap().take();
        Ok(())
    }
    fn close(&self) {}
}

async fn a_failure_after_identity_creation_exposes_no_store(fail_cleanup: bool) {
    let root = tempfile::tempdir().unwrap();
    let keychain = Keychain::in_memory("creation-failure").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let identity = Arc::new(FailAfterIdentity {
        keychain: keychain.clone(),
        identity: Mutex::new(None),
        fail_cleanup,
    });
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let expected = StoreId(SequentialIds::new().new_id());
    let error = builder()
        .id_source(Arc::new(SequentialIds::new()))
        .identity_custody(CustodyChoice::Custom(identity.clone()))
        .create_store("Refused", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap_err();
    if fail_cleanup {
        assert!(matches!(error, StoreCreationError::Cleanup { operation, cleanup }
                if matches!(*operation, StoreCreationError::Store(CovenError::Key(_)))
                    && matches!(*cleanup, StoreCreationError::Store(CovenError::Key(KeyError::PassphraseAuthentication)))));
    } else {
        assert!(matches!(error, StoreCreationError::Store(CovenError::Key(_))), "{error:?}");
        assert!(identity.identity.lock().unwrap().is_none());
    }
    assert!(app.stores().await.unwrap().is_empty());
    assert!(!app.store_dir(&expected).database_path().exists());
    assert!(builder().open(expected, |_| ()).await.is_err());
    assert!(coven_crypto::custody::StoreKeychain::new(keychain, expected)
        .device_id()
        .unwrap()
        .is_none());
}

coven_foundation::test_cases! {
    tokio::test;
    a_failure_after_identity_creation_exposes_no_store;
    a_failure_after_identity_creation_never_exposes_an_incomplete_store(false);
    a_failure_whose_cleanup_fails_never_exposes_an_incomplete_store(true);
}

/// The cleanup half of a creation whose close failed: the connection SQLite
/// wouldn't close, as sync reports it.
fn assert_writer_refused_to_close(cleanup: &StoreCreationError) {
    let StoreCreationError::Sync(SyncError::Database(DbError::Closing { failures })) = cleanup
    else {
        panic!("closing failed, not {cleanup:?}");
    };
    assert_eq!(failures.len(), 1, "{failures:?}");
}

/// Creation fails after saving the identity, and SQLite won't close the
/// store. Both causes remain (E1), and what creation made is still undone,
/// but for the files Windows can't remove while SQLite holds them open.
#[tokio::test]
async fn a_close_failing_in_a_failed_creation_keeps_both_causes_and_leaves_no_store() {
    let root = tempfile::tempdir().unwrap();
    let keychain = Keychain::in_memory("creation-close").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let identity = Arc::new(FailAfterIdentity {
        keychain: keychain.clone(),
        identity: Mutex::new(None),
        fail_cleanup: false,
    });
    let expected = StoreId(SequentialIds::new().new_id());
    let error = app
        .builder()
        .synced_tables(vec![])
        .migrations(vec![])
        .id_source(Arc::new(SequentialIds::new()))
        .identity_custody(CustodyChoice::Custom(identity.clone()))
        .refuse_database_close()
        .create_store("Refused", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap_err();
    // The connection SQLite wouldn't close keeps its files open, and Windows
    // won't move a directory holding an open file: there removing the
    // unpublished store fails at its first step, moving it to its deletion
    // name, so its files stay where they are, still unpublished, and that
    // failure is a third cause.
    #[cfg(windows)]
    let error = match error {
        StoreCreationError::Cleanup { operation, cleanup } => {
            assert!(matches!(*cleanup, StoreCreationError::Directory(_)), "{cleanup:?}");
            *operation
        }
        error => panic!("the removal's failure too, not {error:?}"),
    };
    let StoreCreationError::Cleanup { operation, cleanup } = &error else {
        panic!("both causes, not {error:?}");
    };
    assert!(matches!(**operation, StoreCreationError::Store(CovenError::Key(_))), "{operation:?}");
    assert_writer_refused_to_close(cleanup);
    assert!(identity.identity.lock().unwrap().is_none());
    assert!(app.stores().await.unwrap().is_empty());
    assert_eq!(app.store_dir(&expected).database_path().exists(), cfg!(windows));
}

/// Publishing's directory sync fails, and SQLite won't close the published
/// store. The error still names the store and keeps both causes (E1), and
/// the store opens.
#[tokio::test]
async fn a_close_failing_after_a_published_store_keeps_both_causes_and_the_store() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let expected = StoreId(SequentialIds::new().new_id());
    let error = super::create(
        builder().id_source(Arc::new(SequentialIds::new())).refuse_database_close(),
        household(),
        |_, _| Ok(()),
        fail_publication_sync,
    )
    .await
    .unwrap_err();
    let StoreCreationError::PublishedButNotSynced { store, source } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(*store, expected);
    let StoreCreationError::Cleanup { operation, cleanup } = source.as_ref() else {
        panic!("both causes, not {source:?}");
    };
    assert!(matches!(**operation, StoreCreationError::Directory(_)), "{operation:?}");
    assert_writer_refused_to_close(cleanup);
    builder().open(expected, |_| ()).await.unwrap().close().await.unwrap();
}

/// The platform refuses the network watch. Creating fails and leaves no
/// store; opening fails and leaves the store as it was, so it opens once
/// the platform allows the watch (E1, E5).
#[tokio::test]
async fn a_refused_network_watch_fails_creating_and_opening_and_changes_no_store() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let refused = NetworkWatchError::MonitorUnavailable;
    let error = builder()
        .refuse_network_watch(refused.clone())
        .create_store("Refused", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            StoreCreationError::Store(CovenError::NetworkWatch(
                NetworkWatchError::MonitorUnavailable
            ))
        ),
        "{error:?}"
    );
    assert!(app.stores().await.unwrap().is_empty());
    let handle = builder()
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let store = handle.store_id();
    handle.close().await.unwrap();
    let error = builder().refuse_network_watch(refused).open(store, |_| ()).await.err().unwrap();
    assert!(
        matches!(error, CovenError::NetworkWatch(NetworkWatchError::MonitorUnavailable)),
        "{error:?}"
    );
    builder().open(store, |_| ()).await.unwrap().close().await.unwrap();
}

/// A crash during a save left a temporary copy in the store's folder.
/// Opening removes it and leaves the store's own files. One it can't remove,
/// here a folder under such a name, fails the open and stays (Appendix C.3).
#[tokio::test]
async fn opening_removes_what_unfinished_writes_left_or_fails() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let handle = builder()
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let store = handle.store_id();
    handle.close().await.unwrap();
    let directory = app.store_dir(&store);
    let file = directory.owned_file(coven_foundation::files::StoreFile::StoreKeys);
    let copy = file.leave_temporary(b"sealed keys");
    let settings = directory.settings().unwrap();
    builder().open(store, |_| ()).await.unwrap().close().await.unwrap();
    assert!(!copy.exists());
    assert_eq!(directory.settings().unwrap(), settings);
    let stuck = copy.with_file_name(".coven-write-stuck");
    std::fs::create_dir(&stuck).unwrap();
    assert!(builder().open(store, |_| ()).await.is_err());
    assert!(stuck.exists());
    std::fs::remove_dir(&stuck).unwrap();
    builder().open(store, |_| ()).await.unwrap().close().await.unwrap();
}

#[tokio::test]
async fn creation_does_not_replace_an_existing_custom_identity() {
    let root = tempfile::tempdir().unwrap();
    let keychain = Keychain::in_memory("creation-existing").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let existing = MemberIdentity::generate(MemberId(UuidIds.new_id())).unwrap();
    let identity = Arc::new(FailAfterIdentity {
        keychain: keychain.clone(),
        identity: Mutex::new(Some(existing.clone())),
        fail_cleanup: false,
    });
    let error = app
        .builder()
        .synced_tables(vec![])
        .migrations(vec![])
        .identity_custody(CustodyChoice::Custom(identity.clone()))
        .create_store("Refused", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap_err();
    assert!(matches!(error, StoreCreationError::Identity(IdentityError::AlreadyInitialized)));
    assert_eq!(
        identity.identity.lock().unwrap().as_ref().unwrap().keys().public_keys(),
        existing.keys().public_keys()
    );
    assert!(app.stores().await.unwrap().is_empty());
}

/// Creation's publish step panics before it removes the marker. The store
/// was never published, so creation undoes its custody as after any failure
/// before publication: no store, no member identity, no device id (E15).
#[tokio::test]
async fn a_panic_before_publication_undoes_the_stores_custody() {
    let root = tempfile::tempdir().unwrap();
    let keychain = Keychain::in_memory("creation-panic").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let expected = StoreId(SequentialIds::new().new_id());
    let error = super::create(
        app.builder()
            .id_source(Arc::new(SequentialIds::new()))
            .synced_tables(vec![])
            .migrations(vec![]),
        household(),
        |_, _| Ok(()),
        |_pending: &coven_foundation::files::BootstrapStore| panic!("the marker is held open"),
    )
    .await
    .unwrap_err();
    let StoreCreationError::Bug(bug) = &error else { panic!("{error:?}") };
    assert_eq!(bug.message, "the marker is held open");
    assert!(app.stores().await.unwrap().is_empty());
    assert!(!app.store_dir(&expected).database_path().exists());
    let store_keychain = Arc::new(coven_crypto::custody::StoreKeychain::new(keychain, expected));
    assert!(store_keychain.device_id().unwrap().is_none());
    let identity = coven_crypto::custody::KeyringCustody::new(store_keychain);
    assert!(Custody::<MemberIdentity>::unlock(&identity).unwrap().is_none());
}

/// Creation's publish step panics after it removed the marker: the store
/// is published, so creation keeps its custody and says so, as when
/// syncing the directory fails after publication (E15).
#[tokio::test]
async fn a_panic_after_publication_keeps_the_published_store() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let expected = StoreId(SequentialIds::new().new_id());
    let error = super::create(
        builder().id_source(Arc::new(SequentialIds::new())),
        household(),
        |_, _| Ok(()),
        |pending: &coven_foundation::files::BootstrapStore| {
            pending.publish()?;
            panic!("the directory's sync is lost")
        },
    )
    .await
    .unwrap_err();
    let StoreCreationError::PublishedButNotSynced { store, source } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(*store, expected);
    assert!(
        matches!(source.as_ref(), StoreCreationError::Bug(bug) if bug.message == "the directory's sync is lost"),
        "{source:?}"
    );
    assert_eq!(
        app.readable_stores().await,
        [StoreInfo { id: expected, name: "Household".into(), unfinished: None }]
    );
    let reopened = builder().open(expected, |_| ()).await.unwrap();
    reopened.close().await.unwrap();
    app.discard_store(&app.store_dir(&expected), |_| ()).await.unwrap();
}

/// An identity custody whose persist reports that it started and waits for
/// the test, then stores the identity or fails.
struct HeldIdentity {
    keys: Mutex<Option<MemberIdentity>>,
    started: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    fail: bool,
    forgotten: std::sync::atomic::AtomicBool,
    closed: tokio::sync::Notify,
}

impl Custody<MemberIdentity> for HeldIdentity {
    fn unlock(&self) -> Result<Option<MemberIdentity>, KeyError> {
        Ok(self.keys.lock().unwrap().clone())
    }
    fn persist(&self, identity: &MemberIdentity) -> Result<(), KeyError> {
        self.started.notify_one();
        self.release.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        if self.fail {
            return Err(KeyError::PassphraseAuthentication);
        }
        *self.keys.lock().unwrap() = Some(identity.clone());
        Ok(())
    }
    fn forget(&self) -> Result<(), KeyError> {
        self.keys.lock().unwrap().take();
        self.forgotten.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn close(&self) {
        self.closed.notify_one();
    }
}

/// The app drops the creation future while the member's custody is being
/// written. Creation runs to its end anyway: it publishes the whole store, or
/// undoes what it wrote (E1).
async fn dropping_the_creation_future_still_finishes_it(fail: bool) {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let (release, wait) = std::sync::mpsc::channel();
    let identity = Arc::new(HeldIdentity {
        keys: Mutex::new(None),
        started: tokio::sync::Notify::new(),
        release: Mutex::new(wait),
        fail,
        forgotten: std::sync::atomic::AtomicBool::new(false),
        closed: tokio::sync::Notify::new(),
    });
    let builder = || app.builder().synced_tables(vec![]).migrations(vec![]);
    let creation = builder()
        .identity_custody(CustodyChoice::Custom(identity.clone()))
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()));
    tokio::select! {
        _ = creation => panic!("creation returned while its custody was held"),
        () = identity.started.notified() => {}
    }
    release.send(()).unwrap();
    // Creation ends by closing the custody session, whether it published
    // the store or undid it.
    tokio::time::timeout(HANG_GUARD, identity.closed.notified()).await.unwrap();
    if fail {
        assert!(identity.forgotten.load(std::sync::atomic::Ordering::SeqCst));
        assert!(identity.keys.lock().unwrap().is_none());
        assert!(app.stores().await.unwrap().is_empty());
    } else {
        let listed = app.stores().await.unwrap();
        let [ListedStore::Readable(info)] = listed.as_slice() else {
            panic!("the finished creation lists one store")
        };
        assert_eq!(info.name, "Household");
        let reopened = builder()
            .identity_custody(CustodyChoice::Custom(identity.clone()))
            .open(info.id, |_| ())
            .await
            .unwrap();
        reopened.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    dropping_the_creation_future_still_finishes_it;
    dropping_the_creation_future_still_finishes_creating_the_store(false);
    dropping_the_creation_future_still_finishes_undoing_the_store(true);
}

fn notes(app: &Coven) -> CovenBuilder {
    app.builder().synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)]).migrations(
        vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
        )],
    )
}

/// Ana makes Household on her laptop, offline. From that moment she is its
/// admin and her laptop its device, with no access recorded until storage is
/// set up, and a write she makes reads through slot 1 (§10.3, §7.1).
#[tokio::test]
async fn a_created_store_has_its_creator_as_admin_and_its_writes_read_through_slot_1() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let handle = notes(&app)
        .create_store("Household", "Ana's laptop", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();

    let members = handle.members().await.unwrap();
    assert_eq!(members.len(), 1, "{members:?}");
    assert!(members[0].is_self);
    assert_eq!(members[0].role, MemberRole::Admin);
    assert_eq!(members[0].access, None);
    let devices: Vec<_> = members[0].devices.iter().map(|d| (d.name.as_str(), d.is_self)).collect();
    assert_eq!(devices, [("Ana's laptop", true)]);
    assert_eq!(handle.store_name().await.unwrap(), "Household");

    handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('a','first')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let headers = handle.test_database().waiting_snapshot_headers().await.unwrap();
    let reads: Vec<u64> = headers.iter().map(|header| header.header.read_through).collect();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|read| *read == 1), "{reads:?}");
    handle.close().await.unwrap();
}

/// Store key custody that refuses to keep the first key.
struct RefusesKeys;

impl Custody<StoreKeyring> for RefusesKeys {
    fn unlock(&self) -> Result<Option<StoreKeyring>, KeyError> {
        Ok(None)
    }
    fn persist(&self, _: &StoreKeyring) -> Result<(), KeyError> {
        Err(KeyError::PassphraseAuthentication)
    }
    fn forget(&self) -> Result<(), KeyError> {
        Ok(())
    }
    fn close(&self) {}
}

/// Custody that won't keep the first store key fails creation: no store is
/// visible, and the member identity and device id creation had kept are gone
/// (§10.3, §12.4).
#[tokio::test]
async fn a_store_key_custody_refuses_leaves_no_store_and_no_custody_entries() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let error = notes(&app)
        .key_custody(CustodyChoice::Custom(Arc::new(RefusesKeys)))
        .create_store("Household", "Ana's laptop", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .map(drop)
        .unwrap_err();
    assert!(matches!(error, StoreCreationError::Store(CovenError::Key(_))), "{error:?}");
    assert!(app.stores().await.unwrap().is_empty());
    assert!(app.readable_stores().await.is_empty());
}

/// Before Set up storage the store has no kind of access an invite may grant:
/// making an invite fails with `NoStorage` and journals nothing (§10.3).
#[tokio::test]
async fn an_invite_before_storage_is_set_up_fails_with_no_storage_and_journals_nothing() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let handle = notes(&app)
        .create_store("Household", "Ana's laptop", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let made = handle
        .create_invite(
            MemberRole::Member,
            InviteAccess::ProviderAccount { email: "ben@example.org".into() },
            InviteLifetime::SevenDays,
            "Ana".into(),
        )
        .await;
    assert!(matches!(made, Err(SyncError::NoStorage)), "{made:?}");
    let journaled: i64 = handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT count(*) FROM coven_operations",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(journaled, 0);
    handle.close().await.unwrap();
}

fn circle_notes(app: &Coven) -> CovenBuilder {
    app.builder()
        .id_source(Arc::new(SequentialIds::new()))
        .synced_tables(vec![
            SyncedTable::new("circle_notes", RowIdentity::IndependentUuid).audience_column("audience")
        ])
        .migrations(vec![Migration::addition(
            1,
            "circle_notes",
            "CREATE TABLE circle_notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,audience TEXT NOT NULL)",
        )])
}

/// Ana's first write makes the first row of a circle it asked for as the
/// store is created: slot 1 makes that circle beside her private one, both
/// are listed inside the write, the row goes into the one asked for, the
/// write reads through slot 1, and no operation is journaled for the circles
/// (§10.3).
#[tokio::test]
async fn a_creating_write_writes_into_the_circles_slot_1_made() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let inside = seen.clone();
    let handle = circle_notes(&app)
        .create_store(
            "Household",
            "Ana's laptop",
            "Ana",
            |_| "Private".into(),
            &["Shared"],
            move |write, circles| {
                let listed: Vec<(CircleId, String)> = write.query(
                    "SELECT circle,name FROM coven_circles ORDER BY name",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                *inside.lock().unwrap() = listed;
                write.execute(
                "INSERT INTO circle_notes VALUES('00000000-0000-4000-8000-000000000001','mine',?1)",
                [circles[0].to_string()],
            )?;
                Ok(())
            },
        )
        .await
        .unwrap();

    let circles = handle.circles().list().await.unwrap();
    let names: Vec<_> = circles.iter().map(|circle| circle.name.as_str()).collect();
    assert_eq!(names, ["Private", "Shared"]);
    let listed = seen.lock().unwrap().clone();
    assert_eq!(
        listed.iter().map(|(_, name)| name.as_str()).collect::<Vec<_>>(),
        ["Private", "Shared"]
    );
    let shared = listed[1].0;
    let (row, audience, operations): (String, String, i64) = handle
        .read(|sql| {
            Ok::<_, CovenError>((
                sql.query_row("SELECT title FROM circle_notes", [], |r| r.get(0))?,
                sql.query_row("SELECT audience FROM circle_notes", [], |r| r.get(0))?,
                sql.query_row("SELECT count(*) FROM coven_operations", [], |r| r.get(0))?,
            ))
        })
        .await
        .unwrap();
    assert_eq!((row.as_str(), audience.as_str()), ("mine", shared.to_string().as_str()));
    assert_eq!(operations, 0);
    let members = handle.circles().members(shared).await.unwrap();
    assert_eq!(members.len(), 1);
    assert!(members[0].is_self);
    let headers = handle.test_database().waiting_snapshot_headers().await.unwrap();
    let reads: Vec<u64> = headers.iter().map(|header| header.header.read_through).collect();
    assert_eq!(reads, [1]);
    handle.close().await.unwrap();
}

/// Slot 1 records Ana's name and her private circle, which `create_store`
/// names from the member id coven makes for her, and applying it runs the
/// app's joining write on her laptop, as an admission's application does on
/// a joiner's phone: her profile is in the store before it is visible, queued
/// as a write that reads through slot 1 (§10.3, §13.2).
#[tokio::test]
async fn creation_runs_the_joining_write_with_the_creators_facts() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let handle = app
        .builder()
        .id_source(Arc::new(SequentialIds::new()))
        .synced_tables(vec![SyncedTable::new("profiles", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "profiles",
            "CREATE TABLE profiles(id TEXT PRIMARY KEY NOT NULL,name TEXT,circle TEXT NOT NULL)",
        )])
        .joining_write(|sql, joining| {
            sql.execute(
                "INSERT INTO profiles VALUES(?1,?2,?3)",
                (joining.member.to_string(), joining.person.clone(), joining.circle.to_string()),
            )?;
            Ok(())
        })
        .create_store(
            "Household",
            "Ana's laptop",
            "Ana",
            |member| format!("person:{member}"),
            &["Shared"],
            |_, _| Ok(()),
        )
        .await
        .unwrap();

    let ana = handle.members().await.unwrap().into_iter().find(|member| member.is_self).unwrap();
    let circles = handle.circles().list().await.unwrap();
    let private = circles.iter().find(|circle| circle.name == format!("person:{}", ana.id));
    let private = private.expect("slot 1 made Ana's private circle").id;
    let members = handle.circles().members(private).await.unwrap();
    assert_eq!(members.len(), 1);
    assert!(members[0].is_self);
    let profiles: Vec<(String, String, String)> = handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query("SELECT id,name,circle FROM profiles", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?)
        })
        .await
        .unwrap();
    assert_eq!(profiles, [(ana.id.to_string(), "Ana".to_owned(), private.to_string())]);
    let headers = handle.test_database().waiting_snapshot_headers().await.unwrap();
    let reads: Vec<u64> = headers.iter().map(|header| header.header.read_through).collect();
    assert_eq!(reads, [1]);
    handle.close().await.unwrap();
}

/// Assert that a failed creation left no store in `stores()` and nothing in
/// custody: no member identity, device id or key, circle keys included
/// (§10.3, §12.4). `app`'s builder is [`circle_notes`], whose ids name the
/// store.
async fn assert_nothing_made(app: &Coven, error: &StoreCreationError) {
    use coven_crypto::custody::KeyringCustody;
    let expected = StoreId(SequentialIds::new().new_id());
    assert!(app.stores().await.unwrap().is_empty(), "{error:?}");
    assert!(app.readable_stores().await.is_empty());
    let keychain = Arc::new(app.store_keychain(expected));
    let identity: KeyringCustody<MemberIdentity> = KeyringCustody::new(keychain.clone());
    let keys: KeyringCustody<StoreKeyring> = KeyringCustody::new(keychain.clone());
    assert!(identity.unlock().unwrap().is_none());
    assert!(keys.unlock().unwrap().is_none());
    assert!(keychain.device_id().unwrap().is_none());
}

/// A creating write that fails leaves no store and nothing in custody.
#[tokio::test]
async fn a_creating_write_that_fails_leaves_no_store_and_no_custody() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let error = circle_notes(&app)
        .create_store(
            "Household",
            "Ana's laptop",
            "Ana",
            |_| "Private".into(),
            &["Shared"],
            |write, circles| {
                write.execute(
                    "INSERT INTO circle_notes VALUES('00000000-0000-4000-8000-000000000001','mine',?1)",
                    [circles[0].to_string()],
                )?;
                write.execute_batch("INSERT INTO no_such_table VALUES(1)")?;
                Ok(())
            },
        )
        .await
        .map(drop)
        .unwrap_err();
    assert_nothing_made(&app, &error).await;
}

/// A name the format refuses.
const REFUSED_NAME: &str = "bad\0name";

/// A name the format refuses fails the creation, whose write would succeed,
/// and leaves no store and nothing in custody.
async fn a_refused_name_makes_nothing(person: &str, private: &'static str, circle: &str) {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let error = circle_notes(&app)
        .create_store(
            "Household",
            "Ana's laptop",
            person,
            move |_| private.to_owned(),
            &[circle],
            |_, _| Ok(()),
        )
        .await
        .map(drop)
        .unwrap_err();
    assert_nothing_made(&app, &error).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_name_makes_nothing;
    a_refused_circle_name_leaves_no_store_and_no_custody("Ana", "Private", REFUSED_NAME);
    a_refused_creator_name_leaves_no_store_and_no_custody(REFUSED_NAME, "Private", "Shared");
    a_refused_private_circle_name_leaves_no_store_and_no_custody("Ana", REFUSED_NAME, "Shared");
}
