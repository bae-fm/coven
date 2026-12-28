use crate::*;
use coven_crypto::custody::CustodyChoice;
use coven_crypto::custody::{KeyringCustody, StoreKeychain};
use coven_database::DatabaseBuilder;
use coven_database::Namespace;
use coven_database::OpenStep;
use coven_foundation::clock::FixedClock;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::BootstrapDirectoryError;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::progress::Progress;
use coven_storage::StorageFailure;
use coven_storage::{test_utils::MemoryStorage, Storage};
use coven_sync::EntryTarget;
use coven_sync::OperationRejection;
use coven_sync::PendingRecord;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

fn tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("attachments", RowIdentity::SharedKey)
        .file_column(FileColumn::new("file"))]
}

fn namespaces() -> Vec<Namespace> {
    vec![Namespace::new("attachments", Provenance::AppProvided, 1 << 30)]
}

fn migrations() -> Vec<Migration> {
    vec![Migration::addition(
        1,
        "attachments",
        "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
    )]
}

/// Opening tells the app each step it runs, on the task that awaits it, so
/// the callback needn't be sendable: Ana's app adds its first table to the
/// Household store, and the open that runs that migration says so last.
#[tokio::test]
async fn opening_reports_its_steps_to_the_app() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let directory = crate::tests::closed_store(&app).await;
    let seen = std::cell::RefCell::new(Vec::new());
    let handle = app
        .builder()
        .synced_tables(tables())
        .namespaces(namespaces())
        .migrations(migrations())
        .open(directory.id(), |progress| seen.borrow_mut().push(progress))
        .await
        .unwrap();
    handle.close().await.unwrap();
    let seen = seen.into_inner();
    assert_eq!(
        seen.last(),
        Some(&Progress { step: OpenStep::Migrating, done: 1, total: 1 }),
        "{seen:?}"
    );
}

#[tokio::test]
async fn app_reopening_resumes_operations_and_files_using_one_storage_capability() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let ids = Arc::new(UuidIds);
    let directory = app.create_closed_store("Household", ids.clone()).await.unwrap();
    let clock = Arc::new(FixedClock::new(UNIX_EPOCH));
    let storage = Arc::new(
        MemoryStorage::builder()
            .clock(clock.clone())
            .transfer_limits(65536, 65536)
            .build()
            .unwrap(),
    );
    let scoped = Arc::new(StoreKeychain::new(app.builder().keychain().unwrap(), directory.id()));
    let identity = Arc::new(KeyringCustody::<MemberIdentity>::new(scoped.clone()));
    // The identity creation made is the store's creator.
    let member = identity.unlock().unwrap().unwrap();
    let keys = Arc::new(KeyringCustody::<StoreKeyring>::new(scoped));
    let open = || {
        app.builder()
            .synced_tables(tables())
            .namespaces(namespaces())
            .migrations(migrations())
            .key_custody(CustodyChoice::Custom(keys.clone()))
            .identity_custody(CustodyChoice::Custom(identity.clone()))
            .clock(clock.clone())
            .storage_connector(storage.clone())
    };
    let handle = open().open(directory.id(), |_| ()).await.unwrap();
    handle
        .setup_s3_storage(
            storage.config(),
            "owner-key".into(),
            SecretText::new("secret".into()),
            |_| {},
        )
        .await
        .unwrap();
    handle.close().await.unwrap();
    let handle = open().open(directory.id(), |_| ()).await.unwrap();
    handle.set_uploads_paused(true).await.unwrap();
    let staged = handle
        .test_staged_write(
            |batch| {
                Ok::<_, CovenError>(batch.put_file(
                    "attachments",
                    vec![42; 200_000],
                    crate::Place::Cloud,
                ))
            },
            |sql, file| {
                sql.execute("INSERT INTO attachments(id,file) VALUES('shared',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let local = handle.file_ref(staged).await.unwrap();
    let queued = handle
        .read(|sql| {
            Ok::<_, CovenError>(
                sql.query("SELECT file FROM coven_uploads", [], |r| r.get::<_, FileId>(0))?,
            )
        })
        .await
        .unwrap();
    assert_eq!(queued, [local.id()]);
    let members = handle.members().await.unwrap();
    assert_eq!(members.len(), 1);
    assert!(members[0].is_self);
    // With no connection, the write still journals the circle (§11.1).
    let (interrupted, _) = handle.circles().create("Interrupted").await.unwrap();
    handle.close().await.unwrap();
    let handle = open().open(directory.id(), |_| ()).await.unwrap();
    handle.unlock_store_key().await.unwrap();
    // Sync starts with its passes held, so the uploads run first.
    handle.test_hold_passes(true).await;
    handle.start_sync().await.unwrap();
    // The pause setting survived reopening; the app resumes uploads.
    assert!(handle.uploads().await.unwrap().paused);
    handle.set_uploads_paused(false).await.unwrap();
    let mut uploads: crate::LiveQuery<_, crate::CovenError> = handle.subscribe(
        coven_database::test_utils::LiveSql::of("SELECT count(*) FROM coven_uploads", |r| {
            r.get::<_, i64>(0)
        })
        .one(),
    );
    tokio::time::timeout(HANG_GUARD, async {
        while uploads.next_inline().await.expect("the live query answers").unwrap() != 0 {}
    })
    .await
    .unwrap();
    // No attempt left a record about its file.
    assert!(handle.pending().await.unwrap().iter().all(|record| !matches!(
        record.subject,
        PendingSubject::Upload { .. } | PendingSubject::Download { .. }
    )));
    // Upload completion switched the file to the cloud under the same id,
    // so the reference taken before upload reads it from the cache or
    // storage.
    assert_eq!(
        handle.read_file(&local, &crate::FileLease::for_test().await).await.unwrap(),
        vec![42; 200_000]
    );
    let file = handle.file_ref(staged).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the file");
    };
    let path = location.path(directory.id());
    let reads = storage.reads().await.len();
    let stream = handle.open_file_stream(&file, &crate::FileLease::for_test().await).await.unwrap();
    assert_eq!(stream.read_at(70_000, 37).await.unwrap(), vec![42; 37]);
    assert!(storage.reads().await[reads..].iter().all(|(read, _, _)| read != &path));
    assert!(matches!(
        handle.retry_pending_operation(OperationId(-1)).await,
        Err(OperationError::NotPending(OperationId(-1)))
    ));
    // A pass resumes the interrupted circle's journaled operation. The
    // clock moves, so that pass's end moves the last synced time.
    clock.set(clock.now() + std::time::Duration::from_secs(1));
    let mut status = handle.test_sync_status();
    handle.test_hold_passes(false).await;
    status.wait_for(|s| s.last_synced >= Some(clock.now())).await;
    let circles = handle.circles().list().await.unwrap();
    let circle = circles.iter().find(|circle| circle.id == interrupted).expect("the circle");
    assert_eq!(circle.name, "Interrupted");
    crate::tests::landed(&handle, handle.circles().rename(circle.id, "Family").await.unwrap())
        .await;
    assert!(handle.circles().members(circle.id).await.unwrap()[0].is_self);
    let outsider = MemberId(uuid::Uuid::from_u128(0x0e));
    // A member the applied slots don't name is journaled; the pass that
    // reads on finds no such member.
    let added = handle.circles().add_member(circle.id, &outsider).await.unwrap();
    assert!(matches!(
        crate::tests::outcome::<ChangeOutcome>(&handle, added).await,
        ChangeOutcome::Rejected(OperationRejection::TargetGone(EntryTarget::Member(id))) if id == outsider
    ));
    let invite = crate::tests::invite(
        &handle,
        MemberRole::Member,
        InviteAccess::S3AccessKey {
            access_key_id: "invited-key".into(),
            secret_access_key: SecretText::new("invited-secret".into()),
        },
        crate::InviteLifetime::SevenDays,
    )
    .await;
    let mut invites = handle.test_invites();
    assert_eq!(invites.next().await, std::slice::from_ref(&invite));
    handle.cancel_invite(&invite.id).await.unwrap();
    assert!(invites.next().await.is_empty());
    assert!(matches!(
        handle.set_member_role(&member.member(), MemberRole::Member).await,
        Err(SyncError::Rejected(OperationRejection::NoAdminLeft))
    ));
    assert!(keys.unlock().unwrap().unwrap().circle_key_ids(circle.id).next().is_some());
    crate::tests::landed(&handle, handle.circles().delete(circle.id).await.unwrap()).await;
    assert!(handle.circles().list().await.unwrap().iter().all(|kept| kept.id != circle.id));
    // A deleted circle has no members left to list.
    assert!(handle.circles().members(circle.id).await.unwrap().is_empty());
    handle.close().await.unwrap();
    assert!(matches!(
        handle.circles().list().await,
        Err(CovenError::Database(DbError::StoreClosed))
    ));

    let updated = || {
        let mut result = migrations();
        result.push(Migration::breaking(
            2,
            "files",
            "CREATE INDEX attachment_files ON attachments(file)",
            crate::OldWrites::Convert(std::sync::Arc::new(|_| Ok(()))),
            tables(),
        ));
        result
    };
    // The app migrates offline. Opening again resumes the journal committed
    // with that migration, without an app call to publish its schema.
    let handle = open().migrations(updated()).open(directory.id(), |_| ()).await.unwrap();
    handle.members().await.unwrap();
    handle.close().await.unwrap();
    let database = || {
        DatabaseBuilder::new(directory.clone(), coven_sync::this_build().unwrap())
            .synced_tables(tables())
            .migrations(updated())
            .clock(clock.clone())
    };
    let db = database().open().await.unwrap();
    let pending = db.operations().await.unwrap();
    let migration = pending.iter().find(|r| r.kind == "schema-raise").unwrap();
    assert_eq!(migration.last_step, 1);
    assert!(db
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .iter()
        .all(|r| matches!(r.reason, PendingReason::NoStorage | PendingReason::Waits(_))));
    db.close().await.unwrap();
    let handle = open().migrations(updated()).open(directory.id(), |_| ()).await.unwrap();
    handle.unlock_store_key().await.unwrap();
    // A sync pass uploads the captured old prefix and marker, then the raise
    // snapshot and entry publish (§11.5).
    handle.start_sync().await.unwrap();
    handle
        .test_store_state()
        .wait_for(|state| {
            state
                .schema
                .get(&coven_merge::Audience::Store)
                .is_some_and(|version| version.number == 2)
        })
        .await;
    // The raise's entry applies before its pass ends the journal, and a close
    // would end the pass there: wait for a pass to end (Appendix F.4).
    crate::tests::passed(&handle).await;
    handle.close().await.unwrap();
    let db = database().open().await.unwrap();
    assert_eq!(db.store_state().await.unwrap().schema[&coven_merge::Audience::Store].number, 2);
    assert!(db.operations().await.unwrap().is_empty());
    db.close().await.unwrap();
}

mod recovery {
    use super::*;
    use crate::tests::ConfigureSignIn;

    fn recovery_tables() -> Vec<SyncedTable> {
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)]
    }
    fn recovery_migrations() -> Vec<Migration> {
        vec![Migration::addition(1, "notes", "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL); CREATE TABLE scratch(value TEXT NOT NULL PRIMARY KEY)")]
    }

    async fn a_damaged_database_resets_from_setup_credentials(config: StorageConfig) {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let directory = crate::tests::closed_store(&app).await;
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH));
        let sign_in = crate::tests::SignIn::new().await;
        let storage = Arc::new(
            MemoryStorage::builder()
                .location(config.clone())
                .clock(clock.clone())
                .transfer_limits(65536, 65536)
                .build()
                .unwrap(),
        );
        let connector = crate::tests::Connector::new(storage.clone());
        let builder = || {
            sign_in.configure(
                app.builder()
                    .synced_tables(recovery_tables())
                    .migrations(recovery_migrations())
                    .clock(clock.clone())
                    .storage_connector(connector.clone()),
            )
        };
        let handle = builder().open(directory.id(), |_| ()).await.unwrap();

        let setup = match config.provider() {
            CloudProvider::S3 => handle
                .setup_s3_storage(
                    config.clone(),
                    "owner".into(),
                    SecretText::new("secret".into()),
                    |_| {},
                )
                .await
                .unwrap(),
            CloudProvider::CloudKit => handle.setup_cloudkit_storage("test", |_| {}).await.unwrap(),
            _ => {
                handle.authenticate(config.oauth_access().unwrap()).await.unwrap();
                handle.setup_oauth_storage(config.clone(), |_| {}).await.unwrap()
            }
        };
        assert_eq!(setup.restore_code.as_str(), handle.restore_code().await.unwrap());
        let code = coven_sync::read_restore_code(setup.restore_code.as_str()).unwrap();
        assert_eq!(code.store, directory.id());
        assert_eq!(
            coven_storage::RestoreStorage::decode(code.storage.as_bytes()).unwrap().location,
            crate::tests::as_coded(setup.connection.storage.clone())
        );
        connector.stop(&handle).await;
        handle
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('saved','from storage')", [])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
        // The clock moves, so the end of the pass that sends the write
        // moves the last synced time.
        clock.set(clock.now() + std::time::Duration::from_secs(1));
        handle.start_sync().await.unwrap();
        let mut status = handle.test_sync_status();
        status.wait_for(|s| s.last_synced >= Some(clock.now())).await;
        connector.stop(&handle).await;
        handle
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('unsent','local only')", [])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
        handle.close().await.unwrap();
        let damaged = b"damaged SQLite";
        std::fs::write(directory.database_path(), damaged).unwrap();
        // The provider now rejects the saved token; recovery refreshes it
        // once and publishes the replacement with the new device.
        storage.reject_access_token("access-0").await;
        let scoped = coven_crypto::custody::StoreKeychain::new(
            builder().keychain().unwrap(),
            directory.id(),
        );
        let credentials = scoped.storage_credentials().unwrap().unwrap();
        scoped
            .set_storage_credentials(&SecretBytes::new(b"malformed credentials".to_vec()))
            .unwrap();
        assert!(matches!(
            builder().open(directory.id(), |_| ()).await,
            Err(CovenError::Database(DbError::DamagedDatabase))
        ));
        assert!(matches!(
            builder()
                .reset_device(directory.id(), "Ana’s recovered laptop", |_| ())
                .await,
            Err(BootstrapError::Sync(SyncError::Storage(error)))
                if error.failure() == StorageFailure::Encoding
        ));
        assert_eq!(std::fs::read(directory.database_path()).unwrap(), damaged);
        scoped.set_storage_credentials(&credentials).unwrap();
        storage.set_online(false);
        let error = builder()
            .reset_device(directory.id(), "Ana’s recovered laptop", |_| ())
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                BootstrapError::Sync(SyncError::Storage(error)) if error.failure() == StorageFailure::Network
            ),
            "{error:?}"
        );
        // Failed checks move nothing and decide no reset.
        assert_eq!(std::fs::read(directory.database_path()).unwrap(), damaged);
        assert_eq!(directory.unfinished_replacement().unwrap(), None);
        let old_device = directory.settings().unwrap().device_id;
        storage.set_online(true);
        let recovered =
            builder().reset_device(directory.id(), "Ana’s recovered laptop", |_| ()).await.unwrap();
        let reset = recovered.device_reset().await.unwrap().unwrap();
        assert_eq!(reset.old_device, old_device);
        assert_ne!(reset.new_device, old_device);
        // The damaged files stay aside for inspection, never as live state.
        let archive = directory
            .database_path()
            .parent()
            .unwrap()
            .join(format!("discarded-device-{}", old_device.0));
        assert_eq!(std::fs::read(archive.join("store.db")).unwrap(), damaged);
        let title: String = recovered
            .read(|sql| {
                Ok::<_, CovenError>(sql.query_row(
                    "SELECT title FROM notes WHERE id='saved'",
                    [],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(title, "from storage");
        // Nothing unsent is salvaged from the damaged copy.
        let unsent: i64 = recovered
            .read(|sql| {
                Ok::<_, CovenError>(sql.query_row(
                    "SELECT count(*) FROM notes WHERE id='unsent'",
                    [],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(unsent, 0);
        if config.provider() == CloudProvider::Dropbox {
            assert_eq!(sign_in.presentation_count(), 1, "recovery never opens sign-in UI");
            assert_eq!(sign_in.request_count(), 2, "recovery refreshes the rejected token once");
            let coven_storage::StorageCredentials::OAuth(tokens) =
                coven_storage::StorageCredentials::decode(
                    scoped.storage_credentials().unwrap().unwrap().as_bytes(),
                )
                .unwrap()
            else {
                panic!("OAuth credentials")
            };
            assert_eq!(tokens.access_token.as_str(), "access-1");
        }
        // Storage is set up and sync isn't running.
        assert_eq!(recovered.test_sync_status().latest().await.state, SyncState::Synced);
        assert_eq!(recovered.test_retry_effect().latest().await, RetryEffect::NotSyncing);
        recovered.close().await.unwrap();
        let database = DatabaseBuilder::new(directory.clone(), coven_sync::this_build().unwrap())
            .synced_tables(recovery_tables())
            .migrations(recovery_migrations())
            .open()
            .await
            .unwrap();
        let device = directory.settings().unwrap().device_id;
        assert_eq!(
            database.store_state().await.unwrap().devices[&device].name,
            "Ana’s recovered laptop"
        );
        database.close().await.unwrap();
    }

    coven_foundation::test_cases! {
        tokio::test;
        a_damaged_database_resets_from_setup_credentials;
        a_damaged_s3_database_resets_from_setup_credentials_after_checking_them(
            StorageConfig::S3 {
            bucket: "recovery".into(),
            region: "us-east-1".into(),
            endpoint: None,
            profile: None,
        }
        );
        a_damaged_dropbox_database_resets_from_setup_credentials_after_checking_them(
            StorageConfig::Dropbox {
            account_label: None,
            location: coven_storage::DropboxLocation::SharedFolder {
                namespace_id: "recovery".into(),
            },
            folder_label: None,
        }
        );
        a_damaged_icloud_database_resets_from_setup_credentials_after_checking_them(
            StorageConfig::CloudKit {
            container: "test".into(),
            owner: "owner".into(),
            zone: "recovery".into(),
        }
        );
    }
}

/// A builder given no limits starts files moving one upload and one download
/// at a time (E1).
#[tokio::test]
async fn a_builder_left_alone_runs_one_upload_and_one_download_at_a_time() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let handle = app
        .builder()
        .synced_tables(tables())
        .namespaces(namespaces())
        .migrations(migrations())
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let limits = handle.transfer_limits();
    assert_eq!((limits.uploads.get(), limits.downloads.get()), (1, 1));
    handle.close().await.unwrap();
}

#[tokio::test]
async fn a_rename_reads_back_after_reopening_and_read_only() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let directory = crate::tests::closed_store(&app).await;
    let storage = Arc::new(MemoryStorage::builder().build().unwrap());
    let builder = || {
        app.builder().synced_tables(vec![]).migrations(vec![]).storage_connector(storage.clone())
    };
    // Directory settings identify the store before creation is published.
    let handle = builder().open(directory.id(), |_| ()).await.unwrap();
    handle.close().await.unwrap();
    let handle = builder().open(directory.id(), |_| ()).await.unwrap();
    handle
        .setup_s3_storage(
            storage.config(),
            "owner".into(),
            SecretText::new("secret".into()),
            |_| {},
        )
        .await
        .unwrap();
    handle.close().await.unwrap();
    let handle = builder().open(directory.id(), |_| ()).await.unwrap();
    handle.close().await.unwrap();

    let reader = builder().open_read_only(directory.id()).await.unwrap();
    reader.close().await.unwrap();
    let handle = builder().open(directory.id(), |_| ()).await.unwrap();
    handle.unlock_store_key().await.unwrap();
    handle.start_sync().await.unwrap();
    crate::tests::landed(&handle, handle.rename_store("Renamed recipes").await.unwrap()).await;
    handle.close().await.unwrap();
    let handle = builder().open(directory.id(), |_| ()).await.unwrap();
    assert_eq!(handle.store_name().await.unwrap(), "Renamed recipes");
    handle
        .setup_s3_storage(
            storage.config(),
            "owner".into(),
            SecretText::new("secret".into()),
            |_| {},
        )
        .await
        .unwrap();
    handle.close().await.unwrap();
    let reader = builder().open_read_only(directory.id()).await.unwrap();
    assert_eq!(reader.store_name().await.unwrap(), "Renamed recipes");
    reader.close().await.unwrap();
}

/// A builder asked for unsynced commits opens the store's writer with
/// `synchronous = OFF`, and one that isn't asked opens it with `FULL`.
#[tokio::test]
async fn only_a_builder_that_asks_for_unsynced_commits_leaves_the_sync_out() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let directory = crate::tests::closed_store(&app).await;
    let builder = || app.builder().synced_tables(Vec::new()).migrations(Vec::new());
    for (builder, expected) in [(builder().unsynced_commits(), 0), (builder(), 2)] {
        let database = builder.database(directory.clone()).unwrap().open().await.unwrap();
        let synchronous: i64 = database.inspect_writer(|writer, _| {
            writer.query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap()
        });
        assert_eq!(synchronous, expected);
        database.close().await.unwrap();
    }
}

#[tokio::test]
async fn the_apps_sqlite_settings_reach_both_handles_from_creation() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let settings = SqliteSettings {
        cache_size: Some(CacheSize::Kibibytes(65536)),
        wal_autocheckpoint: Some(WalAutocheckpoint::Off),
        page_size: Some(PageSize::Bytes8192),
        auto_vacuum: Some(AutoVacuum::Incremental),
        ..SqliteSettings::default()
    };
    let builder =
        || app.builder().synced_tables(vec![]).migrations(vec![]).sqlite_settings(settings.clone());
    let handle = builder()
        .create_store("Recipes", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let chosen = |effect: SqliteSettingsInEffect| {
        (effect.cache_size, effect.wal_autocheckpoint, effect.page_size, effect.auto_vacuum)
    };
    let expected = (
        CacheSize::Kibibytes(65536),
        WalAutocheckpoint::Off,
        PageSize::Bytes8192,
        AutoVacuum::Incremental,
    );
    assert_eq!(chosen(handle.sqlite_settings().await.unwrap()), expected);
    let checkpoint = handle.checkpoint(CheckpointMode::Truncate).await.unwrap();
    assert!(matches!(checkpoint, WalCheckpoint::Ran { busy: false, .. }), "{checkpoint:?}");
    handle.incremental_vacuum(IncrementalVacuum::All).await.unwrap();
    let store = handle.store_id();
    let reader = builder().open_read_only(store).await.unwrap();
    assert_eq!(chosen(reader.sqlite_settings().await.unwrap()), expected);
    reader.close().await.unwrap();
    handle.close().await.unwrap();
}

#[tokio::test]
async fn the_apps_collations_reach_both_handles_from_creation() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || {
        app.builder()
            .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
            .migrations(vec![Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); CREATE INDEX notes_reversed ON notes(title COLLATE reversed)",
            )])
            .collation("reversed", 1, |left: &str, right: &str| right.cmp(left))
    };
    let handle = builder()
        .create_store("Recipes", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    handle
        .write(|sql| {
            sql.execute(
                "INSERT INTO notes VALUES ('1','apples'),('2','cherries'),('3','bananas')",
                [],
            )?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let in_order = "SELECT title FROM notes ORDER BY title COLLATE reversed";
    let expected = ["cherries", "bananas", "apples"];
    let read = handle
        .read(|sql| Ok::<_, CovenError>(sql.query(in_order, [], |row| row.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(read, expected);
    let reader = builder().open_read_only(handle.store_id()).await.unwrap();
    let read = reader
        .read(|sql| Ok::<_, CovenError>(sql.query(in_order, [], |row| row.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(read, expected);
    reader.close().await.unwrap();
    handle.close().await.unwrap();
}

#[tokio::test]
async fn the_apps_functions_reach_both_handles_from_creation() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let builder = || {
        app.builder()
            .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
            .migrations(vec![Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); CREATE INDEX notes_folded ON notes(fold(title))",
            )])
            .function("fold", 1, Determinism::Deterministic { version: 1 }, |arguments| {
                Ok(arguments.get::<String>(0)?.to_lowercase())
            })
    };
    let handle = builder()
        .create_store("Recipes", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    handle
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES ('1','École'),('2','ecole'),('3','ÉCOLE')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let matching = "SELECT title FROM notes WHERE fold(title) = 'école' ORDER BY id";
    let expected = ["École", "ÉCOLE"];
    let read = handle
        .read(|sql| Ok::<_, CovenError>(sql.query(matching, [], |row| row.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(read, expected);
    let reader = builder().open_read_only(handle.store_id()).await.unwrap();
    let read = reader
        .read(|sql| Ok::<_, CovenError>(sql.query(matching, [], |row| row.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(read, expected);
    reader.close().await.unwrap();
    handle.close().await.unwrap();
}

/// Every folder and file under `folder`, the folder included, with its
/// protection class.
#[cfg(target_vendor = "apple")]
fn protection_classes(
    folder: &std::path::Path,
) -> Vec<(std::path::PathBuf, Option<FileProtection>)> {
    let mut found = vec![(folder.to_owned(), FileProtection::of(folder).unwrap())];
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(protection_classes(&path));
        } else {
            found.push((path.clone(), FileProtection::of(&path).unwrap()));
        }
    }
    found
}

/// Whether `error`'s causes include a volume's refusal of a class (E1).
#[cfg(target_vendor = "apple")]
fn refused_class(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::Unsupported)
        {
            return true;
        }
        cause = error.source();
    }
    false
}

/// The class reaches the database, its WAL and shared memory, coven's folders
/// and settings: when the store is created, and when a later open chooses
/// another (E1). On macOS, whose APFS volumes keep the class, a new file's
/// default is `CompleteUntilFirstUserAuthentication`, so this uses the two
/// classes that differ from it. On a volume that keeps no classes, the
/// creation and the open are refused instead, and while the device is locked
/// the creation fails with `DeviceLocked`.
#[cfg(target_vendor = "apple")]
#[tokio::test]
async fn the_chosen_protection_class_reaches_every_file_of_the_store() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let plain =
        || app.builder().synced_tables(tables()).namespaces(namespaces()).migrations(migrations());
    let builder = |class| plain().file_protection(class);
    let support = FileProtection::settable_in(root.path()).unwrap();
    if support == ProtectionSupport::KeepsNone {
        refused_on_a_volume_without_classes(&app, plain, builder).await;
        return;
    }
    let assert_store = |store: &std::path::Path, class| {
        let found = protection_classes(store);
        for name in ["store.db", "store.db-wal", "store.db-shm", "files", "cache"] {
            assert!(
                found.iter().any(|(path, _)| path.ends_with(name)),
                "{name} is missing: {found:?}"
            );
        }
        for (path, found) in found {
            assert_eq!(found, Some(class), "{}", path.display());
        }
    };
    let created = builder(FileProtection::CompleteUnlessOpen)
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await;
    if support == ProtectionSupport::Locked {
        // While the device is locked, the store's record, made
        // `CompleteUnlessOpen`, can't be opened again: the creation says so,
        // and leaves no store.
        assert!(
            matches!(&created, Err(StoreCreationError::DeviceLocked { .. })),
            "{:?}",
            created.map(drop)
        );
        assert!(app.stores().await.unwrap().is_empty());
        // A store made without a class can't be opened for use with
        // `Complete` while the device is locked.
        let plain_handle = plain()
            .create_store("Work", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
            .await
            .unwrap();
        let id = plain_handle.store_id();
        plain_handle.close().await.unwrap();
        let opened = builder(FileProtection::Complete).open(id, |_| ()).await;
        assert!(matches!(&opened, Err(CovenError::DeviceLocked { .. })), "{:?}", opened.map(drop));
        return;
    }
    let handle = created.unwrap();
    let id = handle.store_id();
    let store = root.path().join("stores").join(id.to_string());
    let write = |handle: CovenHandle, row: &'static str| async move {
        handle
            .write(move |sql| {
                sql.execute("INSERT INTO attachments(id) VALUES(?1)", [row])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
        handle
    };
    let handle = write(handle, "a").await;
    assert_store(&store, FileProtection::CompleteUnlessOpen);
    handle.close().await.unwrap();
    let handle =
        write(builder(FileProtection::Complete).open(id, |_| ()).await.unwrap(), "b").await;
    assert_store(&store, FileProtection::Complete);
    handle.close().await.unwrap();
}

/// A volume that keeps no classes refuses a store whose app chose one: the
/// creation leaves no store, and a store made without a class won't open
/// with one, though it opens without.
#[cfg(target_vendor = "apple")]
async fn refused_on_a_volume_without_classes(
    app: &Coven,
    plain: impl Fn() -> CovenBuilder,
    builder: impl Fn(FileProtection) -> CovenBuilder,
) {
    let created = builder(FileProtection::CompleteUnlessOpen)
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await;
    let error = created.map(drop).unwrap_err();
    assert!(refused_class(&error), "{error:?}");
    assert!(app.stores().await.unwrap().is_empty());
    let handle = plain()
        .create_store("Household", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let id = handle.store_id();
    handle.close().await.unwrap();
    let error = builder(FileProtection::Complete).open(id, |_| ()).await.map(drop).unwrap_err();
    assert!(refused_class(&error), "{error:?}");
    plain().open(id, |_| ()).await.unwrap().close().await.unwrap();
}

/// A first installation whose settings file is damaged can't resume, and
/// failing the listing of joins names it. Discarding it deletes its
/// directory and clears the listing; discarding again finds nothing.
#[tokio::test]
async fn an_unfinished_installation_with_damaged_settings_is_discarded_by_store() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let id = StoreId(uuid::Uuid::from_u128(77));
    let pending = app.directories().begin_bootstrap(id, &UuidIds).await.unwrap();
    let installation = pending.directory().database_path().parent().unwrap().to_owned();
    pending
        .directory()
        .owned_file(coven_foundation::files::StoreFile::Bootstrap)
        .replace(b"fixed request")
        .unwrap();
    std::fs::write(installation.join("settings.json"), b"{").unwrap();
    drop(pending);
    let listing = app.builder().unfinished_joins().await;
    assert!(
        matches!(
            listing,
            Err(BootstrapError::Directory(BootstrapDirectoryError::Settings { store, .. }))
                if store == id
        ),
        "{listing:?}"
    );
    app.builder().discard_unfinished_installation(id).await.unwrap();
    assert!(!installation.exists());
    assert!(app.builder().unfinished_joins().await.unwrap().is_empty());
    assert!(matches!(
        app.builder().discard_unfinished_installation(id).await,
        Err(BootstrapError::NoUnfinishedInstallation(missing)) if missing == id
    ));
}

/// Coven ships no sign-in clients: a builder the app gave none refuses to
/// sign in, without presenting anything (E1).
#[tokio::test]
async fn without_the_apps_clients_sign_in_is_unavailable() {
    let root = tempfile::tempdir().unwrap();
    let app = crate::Coven::in_memory(root.path().into());
    let sign_in = crate::tests::SignIn::new().await;
    let mut builder = app.builder().oauth_presenter(sign_in.presenter.clone());
    assert!(matches!(
        builder.authenticate(coven_storage::OAuthAccess::OneDrive).await,
        Err(OAuthError::Unavailable(CloudProvider::OneDrive))
    ));
    assert_eq!(sign_in.presentation_count(), 0);
    assert_eq!(sign_in.request_count(), 0);
}

/// A presenter that reports it was asked and never answers.
struct Unanswered {
    asked: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl OAuthPresenter for Unanswered {
    fn redirect_uri(&self, _: CloudProvider) -> &str {
        "coven-app://sign-in"
    }
    async fn present(&self, _: &str) -> Result<SecretText, OAuthError> {
        self.asked.notify_one();
        std::future::pending().await
    }
}

/// A sign-in that is cancelled by the presenter, or dropped while waiting on
/// it, leaves the builder's earlier sign-in in place (E1).
#[tokio::test]
async fn a_failed_or_dropped_sign_in_keeps_the_prior_one() {
    use crate::tests::ConfigureSignIn;
    let root = tempfile::tempdir().unwrap();
    let keychain = coven_crypto::custody::Keychain::in_memory("oauth-prior").unwrap();
    let app = Coven::with_keychain(root.path().into(), keychain.clone());
    let sign_in = crate::tests::SignIn::new().await;
    let storage =
        Arc::new(MemoryStorage::builder().provider(CloudProvider::OneDrive).build().unwrap());
    let mut builder = sign_in.configure(
        app.builder()
            .synced_tables(Vec::new())
            .migrations(Vec::new())
            .storage_connector(storage.clone()),
    );
    builder.authenticate(coven_storage::OAuthAccess::OneDrive).await.unwrap();
    assert_eq!(sign_in.presentation_count(), 1);

    sign_in.presenter.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        builder.authenticate(coven_storage::OAuthAccess::OneDrive).await,
        Err(OAuthError::Cancelled)
    ));
    sign_in.presenter.cancel.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(sign_in.presentation_count(), 2);

    // The app drops the sign-in while the sheet is up.
    let unanswered = Arc::new(Unanswered { asked: tokio::sync::Notify::new() });
    let mut builder = builder.oauth_presenter(unanswered.clone());
    tokio::select! {
        _ = builder.authenticate(coven_storage::OAuthAccess::OneDrive) => {
            panic!("a sign-in nobody answered returned")
        }
        () = unanswered.asked.notified() => {}
    }
    let builder = builder.oauth_presenter(sign_in.presenter.clone());

    // The first sign-in is what setup commits: no new presentation, and the
    // tokens of the one successful exchange.
    let handle = builder
        .create_store("Account", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    handle.setup_oauth_storage(storage.config(), |_| {}).await.unwrap();
    assert_eq!(sign_in.presentation_count(), 2);
    let kept = StoreKeychain::new(keychain, handle.store_id()).storage_credentials().unwrap();
    let coven_storage::StorageCredentials::OAuth(tokens) =
        coven_storage::StorageCredentials::decode(kept.unwrap().as_bytes()).unwrap()
    else {
        panic!("OAuth credentials")
    };
    assert_eq!(tokens.access_token.as_str(), "access-0");
    handle.close().await.unwrap();
}
