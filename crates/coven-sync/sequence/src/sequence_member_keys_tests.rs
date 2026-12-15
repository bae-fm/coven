use crate::sequence_sync::tests::*;
use crate::*;
use coven_sync_base::*;

/// E9 and §13.2: replacement supplies every store key and only held circle keys.
#[tokio::test]
async fn an_admin_outside_the_targets_circle_can_replace_its_pair() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ben.sync.invites().create_circle("Ben's".into()).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.sync.history.keys.read().unwrap().unwrap().circle_key_ids(circle).count(), 0);
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.sync.invites().replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.members[&ben.identity.member()].keys, keys);
    assert!(state.reads_circle(circle, &ben.identity.member()));
    assert!(!state.reads_circle(circle, &ana.identity.member()));
    assert!(ana.database().operations().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn a_self_replacement_sends_queued_writes_first_and_retires_other_holders_of_the_old_pair() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    laptop.sync.operations().register_device("Ana's laptop".into(), None).await.unwrap();
    insert(&ana.sync.history.database, "queued", "under the old pair").await;
    let old = ana.identity.keys().public_keys();
    let (codes, _) =
        codes(&ana, coven_crypto::custody::Keychain::in_memory("self-replacement").unwrap());
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    let installed = ana.sync.history.member.read().unwrap().unwrap();
    assert_ne!(installed.keys().public_keys(), old);
    assert!(installed.holds(&old), "the retired pair stays held for copies naming it");
    assert!(
        ana.sync.history.database.operations().await.unwrap().is_empty(),
        "the pause is released"
    );
    assert_eq!(
        ana.sync.history.database.store_state().await.unwrap().members[&ana.identity.member()].keys,
        installed.keys().public_keys()
    );
    insert(&ana.sync.history.database, "after", "under the new pair").await;
    // The old pair's copies expose the store key: this pass rotates it,
    // and the write waits for the replacement key (§12.3).
    ana.sync.pass().await.unwrap();
    assert!(ana
        .sync
        .history
        .database
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .iter()
        .any(|record| matches!(record.reason, PendingReason::KeyUnavailable { .. })));
    ana.sync.pass().await.unwrap();
    assert!(ana.sync.history.database.pending::<PendingRecord>().await.unwrap().is_empty());
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(&ben.sync.history.database).await, rows(&ana.sync.history.database).await);
    assert_eq!(rows(&ben.sync.history.database).await.len(), 2);
    let result = laptop.sync.pass().await;
    let ana_device_name =
        ana.database().store_state().await.unwrap().devices[&ana.sync.history.device].name.clone();
    assert!(
        matches!(&result, Err(SyncError::MemberKeysReplaced { member, by })
            if *member == ana.identity.member()
                && by.as_ref().is_some_and(|by| by.device == NamedDevice { id: ana.sync.history.device, name: ana_device_name.clone() } && by.member == ana.identity.member())),
        "{result:?}"
    );
    for device in [&ana, &ben, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn an_admin_publishes_a_prepared_pair_with_copies_for_its_member() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.sync
        .invites()
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();
    assert!(matches!(
        ana.sync
            .invites()
            .replace_member_keys_for(ana.identity.member(), replacement.keys().public_keys())
            .await,
        Err(SyncError::Rejected(OperationRejection::NotAllowed))
    ));
    let phone = group.newcomer(replacement.clone(), group.storage.for_device()).await;
    phone.sync.pass().await.unwrap();
    phone.sync.operations().register_device("Ben's new phone".into(), None).await.unwrap();
    assert!(matches!(ben.sync.pass().await, Err(SyncError::MemberKeysReplaced { .. })));
    for device in [&ana, &ben, &phone] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// The device that wrote a member's replacement is the one the stopped
/// installation names, not the device that first bound the member (§12.3).
#[tokio::test]
async fn a_stopped_device_names_the_device_that_replaced_its_pair() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let before = ben.database().store_state().await.unwrap();
    assert_eq!(before.members[&ana.identity.member()].keys_by, ana.sync.history.device);
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ben.sync.invites().replace_member_keys_for(ana.identity.member(), keys).await.unwrap();
    let after = ben.database().store_state().await.unwrap();
    assert_eq!(after.members[&ana.identity.member()].keys_by, ben.sync.history.device);
    let result = ana.sync.pass().await;
    let name = after.devices[&ben.sync.history.device].name.clone();
    assert_ne!(name, before.devices[&ana.sync.history.device].name);
    assert!(
        matches!(&result, Err(SyncError::MemberKeysReplaced { by, .. })
            if by.as_ref().is_some_and(|by| by.device == NamedDevice { id: ben.sync.history.device, name: name.clone() } && by.member == ben.identity.member())),
        "{result:?}"
    );
    for device in [&ana, &ben] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana replaces Ben's pair, a pass rotates the store key his old pair could
/// read, and her next entry goes out under the new key. Ben's laptop, still
/// on the old pair, reads forward: the slot replacing his pair applies, and
/// it stops with `MemberKeysReplaced`, not on the later slot it can't open
/// (§12.3, §13.1).
#[tokio::test]
async fn a_replaced_pair_stops_at_its_replacement_before_a_slot_it_cannot_open() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.sync.invites().replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.sync.history.keys.read().unwrap().unwrap().store_key_ids().count() > 1, "rotated");
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::RenameStore { name: "Family".into() })
        .await
        .unwrap();
    let result = ben.sync.pass().await;
    assert!(matches!(result, Err(SyncError::MemberKeysReplaced { .. })), "{result:?}");
    // A new installation restoring from Ben's old code meets the same.
    let restored = group.newcomer(ben.identity.clone(), group.storage.for_device()).await;
    let result = restored.sync.sequence().unlock().await;
    assert!(matches!(result, Err(SyncError::MemberKeysReplaced { .. })), "{result:?}");
    for device in [&ana, &ben, &restored] {
        device.sync.history.database.close().await.unwrap();
    }
}

use coven_crypto::custody::Keychain;
use coven_crypto::SecretBytes;
use coven_foundation::clock::HANG_GUARD;

// §11.5 and E9: identity installation is unfinished until code custody commits.
#[tokio::test]
async fn a_failed_code_refresh_keeps_the_replacement_paused_and_resumes_after_reopening() {
    let group = Group::new();
    let mut ana = group.device(1).await;
    group.create(&ana).await;
    let keychain = Keychain::in_memory("replacement-code").unwrap();
    let (owner, store) = codes(&ana, keychain.clone());
    let old = owner.restore_code().await.unwrap();
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    keychain.fail_operations_after(&[0]);
    let result = owner.replace_member_keys(ana.sync.keys().clone()).await;
    assert!(matches!(result, Err(SyncError::SecureStorage(_))), "{result:?}");
    let current = ana.sync.history.member.read().unwrap().unwrap();
    assert_ne!(current.keys().public_keys(), ana.identity.keys().public_keys());
    let operation = ana
        .sync
        .history
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "member-keys")
        .expect("refresh remains in the self-replacement journal")
        .id;
    assert!(matches!(
        ana.sync
            .history
            .database
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('held','until the code commits')", [])?;
                Ok(())
            })
            .await,
        Err(coven_database::DbError::MemberKeysChanging)
    ));
    assert_eq!(store.restore_code().unwrap().unwrap().as_bytes(), b"old code");
    owner.close().await;
    ana.identity = current;
    let ana = group.reopen(ana).await;
    let (owner, store) = codes(&ana, keychain);
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    // Custody failures on app operations wait for the app's retry (E6).
    ana.sync.history.retry_pending_operation(operation).await.unwrap();
    run_background(&ana, owner.clone()).await;
    let code = coven_format::codes::KeychainRestoreCode::from_bytes(
        store.restore_code().unwrap().unwrap().as_bytes(),
    )
    .unwrap()
    .code;
    assert_eq!(code.member_keys.public_keys(), ana.identity.keys().public_keys());
    assert_ne!(owner.restore_code().await.unwrap(), old);
    assert!(ana.sync.history.database.operations().await.unwrap().is_empty());
    insert(&ana.sync.history.database, "after", "code committed").await;
    owner.close().await;
    ana.sync.history.database.close().await.unwrap();
}

// §11.5: completing a binding in a background pass also commits its restore code.
#[tokio::test]
async fn a_background_replacement_refreshes_the_code_before_releasing_writes() {
    let group = Group::new();
    let mut ana = group.device(1).await;
    group.create(&ana).await;
    let keychain = Keychain::in_memory("background-replacement-code").unwrap();
    let (owner, store) = codes(&ana, keychain.clone());
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(
        owner.replace_member_keys(ana.sync.keys().clone()).await,
        Err(SyncError::Storage(_))
    ));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    owner.close().await;
    ana.identity = ana.sync.history.member.read().unwrap().unwrap();
    let ana = group.reopen(ana).await;
    let (owner, store) = codes(&ana, keychain);
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    run_background(&ana, owner.clone()).await;
    let code = coven_format::codes::KeychainRestoreCode::from_bytes(
        store.restore_code().unwrap().unwrap().as_bytes(),
    )
    .unwrap()
    .code;
    assert_eq!(
        code.member_keys.public_keys(),
        ana.sync.history.member.read().unwrap().unwrap().keys().public_keys()
    );
    assert!(ana.database().operations().await.unwrap().is_empty());
    insert(ana.database(), "after", "code committed in background").await;
    owner.close().await;
    ana.database().close().await.unwrap();
}

async fn run_background(ana: &Device, owner: RestoreCodes) {
    let mut last = LastPass::follow(&ana.sync.history.database);
    let control = SyncLoop::new(ana.sync.clone(), owner);
    control.start().await.unwrap();
    last.wait_for(|last| matches!(last, Some(LastPass::Synced))).await;
    control.close().await.unwrap();
}

// §12.3: a competing binding cannot release a self-replacement's write pause.
#[tokio::test]
async fn a_rejected_self_replacement_keeps_writes_paused_for_an_unheld_binding() {
    competing_replacement(false).await;
}

#[tokio::test]
async fn a_competing_binding_of_the_candidate_installs_it_before_releasing_writes() {
    competing_replacement(true).await;
}

async fn competing_replacement(same_candidate: bool) -> coven_sync_base::test_support::LeanCase {
    let mut group = Group::new();
    group.custody = Custody::Passphrase;
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let active = ana.identity.keys().public_keys();
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let compete = async {
        observed.await.unwrap();
        let candidate =
            ana.sync.history.member.read().unwrap().unwrap().candidate().unwrap().public_keys();
        let winning = if same_candidate {
            candidate
        } else {
            coven_format::test_utils::keys_from_seed(12).public_keys()
        };
        ben.sync.invites().replace_member_keys_for(ana.identity.member(), winning).await.unwrap();
        resume.send(()).unwrap();
        (candidate, winning)
    };
    let (result, (candidate, winning)) =
        tokio::join!(ana.sync.keys().replace_member_keys(), compete);
    assert_eq!(
        ana.database().store_state().await.unwrap().members[&ana.identity.member()].keys,
        winning
    );
    // Exercise the actual application write gate, including the candidate case
    // whose binding has applied but whose restore code has not committed.
    let paused = matches!(
        ana.database()
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('unsafe','before custody agrees')", [])?;
                Ok(())
            })
            .await,
        Err(coven_database::DbError::MemberKeysChanging)
    );
    assert!(paused, "a rejected request cannot end the custody pause: {result:?}");
    let identity = ana.sync.history.member.read().unwrap().unwrap();
    use serde_json::json;
    let actual = json!({"paused":paused,
        "active":if identity.keys().public_keys() == active {0} else {1},
        "candidate":identity.candidate().map(|_| 1)});
    let input = json!({"kind":"memberReplacement", "active":0,"candidate":1,
        "current":if same_candidate {1} else {2}});
    if same_candidate {
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(identity.keys().public_keys(), candidate);
        assert!(identity.candidate().is_none());
        assert!(identity.holds(&active));
        let (owner, _) = codes(&ana, Keychain::in_memory("competing-candidate").unwrap());
        owner.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
        assert!(ana.database().operations().await.unwrap().is_empty());
        insert(ana.database(), "after", "candidate and code installed").await;
        owner.close().await;
        ana.database().close().await.unwrap();
    } else {
        assert!(
            matches!(result, Err(SyncError::MemberKeysReplaced { member, .. }) if member == ana.identity.member()),
            "{result:?}"
        );
        assert_eq!(identity.keys().public_keys(), active);
        assert_eq!(identity.candidate().unwrap().public_keys(), candidate);
        assert!(!identity.holds(&winning));
        let ana = group.reopen(ana).await;
        assert!(matches!(ana.sync.pass().await, Err(SyncError::MemberKeysReplaced { .. })));
        assert!(matches!(
            ana.database()
                .write(|sql| {
                    sql.execute("INSERT INTO notes VALUES('reopened','still unheld')", [])?;
                    Ok(())
                })
                .await,
            Err(coven_database::DbError::MemberKeysChanging)
        ));
        assert_eq!(
            ana.sync.history.member.read().unwrap().unwrap().candidate().unwrap().public_keys(),
            candidate
        );
        ana.database().close().await.unwrap();
    }
    ben.database().close().await.unwrap();
    coven_sync_base::test_support::LeanCase::new(input, actual)
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN"]
async fn member_replacement_binding_matches_lean() {
    let mut cases = Vec::new();
    for same_candidate in [false, true] {
        cases.push(competing_replacement(same_candidate).await);
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

/// §12.3 and §17.4: a member replacing their own pair first sends every
/// waiting write, so a write held for its bound file makes the replacement
/// wait, binding nothing, until the file is stored.
#[tokio::test]
async fn a_self_replacement_waits_for_a_held_write_until_its_file_is_stored() {
    use coven_database::{
        DatabaseBuilder, FileColumn, FilePlace, Migration, Namespace, Place, Provenance,
        RowIdentity, SyncedTable,
    };
    use coven_foundation::id_source::{IdSource, MemberId};
    let group = Group::new();
    let (temp, directory) = group.directory();
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![SyncedTable::new("covers", RowIdentity::SharedKey)
            .file_column(FileColumn::new("file").bound())])
        .namespaces(vec![Namespace::new("covers", Provenance::AppProvided, 1 << 20)])
        .migrations(vec![Migration::addition(
            1,
            "covers",
            "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        )])
        .open()
        .await
        .unwrap();
    let identity = coven_crypto::MemberIdentity::new(
        MemberId(group.ids.new_id()),
        coven_format::test_utils::keys_from_seed(1),
    );
    let ana = group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await;
    group.create(&ana).await;
    let old = ana.identity.keys().public_keys();
    // The cover's upload starts, and its one create is held.
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    ana.storage
        .hold_next_creation(
            coven_storage::ObjectPrefix::device_files(group.store, ana.sync.history.device),
            started,
            held,
        )
        .await;
    let cover = ana
        .database()
        .staged_write::<_, _, _, _, coven_database::DbError>(
            |batch| Ok(batch.put_file("covers", b"cover".to_vec(), Place::Cloud)),
            |sql, file| {
                sql.execute("INSERT INTO covers(id,file) VALUES('1',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(HANG_GUARD, observed).await.expect("the cover's upload starts").unwrap();
    let result = tokio::time::timeout(HANG_GUARD, ana.sync.keys().replace_member_keys())
        .await
        .expect("a held write makes replacement wait, not block");
    assert!(
        matches!(&result, Err(SyncError::Pending(record)) if record.reason
        == PendingReason::Waits(Prerequisite::SequenceCatchUp)
        && matches!(record.subject, PendingSubject::Operation {
            kind: OperationKind::ReplaceMemberKeys, ..
        })),
        "{result:?}"
    );
    assert_eq!(
        ana.database().store_state().await.unwrap().members[&ana.identity.member()].keys,
        old,
        "nothing bound"
    );
    // The cover stores, and its completion lifts the hold.
    resume.send(()).unwrap();
    ana.files().retry_uploads_now().await.unwrap();
    assert!(matches!(
        ana.database().file_ref(cover).await.unwrap().place(),
        FilePlace::Cloud { .. }
    ));
    let installed = tokio::time::timeout(HANG_GUARD, ana.sync.keys().replace_member_keys())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(installed.keys().public_keys(), old);
    assert_eq!(
        ana.database().store_state().await.unwrap().members[&ana.identity.member()].keys,
        installed.keys().public_keys()
    );
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// §12.3 and §17.4: a trailing upload whose file is stored while a
/// self-replacement pauses writes waits for the pause to end to switch its
/// file to the cloud. It records no failure of its own.
#[tokio::test]
async fn a_trailing_upload_stored_during_a_self_replacement_waits_for_its_pause() {
    use coven_database::{
        DatabaseBuilder, FileColumn, FilePlace, Migration, Namespace, Place, Provenance,
        RowIdentity, SyncedTable,
    };
    use coven_foundation::id_source::{IdSource, MemberId};
    let group = Group::new();
    let (temp, directory) = group.directory();
    let builder = |directory| {
        DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
            .synced_tables(vec![SyncedTable::new("photos", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file"))])
            .namespaces(vec![Namespace::new("photos", Provenance::AppProvided, 1 << 20)])
            .migrations(vec![Migration::addition(
                1,
                "photos",
                "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
            )])
    };
    let database = builder(directory).open().await.unwrap();
    let identity = coven_crypto::MemberIdentity::new(
        MemberId(group.ids.new_id()),
        coven_format::test_utils::keys_from_seed(1),
    );
    let ana = group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await;
    group.create(&ana).await;
    // The photo's upload starts, and its one create is held.
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    ana.storage
        .hold_next_creation(
            coven_storage::ObjectPrefix::device_files(group.store, ana.sync.history.device),
            started,
            held,
        )
        .await;
    let photo = ana
        .database()
        .staged_write::<_, _, _, _, coven_database::DbError>(
            |batch| Ok(batch.put_file("photos", b"photo".to_vec(), Place::Cloud)),
            |sql, file| {
                sql.execute("INSERT INTO photos(id,file) VALUES('1',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    observed.await.unwrap();
    // The replacement binds the new pair, and its code refresh fails, so
    // writes stay paused.
    let keychain = Keychain::in_memory("trailing-upload-code").unwrap();
    let (owner, store) = codes(&ana, keychain.clone());
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    keychain.fail_operations_after(&[0]);
    let result = owner.replace_member_keys(ana.sync.keys().clone()).await;
    assert!(matches!(result, Err(SyncError::SecureStorage(_))), "{result:?}");
    resume.send(()).unwrap();
    let retried = ana.files().retry_uploads_now().await;
    assert!(
        matches!(retried, Err(SyncError::Database(coven_database::DbError::MemberKeysChanging))),
        "{retried:?}"
    );
    let pending = ana.database().pending::<PendingRecord>().await.unwrap();
    assert!(
        pending.iter().all(|record| !matches!(record.subject, PendingSubject::Upload { .. })),
        "{pending:?}"
    );
    assert!(matches!(
        ana.database().file_ref(photo).await.unwrap().place(),
        FilePlace::DeviceOnly { .. }
    ));
    // The app retries the replacement, which finishes and ends the pause;
    // the photo's upload then completes.
    owner.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    assert!(ana.database().operations().await.unwrap().is_empty());
    ana.files().retry_uploads_now().await.unwrap();
    assert!(matches!(
        ana.database().file_ref(photo).await.unwrap().place(),
        FilePlace::Cloud { .. }
    ));
    owner.close().await;
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// §12.3 and §13.1: Ana replaces her own pair, and her store's history
/// ages until retention writes a floor past the replacement. A restore from
/// her old code reads that floor, whose copies for her are sealed to her new
/// pair only, and fails as replaced, as it does when it reads the slots
/// from the first and finds the replacement there.
#[tokio::test]
async fn a_replaced_pair_restores_as_replaced_past_a_floor() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let old = ana.identity.clone();
    ana.sync.keys().replace_member_keys().await.unwrap();
    for day in 1..=3 {
        group.clock.set(
            std::time::UNIX_EPOCH
                + coven_sync_base::GRACE * day
                + std::time::Duration::from_secs(1),
        );
        ana.sync.pass().await.unwrap();
    }
    let floor = coven_storage::ObjectPath::floor(group.store);
    assert!(
        coven_storage::Storage::status(&group.storage, &floor).await.unwrap().is_some(),
        "retention wrote a floor"
    );
    let laptop = group.newcomer(old.clone(), group.storage.for_device()).await;
    let restored = laptop.sync.sequence().unlock().await;
    assert!(
        matches!(&restored, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == old.member()),
        "{restored:?}"
    );
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// §6.7 and §19.1: a pass that resumes a self-replacement past the failure
/// its last attempt met ends that failure's wait, so a later failure for the
/// same reason is new and logs again.
#[tokio::test]
async fn a_resumed_replacement_past_its_failure_ends_its_wait() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.sync.keys().replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let id = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "member-keys")
        .unwrap()
        .id;
    let failed = ana.database().operation_pending::<PendingRecord>(id).await.unwrap().unwrap();
    let wait = coven_database::RetrySubject::Operation(id);
    assert!(ana.sync.history.waits.remaining(wait).is_some());
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.sync.pass().await.unwrap();
    // The binding applied; only the code refresh is left.
    assert!(ana.database().operation(id).await.unwrap().is_some());
    assert!(ana.database().operation_pending::<PendingRecord>(id).await.unwrap().is_none());
    assert_eq!(ana.sync.history.waits.remaining(wait), None, "the failure's wait ended");
    assert!(
        ana.sync.history.waits.log_failure(&failed.subject, &failed.reason, &SyncError::NoStorage),
        "the same failure after the resume is new"
    );
    ana.database().close().await.unwrap();
}

/// An admin replacing their own pair uses `replace_member_keys`: aiming
/// `replace_member_keys_for` at themselves is refused as not allowed and
/// journals nothing (E9).
#[tokio::test]
async fn an_admin_targeting_themselves_with_replace_for_is_refused() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let slot = ana.database().applied_slot().await.unwrap();
    let before = ana.database().store_state().await.unwrap().members[&ana.identity.member()].keys;
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();

    let result = ana.sync.invites().replace_member_keys_for(ana.identity.member(), keys).await;

    assert!(
        matches!(result, Err(SyncError::Rejected(OperationRejection::NotAllowed))),
        "{result:?}"
    );
    assert!(ana.database().operations().await.unwrap().is_empty());
    assert_eq!(ana.database().applied_slot().await.unwrap(), slot);
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.members[&ana.identity.member()].keys, before);
    ana.database().close().await.unwrap();
}

/// Slots signed with a pair that a later replacement retired still verify:
/// a device applying the sequence from slot one accepts the writes made
/// before and after the replacement (E9, §12.3).
#[tokio::test]
async fn a_newcomer_verifies_slots_signed_with_a_replaced_pair() {
    let group = Group::new();
    let ana = group.device(1).await;
    let newcomer = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(coven_foundation::id_source::IdSource::new_id(
            group.ids.as_ref(),
        )),
        coven_format::test_utils::keys_from_seed(9),
    );
    group.create(&ana).await;
    insert(&ana.sync.history.database, "before", "under the old pair").await;
    ana.sync.pass().await.unwrap();
    let (codes, _) =
        codes(&ana, coven_crypto::custody::Keychain::in_memory("newcomer-verifies").unwrap());
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    insert(&ana.sync.history.database, "after", "under the new pair").await;
    // The old pair's copies expose the store key: this pass rotates it, and
    // the write waits for the replacement key.
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.sync.history.database.pending::<PendingRecord>().await.unwrap().is_empty());

    let ben = group.newcomer(newcomer, group.storage.for_device()).await;
    let role = coven_format::admin::MemberRole::Member;
    ana.sync
        .operations()
        .administer_admission(admission(&ben, role, group.access("newcomer"), "Newcomer"))
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();

    assert_eq!(rows(&ben.sync.history.database).await, rows(&ana.sync.history.database).await);
    assert_eq!(rows(&ben.sync.history.database).await.len(), 2);
    for device in [&ana, &ben] {
        device.sync.history.database.close().await.unwrap();
    }
}
