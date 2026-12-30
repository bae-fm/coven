use crate::test_support::{admission, KeysDevice, KeysGroup};
use coven_sync_base::*;
use coven_sync_history::test_support::Custody;
use coven_sync_sequence::test_support::{insert, rows};

/// E9 and §13.2: replacement supplies every store key and only held circle keys.
#[tokio::test]
async fn an_admin_outside_the_targets_circle_can_replace_its_pair() {
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let circle = ben.create_circle("Ben's").await.unwrap();
    ana.pass().await.unwrap();
    assert_eq!(ana.dependencies.keys.read().unwrap().unwrap().circle_key_ids(circle).count(), 0);
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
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
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.pass().await.unwrap();
    laptop.keys.operations.register_device("Ana's laptop".into(), None).await.unwrap();
    insert(&ana.database, "queued", "under the old pair").await;
    let old = ana.identity.keys().public_keys();
    let (codes, _) =
        ana.restore_codes(coven_crypto::custody::Keychain::in_memory("self-replacement").unwrap());
    codes.replace_member_keys(ana.keys.clone()).await.unwrap();
    let installed = ana.member.read().unwrap().unwrap();
    assert_ne!(installed.keys().public_keys(), old);
    assert!(installed.holds(&old), "the retired pair stays held for copies naming it");
    assert!(ana.database.operations().await.unwrap().is_empty(), "the pause is released");
    assert_eq!(
        ana.database.store_state().await.unwrap().members[&ana.identity.member()].keys,
        installed.keys().public_keys()
    );
    insert(&ana.database, "after", "under the new pair").await;
    // The old pair's copies expose the store key: this pass rotates it,
    // and the write waits for the replacement key (§12.3).
    ana.pass().await.unwrap();
    assert!(ana
        .database
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .iter()
        .any(|record| matches!(record.reason, PendingReason::KeyUnavailable { .. })));
    ana.pass().await.unwrap();
    assert!(ana.database.pending::<PendingRecord>().await.unwrap().is_empty());
    ben.pass().await.unwrap();
    assert_eq!(rows(&ben.database).await, rows(&ana.database).await);
    assert_eq!(rows(&ben.database).await.len(), 2);
    let result = laptop.pass().await;
    let ana_device_name =
        ana.database().store_state().await.unwrap().devices[&ana.device].name.clone();
    assert!(
        matches!(&result, Err(SyncError::MemberKeysReplaced { member, by })
            if *member == ana.identity.member()
                && by.as_ref().is_some_and(|by| by.device == NamedDevice { id: ana.device, name: ana_device_name.clone() } && by.member == ana.identity.member())),
        "{result:?}"
    );
    for device in [&ana, &ben, &laptop] {
        device.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn an_admin_publishes_a_prepared_pair_with_copies_for_its_member() {
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();
    assert!(matches!(
        ana.replace_member_keys_for(ana.identity.member(), replacement.keys().public_keys()).await,
        Err(SyncError::Rejected(OperationRejection::NotAllowed))
    ));
    let phone = group.newcomer(replacement.clone(), group.storage.for_device()).await;
    phone.pass().await.unwrap();
    phone.keys.operations.register_device("Ben's new phone".into(), None).await.unwrap();
    assert!(matches!(ben.pass().await, Err(SyncError::MemberKeysReplaced { .. })));
    for device in [&ana, &ben, &phone] {
        device.database.close().await.unwrap();
    }
}

/// The device that wrote a member's replacement is the one the stopped
/// installation names, not the device that first bound the member (§12.3).
#[tokio::test]
async fn a_stopped_device_names_the_device_that_replaced_its_pair() {
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let before = ben.database().store_state().await.unwrap();
    assert_eq!(before.members[&ana.identity.member()].keys_by, ana.device);
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ben.replace_member_keys_for(ana.identity.member(), keys).await.unwrap();
    let after = ben.database().store_state().await.unwrap();
    assert_eq!(after.members[&ana.identity.member()].keys_by, ben.device);
    let result = ana.pass().await;
    let name = after.devices[&ben.device].name.clone();
    assert_ne!(name, before.devices[&ana.device].name);
    assert!(
        matches!(&result, Err(SyncError::MemberKeysReplaced { by, .. })
            if by.as_ref().is_some_and(|by| by.device == NamedDevice { id: ben.device, name: name.clone() } && by.member == ben.identity.member())),
        "{result:?}"
    );
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana replaces Ben's pair, a pass rotates the store key his old pair could
/// read, and her next entry goes out under the new key. Ben's laptop, still
/// on the old pair, reads forward: the slot replacing his pair applies, and
/// it stops with `MemberKeysReplaced`, not on the later slot it can't open
/// (§12.3, §13.1).
#[tokio::test]
async fn a_replaced_pair_stops_at_its_replacement_before_a_slot_it_cannot_open() {
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
    ana.pass().await.unwrap();
    assert!(ana.dependencies.keys.read().unwrap().unwrap().store_key_ids().count() > 1, "rotated");
    ana.keys
        .operations
        .administer(coven_format::admin::StoreChange::RenameStore { name: "Family".into() })
        .await
        .unwrap();
    let result = ben.pass().await;
    assert!(matches!(result, Err(SyncError::MemberKeysReplaced { .. })), "{result:?}");
    // A new installation restoring from Ben's old code meets the same.
    let restored = group.newcomer(ben.identity.clone(), group.storage.for_device()).await;
    let result = restored.keys.sequence.unlock().await;
    assert!(matches!(result, Err(SyncError::MemberKeysReplaced { .. })), "{result:?}");
    for device in [&ana, &ben, &restored] {
        device.database.close().await.unwrap();
    }
}

/// Scan `phone`'s store, whose slots end at `end`, for its keys again, after
/// an earlier scan found none: the scan opens its copy, and reads no slot it
/// read before.
async fn opens_from_where_it_stopped(phone: &KeysDevice, end: u64) {
    // Nothing the earlier scan read stays held, so reading one of its slots
    // again would request it.
    let budget = phone.database.input_budget().await.unwrap().maximum;
    phone.database.set_input_budget(0).await.unwrap();
    phone.database.set_input_budget(budget).await.unwrap();
    let sent = phone.storage.request_trace().len();
    let mut session = phone.history.lock().await;
    let ring = phone.keys.sequence.ring(&mut session, &phone.identity).await;
    assert!(ring.is_ok(), "{ring:?}");
    let read: Vec<u64> = phone
        .storage
        .request_trace()
        .into_iter()
        .skip(sent)
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, None) => {
                path.slot_number().map(|slot| slot.get())
            }
            _ => None,
        })
        .collect();
    assert!(!read.is_empty() && read.iter().all(|slot| *slot > end), "{end}: {read:?}");
}

/// §13.1: each scan of a phone whose pair was replaced reports it, until an
/// admin binds the phone's pair, and the next scan opens the copy that
/// replacement carries. The store has no floor.
#[tokio::test]
async fn a_replaced_pair_scans_as_replaced_until_a_replacement_binds_it() {
    let group = KeysGroup::new();
    let (ana, ben) = group.admitted().await;
    let prepared = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    let phone = group.newcomer(prepared.clone(), group.storage.for_device()).await;
    for scan in ["first", "second"] {
        let unlocked = phone.keys.sequence.unlock().await;
        assert!(
            matches!(&unlocked, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == ben.identity.member()),
            "{scan} scan: {unlocked:?}"
        );
    }
    let end = ana.database.applied_slot().await.unwrap();
    ana.replace_member_keys_for(ben.identity.member(), prepared.keys().public_keys())
        .await
        .unwrap();
    opens_from_where_it_stopped(&phone, end).await;
    for device in [&ana, &ben, &phone] {
        device.database.close().await.unwrap();
    }
}

/// §13.1: each scan of a phone no copy names reports the store key it lacks,
/// until an admin admits its pair, and the next scan opens the copy that
/// admission carries. The store has no floor.
#[tokio::test]
async fn a_pair_without_a_copy_scans_as_lacking_the_key_until_an_admission_binds_it() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let phone = group.newcomer(group.member(12), group.storage.for_device()).await;
    let key = group.ring.store_key_ids().next().unwrap();
    for scan in ["first", "second"] {
        let unlocked = phone.keys.sequence.unlock().await;
        assert!(
            matches!(&unlocked, Err(SyncError::KeyUnavailable { key: missing, .. }) if *missing == key),
            "{scan} scan: {unlocked:?}"
        );
    }
    let end = ana.database.applied_slot().await.unwrap();
    coven_sync_operations::test_support::admit_as_admin(
        &group,
        &ana.keys.operations,
        &phone,
        &phone.identity,
    )
    .await;
    opens_from_where_it_stopped(&phone, end).await;
    for device in [&ana, &phone] {
        device.database.close().await.unwrap();
    }
}

use coven_crypto::custody::Keychain;
use coven_crypto::SecretBytes;
use coven_foundation::clock::HANG_GUARD;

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
    let mut group = KeysGroup::new();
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
        let candidate = ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys();
        let winning = if same_candidate {
            candidate
        } else {
            coven_format::test_utils::keys_from_seed(12).public_keys()
        };
        ben.replace_member_keys_for(ana.identity.member(), winning).await.unwrap();
        resume.send(()).unwrap();
        (candidate, winning)
    };
    let (result, (candidate, winning)) = tokio::join!(ana.keys.replace_member_keys(), compete);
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
    let identity = ana.member.read().unwrap().unwrap();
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
        let (owner, _) = ana.restore_codes(Keychain::in_memory("competing-candidate").unwrap());
        owner.replace_member_keys(ana.keys.clone()).await.unwrap();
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
        assert!(matches!(ana.pass().await, Err(SyncError::MemberKeysReplaced { .. })));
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
            ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys(),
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
    let group = KeysGroup::new();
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
            coven_storage::ObjectPrefix::device_files(group.store, ana.device),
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
    let result = tokio::time::timeout(HANG_GUARD, ana.keys.replace_member_keys())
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
    let installed =
        tokio::time::timeout(HANG_GUARD, ana.keys.replace_member_keys()).await.unwrap().unwrap();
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
    let group = KeysGroup::new();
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
            coven_storage::ObjectPrefix::device_files(group.store, ana.device),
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
    let (owner, store) = ana.restore_codes(keychain.clone());
    store.set_restore_code(&SecretBytes::new(b"old code".to_vec())).unwrap();
    keychain.fail_operations_after(&[0]);
    let result = owner.replace_member_keys(ana.keys.clone()).await;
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
    owner.replace_member_keys(ana.keys.clone()).await.unwrap();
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

/// §6.7 and §19.1: a pass that resumes a self-replacement past the failure
/// its last attempt met ends that failure's wait, so a later failure for the
/// same reason is new and logs again.
#[tokio::test]
async fn a_resumed_replacement_past_its_failure_ends_its_wait() {
    let group = KeysGroup::new();
    let ana = group.created().await;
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
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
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
    assert!(ana.waits.remaining(wait).is_some());
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.pass().await.unwrap();
    // The binding applied; only the code refresh is left.
    assert!(ana.database().operation(id).await.unwrap().is_some());
    assert!(ana.database().operation_pending::<PendingRecord>(id).await.unwrap().is_none());
    assert_eq!(ana.waits.remaining(wait), None, "the failure's wait ended");
    assert!(
        ana.waits.log_failure(&failed.subject, &failed.reason, &SyncError::NoStorage),
        "the same failure after the resume is new"
    );
    ana.database().close().await.unwrap();
}

/// The journal entries that bind a self-replacement's candidate.
async fn entries(device: &KeysDevice) -> usize {
    let records = device.database().operations().await.unwrap();
    records
        .iter()
        .filter(|record| record.started_by == "member-keys" && record.kind != "member-keys")
        .count()
}

/// §11.4: asking again runs the journaled entry and returns its error, and
/// the journal keeps that one entry.
#[tokio::test]
async fn asking_again_to_replace_ones_keys_runs_the_journaled_entry() {
    let group = KeysGroup::new();
    let ana = group.created().await;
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
    for _ in 0..2 {
        assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
        assert_eq!(entries(&ana).await, 1);
    }
    let candidate = ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys();
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let installed = ana.keys.replace_member_keys().await.unwrap();
    assert_eq!(installed.keys().public_keys(), candidate);
    assert_eq!(entries(&ana).await, 0);
    ana.database().close().await.unwrap();
}

/// An interrupted replacement whose entry fails again as a pass resumes it
/// keeps that one entry and the pass goes on; a later pass finishes it. The
/// same with another operation journaled and ready, which waits for the
/// entry's claim (§11.4).
async fn a_pass_leaves_a_failing_replacement_entry(beside_a_rename: bool) {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let rename = match beside_a_rename {
        true => Some(
            ana.keys
                .operations
                .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
                .await,
        ),
        false => None,
    };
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
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    let candidate = ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys();

    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert!(ana.database().current_claim().await.unwrap().is_some());
    if let Some(rename) = rename {
        let pending = ana.database().operation_pending::<PendingRecord>(rename).await.unwrap();
        assert_eq!(pending, None);
    }

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 0);
    // The binding retired the pair that pass signs with, so the rename
    // runs in the next one, with the pair just installed (§12.3).
    if rename.is_some() {
        ana.pass().await.unwrap();
    }
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.members[&ana.identity.member()].keys, candidate);
    assert_eq!(ana.member.read().unwrap().unwrap().keys().public_keys(), candidate);
    if let Some(rename) = rename {
        assert!(matches!(
            ana.keys.operations.outcome(rename).await,
            Some(ChangeOutcome::Landed(_))
        ));
    }
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_pass_leaves_a_failing_replacement_entry;
    a_pass_leaves_a_failing_replacement_entry_and_finishes_it_later(false);
    a_pass_leaves_a_failing_replacement_entry_beside_a_waiting_rename(true);
}

/// The entry lands while the replacement's own wait still holds: the same
/// pass installs the pair, since installing claims nothing and until then
/// nothing else does (§12.3).
#[tokio::test]
async fn a_landed_entry_is_installed_before_the_replacements_wait_ends() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let claim = ana.database().current_claim().await.unwrap().unwrap().work;
    let coven_database::ClaimWork::Operation(entry) = claim else {
        panic!("the entry's claim is open: {claim:?}");
    };
    // The app retries the entry alone.
    ana.history.retry_operation(entry).await.unwrap();
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// The entry's slot lands, its claim still open, and both records wait for the
/// app: the next pass reads the slot, ends the claim and installs the pair.
#[tokio::test]
async fn a_pass_ends_a_landed_entrys_claim_whatever_the_records_wait_for() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    // The copies of the store's key and the private circle's land, then the
    // replacement's slot, whose reply is lost.
    let slot = coven_storage::ObjectPath::slot(group.store, (next + 2).try_into().unwrap());
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            lose_reply_at: [slot].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    assert!(ana.database().current_claim().await.unwrap().is_some());
    let waiting: Vec<_> =
        ana.database().pending::<PendingRecord>().await.unwrap().into_iter().collect();
    assert_eq!(waiting.len(), 2, "{waiting:?}");
    for record in waiting {
        let reason = PendingReason::Failed(LocalFailure::KeyCustody);
        ana.database()
            .record_operation_retry(PendingRecord::new(record.subject, reason), None)
            .await
            .unwrap();
    }
    ana.pass().await.unwrap();
    assert!(ana.database().current_claim().await.unwrap().is_none());
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// A call of the app that lands an interrupted replacement's entry claims
/// nothing with the pair it retired, and journals no request of its own. The
/// rename it left has no record, and lands once the pair is installed
/// (§12.3).
#[tokio::test]
async fn a_call_claims_nothing_with_a_retired_pair() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let rename = ana
        .keys
        .operations
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    let journaled = ana.database().operations().await.unwrap().len();
    let called = ana.keys.rotate_key(coven_merge::Audience::Store).await;
    assert!(
        matches!(called, Err(SyncError::Database(coven_database::DbError::MemberKeysChanging))),
        "{called:?}"
    );
    // The entry landed and ended; the rotation was never journaled.
    assert_eq!(ana.database().operations().await.unwrap().len(), journaled - 1);
    assert_eq!(ana.database().operation_pending::<PendingRecord>(rename).await.unwrap(), None);
    for _ in 0..2 {
        ana.pass().await.unwrap();
    }
    assert_installed(&ana).await;
    assert!(matches!(ana.keys.operations.outcome(rename).await, Some(ChangeOutcome::Landed(_))));
    ana.database().close().await.unwrap();
}

/// Nothing sends while an operation's claim is open, so a replacement whose
/// queue hasn't drained waits for that claim: neither a pass nor the app's
/// call journals an entry or keeps a new pair. A later pass finishes it with
/// no second call (§11.4, §12.3).
#[tokio::test]
async fn an_undrained_replacement_waits_for_an_open_claim() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    insert(ana.database(), "a", "queued before the replacement").await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    let snapshot = journal_snapshot(&ana).await;
    // The write lands, and the snapshot's announcement keeps its claim open.
    ana.storage.set_faults(refused_slot(&group, next + 1)).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(
        ana.database().current_claim().await.unwrap().unwrap().work,
        coven_database::ClaimWork::Operation(snapshot)
    );
    let called = ana.keys.replace_member_keys().await;
    assert!(
        matches!(&called, Err(SyncError::Pending(record))
            if record.reason == PendingReason::Waits(Prerequisite::SequenceCatchUp)),
        "{called:?}"
    );
    assert_eq!(entries(&ana).await, 0);
    assert!(ana.member.read().unwrap().unwrap().candidate().is_none());

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(600));
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// A first call to replace the keys meets another operation's open claim. It
/// returns the wait, and a later pass finishes the replacement with no second
/// call (§11.4, §12.3).
#[tokio::test]
async fn a_first_replacement_behind_an_open_claim_finishes_in_a_later_pass() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    journal_snapshot(&ana).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    ana.pass().await.unwrap();
    assert!(ana.database().current_claim().await.unwrap().is_some());
    let called = ana.keys.replace_member_keys().await;
    assert!(
        matches!(&called, Err(SyncError::Pending(record))
            if record.reason == PendingReason::Waits(Prerequisite::SequenceCatchUp)),
        "{called:?}"
    );

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(600));
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// The slot of `group` at `number`, whose create the network fails.
fn refused_slot(group: &KeysGroup, number: u64) -> coven_storage::test_utils::Faults {
    let path = coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    coven_storage::test_utils::Faults {
        create_failures: [(path, (coven_storage::StorageFailure::Network, 500))].into(),
        ..coven_storage::test_utils::Faults::none()
    }
}

/// Journal a store snapshot as coven's own work.
async fn journal_snapshot(device: &KeysDevice) -> coven_database::OperationId {
    let request =
        coven_sync_operations::Request::Snapshot(coven_sync_operations::SnapshotRequest {
            audience: coven_merge::Audience::Store,
            purpose: coven_format::sequence::Purpose::Ordinary,
        });
    device
        .keys
        .operations
        .start_request_row(request, coven_database::operation_kind::COVEN)
        .await
        .unwrap()
}

/// `device`'s replacement has installed the pair the history binds, and only
/// its restore code is left.
async fn assert_installed(device: &KeysDevice) {
    let state = device.database().store_state().await.unwrap();
    let installed = device.member.read().unwrap().unwrap();
    assert_eq!(state.members[&device.identity.member()].keys, installed.keys().public_keys());
    assert_ne!(installed.keys().public_keys(), device.identity.keys().public_keys());
    assert_eq!(entries(device).await, 0);
}

/// A bug the replacement's entry hits reaches the sink once for each
/// attempt: as the pass that journals it hands the error to the replacement,
/// and as a later pass resumes it, after the app's retry (E15).
#[tokio::test]
async fn a_bug_in_a_replacement_entry_reaches_the_sink_once() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    insert(ana.database(), "a", "queued before the replacement").await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let slot =
        |number: u64| coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    // The call stops while the queue drains, with no entry journaled.
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(slot(next), (coven_storage::StorageFailure::Network, 500))].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    assert_eq!(entries(&ana).await, 0);
    let bug = coven_foundation::task::Bug::new("create an object", "the provider broke");
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_bugs: [(slot(next + 1), bug.clone())].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert!(ana.database().current_claim().await.unwrap().is_some());
    assert_eq!(group.bugs.take(), std::slice::from_ref(&bug));
    // A bug on an app's operation waits for the app's retry.
    let entry = ana.database().current_claim().await.unwrap().unwrap().work;
    let coven_database::ClaimWork::Operation(entry) = entry else {
        panic!("the entry's claim is open: {entry:?}");
    };
    ana.history.retry_operation(entry).await.unwrap();
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert_eq!(group.bugs.take(), [bug]);
    ana.database().close().await.unwrap();
}

/// A finished replacement leaves no entry that a later one could take for
/// its own: the next replacement binds its own candidate.
#[tokio::test]
async fn a_second_self_replacement_binds_its_own_candidate() {
    let mut group = KeysGroup::new();
    group.custody = Custody::Passphrase;
    let ana = group.device(1).await;
    group.create(&ana).await;
    let (owner, _) = ana.restore_codes(Keychain::in_memory("second-replacement").unwrap());
    let mut bound = Vec::new();
    for _ in 0..2 {
        owner.replace_member_keys(ana.keys.clone()).await.unwrap();
        assert!(ana.database().operations().await.unwrap().is_empty());
        let state = ana.database().store_state().await.unwrap();
        bound.push(state.members[&ana.identity.member()].keys);
        assert_eq!(
            ana.member.read().unwrap().unwrap().keys().public_keys(),
            bound[bound.len() - 1]
        );
    }
    assert_ne!(bound[0], bound[1]);
    owner.close().await;
    ana.database().close().await.unwrap();
}

/// An admin replacing their own pair uses `replace_member_keys`: aiming
/// `replace_member_keys_for` at themselves is refused as not allowed and
/// journals nothing (E9).
#[tokio::test]
async fn an_admin_targeting_themselves_with_replace_for_is_refused() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let slot = ana.database().applied_slot().await.unwrap();
    let before = ana.database().store_state().await.unwrap().members[&ana.identity.member()].keys;
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();

    let result = ana.replace_member_keys_for(ana.identity.member(), keys).await;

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
    let group = KeysGroup::new();
    let ana = group.device(1).await;
    let newcomer = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(coven_foundation::id_source::IdSource::new_id(
            group.ids.as_ref(),
        )),
        coven_format::test_utils::keys_from_seed(9),
    );
    group.create(&ana).await;
    insert(&ana.database, "before", "under the old pair").await;
    ana.pass().await.unwrap();
    let (codes, _) =
        ana.restore_codes(coven_crypto::custody::Keychain::in_memory("newcomer-verifies").unwrap());
    codes.replace_member_keys(ana.keys.clone()).await.unwrap();
    insert(&ana.database, "after", "under the new pair").await;
    // The old pair's copies expose the store key: this pass rotates it, and
    // the write waits for the replacement key.
    ana.pass().await.unwrap();
    ana.pass().await.unwrap();
    assert!(ana.database.pending::<PendingRecord>().await.unwrap().is_empty());

    let ben = group.newcomer(newcomer, group.storage.for_device()).await;
    let role = coven_format::admin::MemberRole::Member;
    ana.keys
        .operations
        .administer_admission(admission(&ben, role, group.access("newcomer"), "Newcomer"))
        .await
        .unwrap();
    ben.pass().await.unwrap();

    assert_eq!(rows(&ben.database).await, rows(&ana.database).await);
    assert_eq!(rows(&ben.database).await.len(), 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}
