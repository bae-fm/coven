use super::{ReloadWork, Selection};
use crate::sequence_sync::sequence_reload::tests::stored_floor;
use crate::sequence_sync::tests::*;
use crate::SequenceSync;
use coven_database::DbError;
use coven_format::admin::StoreChange;
use coven_foundation::clock::HANG_GUARD;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync_base::SyncError;
use serde_json::{json, Value};

// §16.5: retention can remove the selected snapshot or its required suffix.
// The retained reload then ends with that error, and the next call selects
// afresh.
#[tokio::test]
async fn a_retained_reload_ends_when_retention_deletes_its_selection() {
    for (older_circle_coverage, departure) in [(false, false), (true, false), (true, true)] {
        retained_reload(older_circle_coverage, departure).await;
    }
}

async fn retained_reload(older_circle_coverage: bool, departure: bool) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    if departure {
        let keeper = ana.sync.invites().create_circle("Private".into()).await.unwrap();
        ana.sync.operations().snapshot(Audience::Circle(keeper)).await.unwrap();
    }
    let circle = if older_circle_coverage {
        let circle = ana.sync.invites().create_circle("Ana's".into()).await.unwrap();
        if departure {
            ana.sync
                .operations()
                .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
                .await
                .unwrap();
        }
        let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
        Some((circle, snapshot))
    } else {
        None
    };
    insert(ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    let first = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let old_target = ben.database().applied_slot().await.unwrap();
    let selected = if departure { circle.unwrap().1 } else { first };
    let old = ben.sync.history.lock().await.history().announcements[&selected].clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &old.snapshot).unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(path.clone(), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    assert!(ben.database().operations().await.unwrap().iter().any(|r| r.kind == "sequence-reload"));
    ben.storage.set_faults(Faults::none()).await;
    insert(ana.database(), "b", "covered by the newer floor").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let departed_at = if departure {
        ana.sync.operations().snapshot(Audience::Circle(circle.unwrap().0)).await.unwrap();
        ana.sync
            .keys()
            .remove_circle_member(circle.unwrap().0, ben.identity.member())
            .await
            .unwrap();
        Some(ana.database().applied_slot().await.unwrap())
    } else {
        None
    };
    insert(ana.database(), "suffix", "after the replacement snapshot").await;
    ana.sync.pass().await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.storage.status(&path).await.unwrap().is_none());
    let floor = stored_floor(&ana).await;
    assert_eq!(floor.header.first.get() > old.covers + 1, !older_circle_coverage);
    let ben = group.reopen(ben).await;
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(
        matches!(&result, Err(SyncError::Storage(error))
        if error.failure() == StorageFailure::NotFound),
        "{result:?}"
    );
    // A floor past the selection's coverage names the deleted slots before
    // any body is read.
    assert_eq!(
        format!("{result:?}").contains(&format!(
            "slots {} to {} this reload needs were deleted",
            old.covers + 1,
            floor.header.first.get() - 1
        )),
        !older_circle_coverage,
        "{result:?}"
    );
    assert!(ben
        .database()
        .operations()
        .await
        .unwrap()
        .iter()
        .all(crate::sequence_sync::sequence_retention::is_live_body));
    assert_eq!(ben.database().applied_slot().await.unwrap(), old_target);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert!(ben.database().applied_slot().await.unwrap() >= floor.header.first.get() - 1);
    if let Some(departed_at) = departed_at {
        // §16.5: the chosen followed set and installed prefix agree.
        assert!(ben.database().applied_slot().await.unwrap() >= departed_at);
        assert!(!ben
            .database()
            .store_state()
            .await
            .unwrap()
            .reads_circle(circle.unwrap().0, &ben.identity.member(),));
    }
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    assert!(ben
        .database()
        .operations()
        .await
        .unwrap()
        .iter()
        .all(crate::sequence_sync::sequence_retention::is_live_body));
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

async fn read(device: &Device) {
    let mut session = device.sync.history.lock().await;
    let mut ring = device.sync.history.keys.read().unwrap().unwrap();
    device.sync.sequence().read_forward(&mut session, &mut ring, &device.identity).await.unwrap();
}

async fn during_load(
    device: &Device,
    path: ObjectPath,
    write: impl std::future::Future<Output = ()>,
) {
    let (started, observed) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    device.storage.hold_next_read(path, started, held).await;
    tokio::time::timeout(HANG_GUARD, async {
        let loading = read(device);
        tokio::pin!(loading);
        tokio::select! {
            () = &mut loading => panic!("reload finished before its held snapshot read"),
            result = observed => result.unwrap(),
        }
        write.await;
        release.send(()).unwrap();
        loading.await;
    })
    .await
    .unwrap();
}

// An original authored without the reset has the same past whether queued
// before the reload gate or admitted through a hypothetical gate-free commit.
async fn reset(count: usize) -> (Value, Value) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ana.sync.operations().reset(Audience::Store).await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    let loaded_rows = rows(ana.database()).await;
    for key in ["queued0", "queued1", "queued2"].into_iter().take(count) {
        insert(ben.database(), key, "value").await;
    }
    let originals = ben.database().waiting_snapshot_headers().await.unwrap();
    let boundary =
        ana.sync.history.lock().await.history().boundaries.last().unwrap().boundary.clone();
    let reset_at = boundary.entry().get();
    let snapshot = boundary.snapshot().clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        assert!(matches!(
            ben.database()
                .write(|sql| {
                    sql.execute("INSERT INTO notes VALUES('during','value')", [])?;
                    Ok(())
                })
                .await,
            Err(DbError::AudienceReloading(Audience::Store))
        ));
    })
    .await;
    assert_eq!(ben.database().waiting_snapshot_headers().await.unwrap(), originals);
    let replayed = rows(ben.database()).await.len();
    assert_eq!(replayed, 0);
    assert!(ben.database().lost_values().await.unwrap().is_empty());
    let target = ben.database().applied_slot().await.unwrap();
    let version = ben.database().schema_version().await.unwrap();
    insert(ben.database(), "queued0", "value").await;
    let after = rows(ben.database()).await;
    assert_eq!(after, [("queued0".into(), "value".into())]);
    let waiting = ben.database().waiting_snapshot_headers().await.unwrap();
    assert_eq!(waiting.len(), count + 1);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(rows(ben.database()).await, after);
    assert_eq!(ben.database().waiting_snapshot_headers().await.unwrap(), waiting);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
    let header = |h: &coven_format::write_stream::WriteHeaderFrame, key: String| {
        json!({
        "number": h.header.position.number, "schema": h.header.schema_version,
        "read_through": h.header.read_through, "key": key})
    };
    let input = json!({"kind":"queueReload", "scenario":"reset", "applied":applied,
        "target":target, "reset":reset_at, "version":version,
        "loaded_rows":loaded_rows.into_iter().map(|r| r.0).collect::<Vec<_>>(),
        "queue":originals.iter().enumerate().map(|(key,h)| header(h,format!("queued{key}"))).collect::<Vec<_>>(),
        "after":header(waiting.last().unwrap(),"queued0".into())});
    (
        input,
        json!({"retained": originals.len(), "replayed": replayed, "after_replayed": after.len()}),
    )
}

#[tokio::test]
async fn reset_queue_preservation_does_not_make_an_unread_reset_writable() {
    reset(1).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_queue_reset_matches_lean() {
    let mut cases = Vec::new();
    for count in [1, 3] {
        let (input, actual) = reset(count).await;
        cases.push(coven_sync_base::test_support::LeanCase::new(input, actual));
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

async fn migrate(group: &Group, device: Device) -> Device {
    device.database().close().await.unwrap();
    open_migrated(group, device._temp, device.identity).await
}

fn pin_tables() -> Vec<coven_database::SyncedTable> {
    use coven_database::{RowIdentity, SyncedTable};
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}

async fn open_migrated(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
) -> Device {
    use coven_database::{DatabaseBuilder, Migration};
    use coven_foundation::files::StoreDirectories;
    let directory =
        StoreDirectories::new(temp.path().into(), coven_foundation::task::HeardBugs::shared())
            .store_dir(&group.store);
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(pin_tables())
        .migrations(vec![
            Migration::addition(1, "notes", "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,title TEXT NOT NULL)"),
            Migration::breaking(2, "titles", "CREATE INDEX titles ON notes(title);
                INSERT INTO notes SELECT 'derived',title FROM notes WHERE id='source'",
                coven_database::OldWrites::Convert(std::sync::Arc::new(|_| Ok(()))), Vec::new()),
        ])
        .open().await.unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

async fn breaking_raise() -> (Value, Value) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "source", "value").await;
    ana.sync.pass().await.unwrap();
    // Ben migrates before reading source; Ana migrates after it. Receiving
    // source through the converter cannot rerun the data-changing migration.
    let ben = migrate(&group, ben).await;
    assert!(rows(ben.database()).await.is_empty());
    let ana = migrate(&group, ana).await;
    read(&ben).await;
    assert_eq!(rows(ben.database()).await, [("source".into(), "value".into())]);
    assert_eq!(rows(ana.database()).await.len(), 2);
    ben.database().close().await.unwrap();
    let copy = tempfile::tempdir().unwrap();
    coven_foundation::files::copy_tree(ben._temp.path(), copy.path());
    let queued = open_migrated(&group, copy, ben.identity.clone()).await;
    let ben = open_migrated(&group, ben._temp, ben.identity).await;
    let before_rows = rows(queued.database()).await;
    let loaded_rows = rows(ana.database()).await;
    let before = queued
        .database()
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('derived','value')", [])?;
            Ok(())
        })
        .await;
    assert!(before.is_ok(), "{before:?}");
    let originals = queued.database().waiting_snapshot_headers().await.unwrap();
    let version = ana.database().schema_version().await.unwrap();
    let queued_version = originals.last().unwrap().header.schema_version;
    let new_schema = queued_version == version;
    assert!(new_schema);
    ana.sync.pass().await.unwrap();
    ana.sync.operations().raise_schema(Audience::Store, 2).await.unwrap();
    read(&ben).await;
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    let after = ben
        .database()
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES('derived','value')", [])?;
            Ok(())
        })
        .await;
    assert!(
        matches!(&after, Err(DbError::Sqlite(error))
        if error.to_string() == "UNIQUE constraint failed: notes.id"),
        "{after:?}"
    );
    for device in [&ana, &ben, &queued] {
        device.database().close().await.unwrap();
    }
    (
        json!({"kind":"queueReload", "scenario":"breakingRaise", "candidate":"derived",
        "before_rows":before_rows.into_iter().map(|r|r.0).collect::<Vec<_>>(),
        "loaded_rows":loaded_rows.into_iter().map(|r|r.0).collect::<Vec<_>>(),
        "queued_versions":[queued_version], "version":version}),
        json!({"before_allowed": before.is_ok(), "after_allowed": after.is_ok(), "new_schema":new_schema}),
    )
}

#[tokio::test]
async fn a_breaking_raise_changes_the_commit_key_check_even_at_the_new_schema() {
    breaking_raise().await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_queue_breaking_raise_matches_lean() {
    let (input, actual) = breaking_raise().await;
    assert_eq!(
        actual,
        coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
        "{input}"
    );
}

async fn circle_device(group: &Group, seed: u8) -> Device {
    use coven_database::{DatabaseBuilder, Migration, RowIdentity, SyncedTable};
    use coven_foundation::id_source::{IdSource, MemberId};
    let (temp, directory) = group.directory();
    let identity = coven_crypto::MemberIdentity::new(
        MemberId(group.ids.new_id()),
        coven_format::test_utils::keys_from_seed(seed),
    );
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("pins", RowIdentity::SharedKey)
                .key_columns(["audience", "id"])
                .audience_column("audience"),
        ])
        .migrations(vec![Migration::addition(
            1,
            "shared circle keys",
            "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE pins(id TEXT NOT NULL,audience TEXT NOT NULL,title TEXT NOT NULL,
                PRIMARY KEY(audience,id))",
        )])
        .open()
        .await
        .unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

async fn newly_readable() -> (Value, Value) {
    use coven_format::admin::StoreChange;
    let group = Group::new();
    let ana = circle_device(&group, 1).await;
    let ben = circle_device(&group, 2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Shared keys".into()).await.unwrap();
    pin(ana.database(), "7", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    read(&ben).await;
    let before_member =
        ben.database().store_state().await.unwrap().reads_circle(circle, &ben.identity.member());
    let before_rows = pins(ben.database()).await;
    let loaded_rows = pins(ana.database()).await;
    let before = ben
        .database()
        .write(move |sql| {
            sql.execute("INSERT INTO pins VALUES('8',?1,'fresh')", [circle.to_string()])?;
            Ok(())
        })
        .await;
    assert!(matches!(&before, Err(DbError::NotInCircle(_))), "{before:?}");
    // Observe the actual SQL key check before history is loaded. Membership
    // still refuses the transaction; projecting future membership cannot
    // change this key check into the check against the loaded rows.
    let (send, empty_key) = tokio::sync::oneshot::channel();
    let empty = ben
        .database()
        .write(move |sql| {
            let result =
                sql.execute("INSERT INTO pins VALUES('7',?1,'candidate')", [circle.to_string()]);
            send.send(result.is_ok()).unwrap();
            result?;
            Ok(())
        })
        .await;
    assert!(matches!(empty, Err(DbError::NotInCircle(_))), "{empty:?}");
    let empty_key_allowed = empty_key.await.unwrap();
    assert!(empty_key_allowed);
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    let snapshot =
        ana.sync.history.lock().await.history().announcements[&snapshot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        let during = ben
            .database()
            .write(move |sql| {
                sql.execute("INSERT INTO pins VALUES('8',?1,'fresh')", [circle.to_string()])?;
                Ok(())
            })
            .await;
        assert!(
            matches!(during, Err(DbError::AudienceReloading(Audience::Circle(c))) if c == circle)
        );
    })
    .await;
    let after_member =
        ben.database().store_state().await.unwrap().reads_circle(circle, &ben.identity.member());
    let loaded = ben
        .database()
        .write(move |sql| {
            sql.execute("INSERT INTO pins VALUES('7',?1,'candidate')", [circle.to_string()])?;
            Ok(())
        })
        .await;
    assert!(
        matches!(&loaded, Err(DbError::Sqlite(error))
        if error.to_string() == "UNIQUE constraint failed: pins.audience, pins.id"),
        "{loaded:?}"
    );
    let after = ben
        .database()
        .write(move |sql| {
            sql.execute("INSERT INTO pins VALUES('8',?1,'fresh')", [circle.to_string()])?;
            Ok(())
        })
        .await;
    assert!(after.is_ok(), "{after:?}");
    assert_eq!(
        pins(ben.database()).await,
        [("7".into(), "loaded".into()), ("8".into(), "fresh".into())]
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
    (
        json!({"kind":"queueReload", "scenario":"newlyReadable", "candidate":"8", "existing":"7",
        "before_member":before_member,"after_member":after_member,
        "before_rows":before_rows.into_iter().map(|r|r.0).collect::<Vec<_>>(),
        "loaded_rows":loaded_rows.into_iter().map(|r|r.0).collect::<Vec<_>>()}),
        json!({"before_allowed":before.is_ok(),"after_allowed":after.is_ok(),
        "empty_key_allowed":empty_key_allowed,"loaded_key_allowed":loaded.is_ok()}),
    )
}

#[tokio::test]
async fn a_new_circle_changes_membership_and_key_checks_when_history_installs() {
    newly_readable().await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_queue_newly_readable_matches_lean() {
    let (input, actual) = newly_readable().await;
    assert_eq!(
        actual,
        coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
        "{input}"
    );
}

async fn self_replacement() -> (Value, Value) {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(ana.database(), "old", "old binding").await;
    let original = ana.database().waiting_snapshot_headers().await.unwrap().pop().unwrap();
    let (codes, _) =
        codes(&ana, coven_crypto::custody::Keychain::in_memory("queue-binding").unwrap());
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    let current = ana.sync.history.member.read().unwrap().unwrap();
    let session = ana.sync.history.lock().await;
    let signer = session.history().write_signer(&original).unwrap();
    let old_authenticates = signer == ana.identity.keys().public_keys().signing;
    let new_authenticates = signer == current.keys().public_keys().signing;
    let old = ana.sync.history.check_binding(&session, &ana.identity);
    assert!(matches!(&old, Err(coven_sync_base::SyncError::MemberKeysReplaced { .. })), "{old:?}");
    let new = ana.sync.history.check_binding(&session, &current);
    new.as_ref().unwrap();
    assert!(old_authenticates);
    assert!(!new_authenticates);
    let current_slot = session.through();
    drop(session);
    // Pre-existing originals drained before replacement; the same immutable
    // read-through on a new tail would demand that now-retired credential.
    assert!(ana.database().waiting_snapshot_headers().await.unwrap().is_empty());
    insert(ana.database(), "new", "new binding").await;
    let after = ana.database().waiting_snapshot_headers().await.unwrap().pop().unwrap();
    let after_send = ana.sync.history.lock().await.history().write_signer(&after).unwrap()
        == current.keys().public_keys().signing;
    assert!(after_send);
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    let session = ana.sync.history.lock().await;
    let later = ana.sync.history.check_binding(&session, &current);
    assert!(
        matches!(&later, Err(coven_sync_base::SyncError::MemberKeysReplaced { .. })),
        "{later:?}"
    );
    let replacements: Vec<_> = session.history().cutoffs.iter().filter_map(|cutoff|
        matches!(cutoff.change, StoreChange::ReplaceMemberKeys { member, .. } if member == ana.identity.member()).then_some(cutoff.slot.get())).collect();
    let later_slot = session.through();
    let generations: Vec<_> = session
        .history()
        .bindings
        .iter()
        .filter(|b| b.member == ana.identity.member())
        .map(|b| b.keys.signing)
        .collect();
    let old_generation =
        generations.iter().position(|k| *k == ana.identity.keys().public_keys().signing).unwrap();
    let new_generation =
        generations.iter().position(|k| *k == current.keys().public_keys().signing).unwrap();
    drop(session);
    assert_eq!(rows(ana.database()).await.len(), 2);
    codes.close().await;
    ana.database().close().await.unwrap();
    (
        json!({"kind":"queueReload", "scenario":"selfReplacement", "replacements":replacements,
        "read_through":original.header.read_through, "after_read_through":after.header.read_through,
        "after_number":after.header.position.number,"after_schema":after.header.schema_version,
        "current":current_slot, "later":later_slot, "old_generation":old_generation,"new_generation":new_generation}),
        json!({"old_authenticates":old_authenticates,"new_authenticates":new_authenticates,
        "old_counts":old.is_ok(),"new_counts":new.is_ok(),"after_send":after_send,"later_counts":later.is_ok()}),
    )
}

#[tokio::test]
async fn a_replaced_binding_cannot_send_an_original_authored_before_it() {
    self_replacement().await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_queue_self_replacement_matches_lean() {
    let (input, actual) = self_replacement().await;
    assert_eq!(
        actual,
        coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
        "{input}"
    );
}

async fn newest_with_floor(damaged: bool) -> (Value, Value) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    insert(ana.database(), "newer", "after the floor").await;
    ana.sync.pass().await.unwrap();
    let newest = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    // Read without a whole pass: its retention would write a floor naming the
    // newest snapshot, and this floor must still name the older one.
    let mut session = ben.sync.history.lock().await;
    ben.sync
        .sequence()
        .read_forward(&mut session, &mut group.ring.clone(), &ben.identity)
        .await
        .unwrap();
    let [older] = session.floor().unwrap().header.snapshots[..] else {
        panic!("the floor names one store snapshot");
    };
    assert!(older < newest);
    let path = coven_sync_objects::snapshot_object::path(
        group.store,
        &session.history().announcements[&newest].snapshot,
    )
    .unwrap();
    let candidates: Vec<_> = session
        .history()
        .announcements
        .iter()
        .filter(|(_, a)| a.snapshot.audience == Audience::Store && session.history().usable(a))
        .map(|(slot, a)| json!({"slot":slot.get(),"audience":0,"covers":a.covers}))
        .collect();
    drop(session);
    // Hold both possible selections so the retained operation exposes which
    // announcement the public reload chose, independently of equal final rows.
    let old_path = coven_sync_objects::snapshot_object::path(
        group.store,
        &ana.sync.history.lock().await.history().announcements[&older].snapshot,
    )
    .unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [
                (path.clone(), StorageFailure::PermissionDenied),
                (old_path, StorageFailure::PermissionDenied),
            ]
            .into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    let record = ben.database().first_operation("sequence-reload").await.unwrap().unwrap();
    let ReloadWork::Loading { selections, .. } = serde_json::from_slice(&record.data).unwrap()
    else {
        panic!("reload must retain its selection")
    };
    let Selection::Stored((slot, _)) = &selections[0] else {
        panic!("store has announced snapshots")
    };
    assert_eq!(*slot, newest, "an existing floor must not select an older body");
    let actual = json!(slot.get());
    ben.storage.set_faults(Faults::none()).await;
    if damaged {
        group.storage.corrupt_byte(&path, 0).await.unwrap();
        assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
        assert!(ben.database().first_operation("sequence-reload").await.unwrap().is_some());
    } else {
        // A later announcement does not replace a selection already journaled.
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ben.sync.sequence().reload_from_snapshot().await.unwrap();
        assert!(ben.database().first_operation("sequence-reload").await.unwrap().is_none());
    }
    assert_eq!(rows(ben.database()).await, rows(ana.database()).await);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
    (json!({"kind":"selectReload","candidates":candidates}), actual)
}

#[tokio::test]
async fn an_explicit_reload_selects_the_newest_snapshot_even_with_a_floor() {
    for damaged in [false, true] {
        newest_with_floor(damaged).await;
    }
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN"]
async fn sequence_reload_selection_matches_lean() {
    let mut cases = Vec::new();
    for damaged in [false, true] {
        let (input, actual) = newest_with_floor(damaged).await;
        cases.push(coven_sync_base::test_support::LeanCase::new(input, actual));
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
}

/// A reload whose install committed before its history was installed in
/// memory rebuilds both from the committed state when it resumes. A read
/// that fails partway leaves the session's history and applied prefix as
/// they were, one pair, and the retried reload installs both.
#[tokio::test]
async fn a_resumed_install_that_fails_partway_leaves_history_and_prefix_together() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "applied by Ben").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    // The install committed; the session never heard of it.
    {
        let mut session = ben.sync.history.lock().await;
        session.applied(coven_sync_objects::history::History::default(), 0);
    }
    ben.database()
        .start_operation(coven_database::NewOperation {
            kind: coven_database::operation_kind::SEQUENCE_RELOAD.to_owned(),
            data: serde_json::to_vec(&ReloadWork::Installed).unwrap(),
            started_by: "reload_from_snapshot".to_owned(),
            pauses_writes: false,
        })
        .await
        .unwrap();
    ben.database().fail_applied_slots(1).await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    {
        let session = ben.sync.history.lock().await;
        assert_eq!(session.through(), 0);
        assert!(
            session.history().state.devices.is_empty(),
            "the history moved to the committed state while the prefix stayed behind"
        );
    }
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    {
        let session = ben.sync.history.lock().await;
        assert_eq!(session.through(), applied);
        assert!(ben.sync.history.registered(&session));
    }
    assert!(ben.database().operations().await.unwrap().is_empty());
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// A reload refuses writes only to its own audience: while a circle loads,
/// the store's rows stay writable (§2.1, §16.5).
#[tokio::test]
async fn a_reloading_circle_leaves_the_store_audience_writable() {
    let group = Group::new();
    let ana = circle_device(&group, 1).await;
    let ben = circle_device(&group, 2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Shared keys".into()).await.unwrap();
    pin(ana.database(), "7", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    read(&ben).await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    let snapshot =
        ana.sync.history.lock().await.history().announcements[&snapshot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        let circle_write = ben
            .database()
            .write(move |sql| {
                sql.execute("INSERT INTO pins VALUES('8',?1,'fresh')", [circle.to_string()])?;
                Ok(())
            })
            .await;
        assert!(
            matches!(circle_write, Err(DbError::AudienceReloading(Audience::Circle(c))) if c == circle),
            "{circle_write:?}"
        );
        insert(ben.database(), "during", "store write").await;
    })
    .await;
    assert!(rows(ben.database()).await.contains(&("during".into(), "store write".into())));
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// While Ben loads Gifts, which Ana just added him to, his writes to the
/// store go through; only his writes to Gifts wait for the load (§15.7).
#[tokio::test]
async fn other_audiences_take_writes_while_a_newly_readable_circle_loads() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    read(&ben).await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    let snapshot =
        ana.sync.history.lock().await.history().announcements[&snapshot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    during_load(&ben, path, async {
        insert(ben.database(), "during", "store write").await;
        let gifts = ben
            .database()
            .write(move |sql| {
                sql.execute(
                    "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000002',?1,'fresh')",
                    [circle.to_string()],
                )?;
                Ok(())
            })
            .await;
        assert!(
            matches!(gifts, Err(DbError::AudienceReloading(Audience::Circle(c))) if c == circle),
            "{gifts:?}"
        );
    })
    .await;
    assert_eq!(rows(ben.database()).await, [("during".into(), "store write".into())]);
    assert_eq!(pins(ben.database()).await.len(), 1);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Publishing waits for a retained reload (§11): while Ben's reload that
/// failed on a refused read waits for its retry, his snapshot is refused with
/// the reload's id, and once the reload ends it goes through.
#[tokio::test]
async fn publishing_waits_for_a_retained_reload() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "first").await;
    ana.sync.pass().await.unwrap();
    let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let announcement = ben.sync.history.lock().await.history().announcements[&slot].clone();
    let path =
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(path, StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    let reload = ben
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "sequence-reload")
        .expect("the failed reload is retained")
        .id;
    let refused = ben.sync.operations().snapshot(Audience::Store).await;
    assert!(matches!(&refused, Err(SyncError::ReloadPending(id)) if *id == reload), "{refused:?}");
    ben.storage.set_faults(Faults::none()).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    ben.sync.operations().snapshot(Audience::Store).await.unwrap();
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// §15.6: applied membership controls reading even when a retained key opens
/// a retry authored before departure; rejoining reloads the skipped history.
#[tokio::test]
async fn a_departed_reader_consumes_old_key_parts_unopened_until_rejoining() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let cy = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &cy).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: cy.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    cy.sync.pass().await.unwrap();
    assert_eq!(ben.sync.history.keys.read().unwrap().unwrap().circle_key_ids(circle).count(), 1);
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", circle, "before departure").await;
    insert(ana.database(), "store", "readable").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let leave = async {
        observed.await.unwrap();
        cy.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
        resume.send(()).unwrap();
    };
    let (sent, ()) = tokio::join!(ana.sync.pass(), leave);
    sent.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(ben.database()).await, [("store".into(), "readable".into())]);
    assert!(
        pins(ben.database()).await.is_empty(),
        "retaining a key does not retain reading permission"
    );
    assert!(ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(pins(ben.database()).await.len(), 1);
    for device in [&ana, &ben, &cy] {
        device.database().close().await.unwrap();
    }
}
