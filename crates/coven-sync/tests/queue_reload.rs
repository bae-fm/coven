//! The writes a device queued before a reload keep their place through it:
//! a reset, a breaking raise, a circle that becomes readable and a member's
//! own key replacement (§16.5), against the Lean model's `queueReload`.

#![cfg(feature = "test-utils")]
use coven_database::DbError;
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync::test_support::group::{during_load, insert, pin, pins, rows, Device, Group};
use serde_json::{json, Value};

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
    let boundary = ana.history().await.boundaries.last().unwrap().boundary.clone();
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
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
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
    ben.read_forward().await;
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
    ben.read_forward().await;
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
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_queue_breaking_raise_matches_lean() {
    let (input, actual) = breaking_raise().await;
    assert_eq!(
        actual,
        coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
        "{input}"
    );
}

async fn newly_readable() -> (Value, Value) {
    use coven_format::admin::StoreChange;
    let group = Group::new();
    let ana = group.circle_device(1).await;
    let ben = group.circle_device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.invites().create_circle("Shared keys".into()).await.unwrap();
    pin(ana.database(), "7", circle, "loaded").await;
    ana.sync.pass().await.unwrap();
    let snapshot = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    ben.read_forward().await;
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
    let snapshot = ana.history().await.announcements[&snapshot].snapshot.clone();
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
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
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
        ana.restore_codes(coven_crypto::custody::Keychain::in_memory("queue-binding").unwrap());
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    let current = ana.member_identity();
    let history = ana.history().await;
    let signer = history.write_signer(&original).unwrap();
    let old_authenticates = signer == ana.identity.keys().public_keys().signing;
    let new_authenticates = signer == current.keys().public_keys().signing;
    let old = ana.check_binding(&ana.identity).await;
    assert!(matches!(&old, Err(coven_sync_base::SyncError::MemberKeysReplaced { .. })), "{old:?}");
    let new = ana.check_binding(&current).await;
    new.as_ref().unwrap();
    assert!(old_authenticates);
    assert!(!new_authenticates);
    let current_slot = ana.through().await;
    // Pre-existing originals drained before replacement; the same immutable
    // read-through on a new tail would demand that now-retired credential.
    assert!(ana.database().waiting_snapshot_headers().await.unwrap().is_empty());
    insert(ana.database(), "new", "new binding").await;
    let after = ana.database().waiting_snapshot_headers().await.unwrap().pop().unwrap();
    let after_send =
        ana.history().await.write_signer(&after).unwrap() == current.keys().public_keys().signing;
    assert!(after_send);
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    codes.replace_member_keys(ana.sync.keys().clone()).await.unwrap();
    let later = ana.check_binding(&current).await;
    let history = ana.history().await;
    assert!(
        matches!(&later, Err(coven_sync_base::SyncError::MemberKeysReplaced { .. })),
        "{later:?}"
    );
    let replacements: Vec<_> = history.cutoffs.iter().filter_map(|cutoff|
        matches!(cutoff.change, StoreChange::ReplaceMemberKeys { member, .. } if member == ana.identity.member()).then_some(cutoff.slot.get())).collect();
    let later_slot = ana.through().await;
    let generations: Vec<_> = history
        .bindings
        .iter()
        .filter(|b| b.member == ana.identity.member())
        .map(|b| b.keys.signing)
        .collect();
    let old_generation =
        generations.iter().position(|k| *k == ana.identity.keys().public_keys().signing).unwrap();
    let new_generation =
        generations.iter().position(|k| *k == current.keys().public_keys().signing).unwrap();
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
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_queue_self_replacement_matches_lean() {
    let (input, actual) = self_replacement().await;
    assert_eq!(
        actual,
        coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
        "{input}"
    );
}
