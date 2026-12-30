//! A circle's rebuild and its holders' raises land in either order, and a write
//! ahead of a rebuilt circle is kept or lost as its capture says (§16.6, §18.3).
#![cfg(feature = "test-utils")]
use coven_database::{Migration, OldWrites, Replacement, RowIdentity, SyncedTable};
use coven_merge::Audience;
use coven_sync::test_support::app_updates::{
    self, group_migration, group_tables, raise, raises_of_the_store, read, send, settle,
    update_app, Installs, Raises,
};
use coven_sync::test_support::group::*;

const EARLY: &str = "00000000-0000-4000-8000-000000000001";

const HELD: &str = "00000000-0000-4000-8000-000000000003";

const LATE: &str = "00000000-0000-4000-8000-000000000002";

const ROW: &str = "00000000-0000-4000-8000-0000000000a1";

/// Garden's creator, Ana, holds it, and Ben, on the new app, is added to it
/// while her app is still on the old one: both will raise Garden at version 2,
/// she by capturing what she holds and he by rebuilding it.
async fn two_raisers() -> (Group, Device, Device, coven_foundation::id_source::CircleId) {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    (group, ana, ben, garden)
}

/// What a device holds of Garden once both raisers are done: one raise
/// established by `raiser`, no capture and no raise left to publish.
async fn assert_raised_by(
    device: &Device,
    garden: coven_foundation::id_source::CircleId,
    raiser: &Device,
) {
    let state = device.database().store_state().await.unwrap();
    let circle = Audience::Circle(garden);
    assert_eq!(state.reached(&circle), 2);
    assert_eq!(state.schema[&circle].snapshot.device, raiser.device_id());
    assert!(device.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(device.database().raise_captures().await.unwrap().is_empty());
    assert!(device.database().operations().await.unwrap().is_empty());
    assert_eq!(pins(device.database()).await, [(EARLY.to_string(), "early".to_string())]);
}

/// Ana's update captures Garden, and Ben's rebuild of Garden raises it first.
/// His raise is the one every device establishes: Ana loads it, drops her
/// capture, and her own raise of Garden is never published (§18.8).
#[tokio::test]
async fn a_rebuilds_raise_that_lands_first_replaces_a_holders_capture() {
    let (group, ana, ben, garden) = two_raisers().await;
    let ana = group.reopen(ana).await;
    assert!(!ana.database().raise_captures().await.unwrap().is_empty());
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    assert_raised_by(&ben, garden, &ben).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    assert_raised_by(&ana, garden, &ben).await;
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben queued his marker for Garden's rebuild, and Ana's raise of it lands
/// before the marker does. Loading her raise ends his wait: the rebuild never
/// runs and he holds no capture of Garden (§18.8).
#[tokio::test]
async fn a_holders_raise_that_lands_first_ends_a_rebuilds_wait() {
    let (group, ana, ben, garden) = two_raisers().await;
    ben.sync.pass().await.unwrap();
    assert!(ben
        .database()
        .rebuilds_waiting()
        .await
        .unwrap()
        .contains_key(&Audience::Circle(garden)));
    let ana = group.reopen(ana).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    for _ in 0..6 {
        ben.sync.pass().await.unwrap();
    }
    assert_raised_by(&ben, garden, &ana).await;
    assert_raised_by(&ana, garden, &ana).await;
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana's app migrates while she holds Garden. Ben, still on the old app, pins
/// in Garden after her migration and before her raise. A held circle is raised
/// like the store: from the rows she held, in place, with no gate and no
/// rebuild, so Ben's pin is a late write, which the migration's `Drop` keeps
/// as a lost value (§18.3, §18.6).
#[tokio::test]
async fn a_write_landing_between_a_holders_migration_and_its_raise_is_a_lost_value() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let circle = Audience::Circle(garden);
    assert!(ana.database().raise_captures().await.unwrap().iter().any(|c| c.audience == circle));
    assert!(ana.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ana.database().reloading_audiences().await.unwrap().is_empty());
    pin(ben.database(), LATE, garden, "late").await;
    ben.sync.pass().await.unwrap();
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&circle), 2);
    assert_eq!(state.schema[&circle].snapshot.device, ana.device_id());
    assert!(ana.database().raise_captures().await.unwrap().is_empty());
    assert!(ana.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(pins(ana.database()).await, [(EARLY.to_string(), "early".to_string())]);
    assert_eq!(ana.database().lost_values().await.unwrap().len(), 1);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana made a snapshot of Garden on the old app, pinned after it, added Ben,
/// who is on the new app, and then stopped: no device holds Garden at version
/// 1 beyond what she sent. Ben rebuilds it from her snapshot and the slots
/// after it, and raises it without anyone's help (§18.3).
#[tokio::test]
async fn a_member_past_the_circles_version_rebuilds_it_from_an_old_snapshot_with_no_holder() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    pin(ana.database(), LATE, garden, "late").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device_id());
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(
        pins(ben.database()).await,
        [(EARLY.to_string(), "early".to_string()), (LATE.to_string(), "late".to_string())]
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana, who would capture Garden when her app updates, is removed from it by
/// Cy, on the old app, before she updates, so she holds nothing to capture.
/// Cy never updates. Ben, on the new app since before he was added, rebuilds
/// Garden and raises it with every pin kept, which no holder's update did
/// (§18.3).
#[tokio::test]
async fn a_circle_whose_updating_holder_left_is_raised_by_a_members_rebuild() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let cy = group.device(3).await;
    group.admit(&ana, &cy).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    pin(ana.database(), LATE, garden, "late").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    cy.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    for member in [ben.identity.member(), cy.identity.member()] {
        ana.sync
            .operations()
            .administer(coven_format::admin::StoreChange::AddCircleMember {
                circle: garden,
                member,
            })
            .await
            .unwrap();
    }
    cy.sync.pass().await.unwrap();
    cy.sync.keys().remove_circle_member(garden, ana.identity.member()).await.unwrap();
    ana.sync.pass().await.unwrap();
    let ana = group.reopen(ana).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    assert!(ana.database().raise_captures().await.unwrap().is_empty());
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device_id());
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(
        pins(ben.database()).await,
        [(EARLY.to_string(), "early".to_string()), (LATE.to_string(), "late".to_string())]
    );
    for device in [&ana, &ben, &cy] {
        device.database().close().await.unwrap();
    }
}

/// Ana's app migrated to version 2 and she made Garden, whose base is 2, while
/// the store's raise had not gone out: the store is still at version 1, and
/// its newest snapshot is. Ben's app is at version 4 when he is added to
/// Garden, so he rebuilds Garden from 2 to 4. His rebuild has only the store's
/// version 1 snapshot to start from, so it migrates the store alone to version
/// 2 before it loads Garden (§18.3).
#[tokio::test]
async fn a_circle_made_ahead_of_the_store_is_rebuilt_with_the_store_migrated_alone() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert(ana.database(), ROW, "store row").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    group.version.store(4, std::sync::atomic::Ordering::SeqCst);
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 4);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device_id());
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(rows(ben.database()).await, [(ROW.to_string(), "store row".to_string())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben rebuilds Garden at version 2, and his app migrates again, to version 4,
/// before his raise of Garden goes out. The second migration captures Garden
/// as it captures any audience he holds, so his raise is the rows migrated
/// from 2 to 4, and Ana, who held Garden at version 1 and updates after it,
/// loads it and holds the same rows (§18.3, §18.5).
#[tokio::test]
async fn a_second_breaking_migration_after_a_rebuild_captures_the_rebuilt_circle() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    // His app doesn't publish raises yet, so the rebuilt Garden stays captured.
    group.raises.store(false, std::sync::atomic::Ordering::SeqCst);
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    // Ben's third pass installs the rebuilt Garden and captures it, before
    // the raise is published.
    let circle = Audience::Circle(garden);
    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    let captures = ben.database().raise_captures().await.unwrap();
    assert!(
        captures.iter().any(|capture| capture.audience == circle),
        "the rebuild installed Garden with a capture"
    );
    assert_eq!(ben.database().store_state().await.unwrap().reached(&circle), 0);

    let held = ben.ring();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    group.version.store(4, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ben.persist_ring(&held);
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&circle), 4);
    assert_eq!(state.schema[&circle].snapshot.device, ben.device_id());
    assert!(ben.database().raise_captures().await.unwrap().is_empty());
    assert_eq!(pins(ben.database()).await, [(EARLY.to_string(), "early".to_string())]);

    let ana = group.reopen(ana).await;
    for _ in 0..3 {
        ana.sync.pass().await.unwrap();
    }
    assert_eq!(pins(ana.database()).await, pins(ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana holds Garden, migrates to 2 and pins `held` in Garden, and updates to
/// 3: the addition moves her capture over the pin, so it goes out before her
/// raise, which her refused snapshot creates keep from landing. Ben, on 3
/// since before, is then added to Garden and rebuilds it at version 1.
async fn ana_sends_a_pin_ahead_of_garden(
) -> (Group, Device, Device, coven_foundation::id_source::CircleId) {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(3, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    pin(ana.database(), HELD, garden, "held").await;
    group.version.store(3, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let circle = Audience::Circle(garden);
    ana.storage.set_faults(refuse_snapshots(&group, &ana, &[Audience::Store, circle])).await;
    ana.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    (group, ana, ben, garden)
}

/// What `device` holds of Garden once `raiser`'s raise of it is established:
/// the early pin as a row, and `held` as a row or as one frozen lost value
/// replaced by version 2's breaking change.
async fn assert_held_after_raise(
    device: &Device,
    garden: coven_foundation::id_source::CircleId,
    raiser: &Device,
    held_as_row: bool,
) {
    let state = device.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, raiser.device_id());
    let mut rows = vec![(EARLY.to_string(), "early".to_string())];
    let lost = device.database().lost_values().await.unwrap();
    if held_as_row {
        rows.push((HELD.to_string(), "held".to_string()));
        assert!(lost.is_empty(), "{lost:#?}");
    } else {
        assert_eq!(lost.len(), 1, "{lost:#?}");
        assert_eq!(lost[0].table, "pins");
        assert_eq!(lost[0].key, coven_database::RowKey::from(HELD));
        assert!(lost[0].frozen);
        assert_eq!(lost[0].replaced_by, Replacement::SchemaChange { version: 2 });
    }
    assert_eq!(pins(device.database()).await, rows);
}

/// Ben's rebuild of Garden reads Ana's pin, made at version 2 and sent before
/// her raise, above the version he rebuilds at. His raise lands first, and
/// every device holds the pin as a lost value, not nowhere (§18.3).
#[tokio::test]
async fn a_captured_write_ahead_of_a_rebuilt_circle_is_a_lost_value_everywhere() {
    let (_group, ana, ben, garden) = ana_sends_a_pin_ahead_of_garden().await;
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    for device in [&ana, &ben] {
        assert_held_after_raise(device, garden, &ben, false).await;
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// The same race the other way round: Ben's snapshots of Garden are refused
/// after his rebuild installs, so Ana's raise is established. It carries her
/// pin as a row, and loading it replaces Ben's rebuilt lost value.
#[tokio::test]
async fn a_writers_raise_landing_before_the_rebuilders_keeps_its_captured_write() {
    let (group, ana, ben, garden) = ana_sends_a_pin_ahead_of_garden().await;
    ben.storage.set_faults(refuse_snapshots(&group, &ben, &[Audience::Circle(garden)])).await;
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(3600));
    for _ in 0..10 {
        ana.sync.pass().await.unwrap();
    }
    ben.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    for _ in 0..10 {
        ben.sync.pass().await.unwrap();
    }
    for device in [&ana, &ben] {
        assert_held_after_raise(device, garden, &ana, true).await;
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// The app whose version 2 inserts a pin into the store and renames `notes` to
/// `memos`, and whose version 3 copies the titles of that pin and of the memo
/// into each circle's pins. Both versions are breaking.
fn inserting_and_renaming(version: usize) -> app_updates::App {
    let renamed = || {
        let memos = SyncedTable::new("memos", RowIdentity::SharedKey);
        vec![memos, group_tables().pop().unwrap()]
    };
    let migrations = [
        group_migration(),
        Migration::breaking(
            2,
            "memos",
            "INSERT INTO pins(id,audience,title)
               VALUES('00000000-0000-4000-8000-0000000000a2','store','inserted');
             ALTER TABLE notes RENAME TO memos",
            OldWrites::Drop,
            group_tables(),
        ),
        Migration::breaking(
            3,
            "copies",
            "ALTER TABLE pins ADD COLUMN inserted TEXT; ALTER TABLE pins ADD COLUMN renamed TEXT;
             UPDATE pins SET
               inserted=(SELECT title FROM pins
                 WHERE id='00000000-0000-4000-8000-0000000000a2'),
               renamed=(SELECT title FROM memos
                 WHERE id='00000000-0000-4000-8000-0000000000a1')
               WHERE audience<>'store'",
            OldWrites::Drop,
            renamed(),
        ),
    ];
    app_updates::App {
        tables: renamed(),
        migrations: migrations.into_iter().take(version).collect(),
        raises: Raises::ByTheTest,
        installs: Installs::Update,
        joining: None,
    }
}

/// How Ben's app goes from version 1 to version 3.
#[derive(Clone, Copy, PartialEq)]
enum Updates {
    /// Through version 2, whose marker lands before the next update, so his
    /// rebuild runs version 2 over the store under that marker.
    OneByOne,
    /// In one open, so he has no marker of version 2.
    InOneOpen,
}

/// Ana makes Garden on version 2 while the store is at version 1, and adds Ben,
/// who reads that only after his update to version 3, so he rebuilds Garden:
/// version 2 runs over the store alone, inserting a row and renaming the table
/// of a landed one, and version 3 copies both rows' titles into Garden's pin
/// (§18.3).
async fn a_rebuild_after_a_migration_inserts_and_renames(updates: Updates) {
    let group = Group::new();
    let (ana, mut ben) = group.admitted().await;
    insert(ana.database(), ROW, "noted").await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    if updates == Updates::OneByOne {
        ben = update_app(&group, ben, inserting_and_renaming(2)).await;
        send(&ben).await;
    }
    let ana = update_app(&group, ana, inserting_and_renaming(2)).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    ana.sync
        .operations()
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    // Her pin waits for a raise of the store, and a raise to version 2 would let
    // Ben's rebuild start past that version. So she updates again: her next
    // breaking migration captures the pin, which sends it with no raise.
    let ana = update_app(&group, ana, inserting_and_renaming(3)).await;
    send(&ana).await;

    let ben = update_app(&group, ben, inserting_and_renaming(3)).await;
    let circle = Audience::Circle(garden);
    for _ in 0..4 {
        ben.sync.pass().await.unwrap();
    }
    let mut raised = Vec::new();
    if updates == Updates::OneByOne {
        // A rebuild of two steps waits for the store's shared state.
        assert!(ben.database().rebuilds_waiting().await.unwrap().contains_key(&circle));
        raise(&ben).await;
        raised.push(3);
        for _ in 0..4 {
            ben.sync.pass().await.unwrap();
        }
    }
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(raises_of_the_store(&ben).await, raised);
    assert_eq!(ben.database().store_state().await.unwrap().reached(&circle), 2);
    let copied = "SELECT title||' '||inserted||' '||renamed FROM pins WHERE audience<>'store'";
    assert_eq!(read(ben.database(), copied).await, ["early inserted noted"]);

    settle(&[&ben]).await;
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&circle), 3);
    assert_eq!(state.schema[&circle].snapshot.device, ben.device_id());
    assert_eq!(raises_of_the_store(&ben).await, [3]);
    assert_eq!(read(ben.database(), copied).await, ["early inserted noted"]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_rebuild_after_a_migration_inserts_and_renames;
    a_rebuild_migrates_the_store_alone_under_its_own_marker(Updates::OneByOne);
    a_rebuild_migrates_the_store_alone_with_no_marker_of_its_own(Updates::InOneOpen);
}
