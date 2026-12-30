//! A device that restores a store with an app newer than the store's version
//! goes on syncing and has the store's rows (§13.1, §18.3). Until it
//! registers, each audience below its version waits for its rebuild with no
//! migration write.

#![cfg(feature = "test-utils")]

use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_sync::test_support::app_updates::{
    each_reads, edit, read, send, settle, update_app, Installs,
};
use coven_sync::test_support::around_migrations::*;
use coven_sync::test_support::group::{private_circle, Device, Group};
use coven_sync::test_support::sequence::MadeStores;

/// The note as Ana's first device wrote it before any device migrated: the
/// query that reads it, and what each device reads with it after the breaking
/// migration that `breaking` is.
fn written(breaking: Breaking) -> (&'static str, &'static str) {
    const TITLE_AND_COLOR: &str = "SELECT title||' '||color FROM notes WHERE id='note'";
    match breaking {
        Breaking::Upper => (TITLE_AND_COLOR, "ANA red"),
        Breaking::DropColor => ("SELECT title FROM notes WHERE id='note'", "ana"),
        Breaking::LeaveLateColorsOut | Breaking::DropOldWrites => (TITLE_AND_COLOR, "ana red"),
        Breaking::Rekey => unreachable!("the note's key moves"),
        Breaking::Rename => unreachable!("its pins move to another table"),
    }
}

/// Ana's old app writes the note that [`written`] reads, and sends it.
async fn write_before_the_migration(ana: &Device) {
    edit(ana, "UPDATE notes SET title='ana',color='red'").await;
    send(ana).await;
}

/// When [`publish_a_floor`] publishes: past the grace of the slots it deletes.
const FLOORED: std::time::Duration = coven_sync_base::GRACE.saturating_add(SECOND);
const SECOND: std::time::Duration = std::time::Duration::from_secs(1);

/// Ana's passes publish a floor, and retention deletes the slots it covers.
async fn publish_a_floor(group: &Group, ana: &Device) {
    group.clock.set(std::time::UNIX_EPOCH + FLOORED);
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > 1);
}

/// The devices of [`three`] after Ana has written her note and published a
/// floor that covers it.
async fn with_a_floor(breaking: Breaking) -> (Group, [Device; 3]) {
    static PUBLISHED: MadeStores = MadeStores::new();
    let group = Group::new();
    let (made, ()) = PUBLISHED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let [ana, ben, carol] = three_in(&group, Breaking::Upper).await;
            ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            write_before_the_migration(&ana).await;
            ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            publish_a_floor(&group, &ana).await;
            group.made([&ana, &ben, &carol], ()).await
        })
        .await;
    group.clock.set(std::time::UNIX_EPOCH + FLOORED);
    let devices = open_copies(&group, made, App::old(breaking)).await;
    (group, devices)
}

/// The devices of [`three`] after Ana has made her circle `garden`, with a pin
/// titled 'pin' in it, and written her note.
async fn with_a_garden(breaking: Breaking) -> (Group, [Device; 3], CircleId) {
    static GARDENED: MadeStores<CircleId> = MadeStores::new();
    let group = Group::new();
    let (made, garden) = GARDENED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let [ana, ben, carol] = three_in(&group, Breaking::Upper).await;
            let garden = circle(&ana, &[]).await;
            edit(&ana, "UPDATE pins SET title='pin'").await;
            send(&ana).await;
            write_before_the_migration(&ana).await;
            group.made([&ana, &ben, &carol], garden).await
        })
        .await;
    let devices = open_copies(&group, made, App::old(breaking)).await;
    (group, devices, garden)
}

/// Both devices read the note that the first wrote before the migration,
/// neither has a lost value, and each reads what the other writes after.
async fn go_on_together(devices: [Device; 2], breaking: Breaking) {
    let [first, restored] = &devices;
    settle(&[first, restored]).await;
    let (query, note) = written(breaking);
    for device in [first, restored] {
        assert_eq!(read(device.database(), query).await, [note]);
        let lost = device.database().lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
    }
    edit(first, "INSERT INTO notes(id,title) VALUES('then','first')").await;
    edit(restored, "INSERT INTO notes(id,title) VALUES('too','restored')").await;
    settle(&[first, restored]).await;
    let added = "SELECT title FROM notes WHERE id<>'note' ORDER BY id";
    each_reads(devices.into(), added, &["first", "restored"]).await;
}

/// The old app has published a floor, and no device has raised the store. The
/// laptop loads the floor's snapshots before it registers.
async fn from_a_floor(breaking: Breaking) {
    let (group, [ana, _ben, _carol]) = with_a_floor(breaking).await;
    let new = App::new(breaking);
    let laptop = newcomer(&group, &ana, new).await;
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, new).await;
    go_on_together([ana, laptop], breaking).await;
}

/// The pin's title after the breaking migration that `breaking` is.
fn pin(breaking: Breaking) -> &'static str {
    match breaking {
        Breaking::Upper => "PIN",
        _ => "pin",
    }
}

/// Ana raises the store and not her circle, and publishes a floor: the laptop
/// reads the store at its version and rebuilds the circle below it.
async fn from_a_floor_with_a_circle_below(breaking: Breaking) {
    let (group, [ana, _ben, _carol], garden) = with_a_garden(breaking).await;
    let new = App::new(breaking);
    // The circles' rebuilds start from a store snapshot at their version, and
    // the floor needs a snapshot of each circle, her private one's too.
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    for circle in [garden, private_circle(&ana).await] {
        ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().raise_schema(Audience::Store, 3).await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    publish_a_floor(&group, &ana).await;
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 0);
    let laptop = newcomer(&group, &ana, new).await;
    settle(&[&laptop, &ana]).await;
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), PINS).await, [pin(breaking)]);
    }
    go_on_together([ana, laptop], breaking).await;
}

/// Ana's new app makes a circle, which starts at its version, before she raises
/// the store, and she publishes a floor: the laptop loads the circle at its version
/// while the store waits.
async fn from_a_floor_with_a_circle_ahead(breaking: Breaking) {
    let (group, [ana, _ben, _carol], garden) = with_a_garden(breaking).await;
    let new = App::new(breaking);
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    for circle in [garden, private_circle(&ana).await] {
        ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    let shed = ana.invites().create_circle("Shed".into()).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(shed)).await.unwrap();
    let id = "00000000-0000-4000-8000-000000000002";
    edit(&ana, format!("INSERT INTO pins(id,audience,title) VALUES('{id}','{shed}','shed')")).await;
    publish_a_floor(&group, &ana).await;
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Store), 0);
    assert_eq!(state.reached(&Audience::Circle(shed)), 3);
    let laptop = newcomer(&group, &ana, new).await;
    settle(&[&laptop, &ana]).await;
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), PINS).await, [pin(breaking), "shed"]);
    }
    go_on_together([ana, laptop], breaking).await;
}

/// Ana's old app makes a circle after the laptop has loaded the store and
/// before it registers: that circle waits too.
async fn with_a_circle_made_before_the_registration(breaking: Breaking) {
    let (group, [ana, _ben, _carol]) = three(breaking).await;
    let new = App::new(breaking);
    write_before_the_migration(&ana).await;
    let laptop = restoring(&group, &ana, new).await;
    laptop.sync.pass().await.unwrap();
    let garden = circle(&ana, &[]).await;
    edit(&ana, "UPDATE pins SET title='pin'").await;
    send(&ana).await;
    laptop.sync.pass().await.unwrap();
    assert!(waiting_for_registration(&laptop).await.contains(&Audience::Circle(garden)));
    register(&laptop).await;
    settle(&[&laptop]).await;
    assert_eq!(read(laptop.database(), PINS).await, [pin(breaking)]);
    let ana = update_app(&group, ana, new).await;
    go_on_together([ana, laptop], breaking).await;
}

/// The store has no floor and no device has raised it: the laptop reads it
/// from slot 1, and raises it once registered.
async fn with_no_floor(breaking: Breaking) {
    let (group, [ana, _ben, _carol], garden) = with_a_garden(breaking).await;
    let new = App::new(breaking);
    let laptop = newcomer(&group, &ana, new).await;
    settle(&[&laptop]).await;
    let state = laptop.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Store), 3);
    assert_eq!(state.reached(&Audience::Circle(garden)), 3);
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &laptop]).await;
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), PINS).await, [pin(breaking)]);
    }
    go_on_together([ana, laptop], breaking).await;
}

/// The store has no floor and Ben has raised it: the laptop reads the writes
/// from before the raise and then the raise.
async fn with_no_floor_after_a_raise(breaking: Breaking) {
    let (group, [ana, ben, _carol]) = three(breaking).await;
    let new = App::new(breaking);
    write_before_the_migration(&ana).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new).await;
    settle(&[&ben]).await;
    let laptop = newcomer(&group, &ana, new).await;
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, new).await;
    go_on_together([ana, laptop], breaking).await;
}

/// Ben, who didn't create the store, restores it: his new device reads the
/// slot that admitted him before it registers.
async fn by_a_member_who_did_not_create_it(breaking: Breaking) {
    let (group, [ana, ben, _carol]) = three(breaking).await;
    let new = App::new(breaking);
    write_before_the_migration(&ana).await;
    let laptop = newcomer(&group, &ben, new).await;
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, new).await;
    go_on_together([ana, laptop], breaking).await;
}

/// The audiences that wait with no migration write on `device`.
async fn waiting_for_registration(device: &Device) -> Vec<Audience> {
    let waits = device.database().rebuilds_waiting().await.unwrap();
    waits
        .into_iter()
        .filter(|(_, wait)| wait.marker.is_none())
        .map(|(audience, _)| audience)
        .collect()
}

/// Ana adds Ben to her circle after the laptop has started to wait and before
/// it registers: each wait lasts until the registration.
async fn with_an_admin_slot_before_the_registration(breaking: Breaking) {
    let (group, [ana, ben, _carol], garden) = with_a_garden(breaking).await;
    let new = App::new(breaking);
    let laptop = restoring(&group, &ana, new).await;
    laptop.sync.pass().await.unwrap();
    let held = waiting_for_registration(&laptop).await;
    assert!(held.contains(&Audience::Store) && held.contains(&Audience::Circle(garden)));
    add(&ana, &ben, garden).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(waiting_for_registration(&laptop).await, held);
    register(&laptop).await;
    settle(&[&laptop]).await;
    assert_eq!(read(laptop.database(), PINS).await, [pin(breaking)]);
    let ana = update_app(&group, ana, new).await;
    go_on_together([ana, laptop], breaking).await;
}

/// Where the restore stops.
#[derive(Clone, Copy)]
enum Stops {
    BeforeRegistering,
    AfterRegistering,
}

/// The restore stops after its load, and an app with a further breaking
/// migration resumes it: the app at version `first`, then the one at `then`.
/// Version 2 is the app before any breaking migration, which loads the floor's
/// rows.
async fn resumed_by_a_newer_app(
    breaking: Breaking,
    stops: Stops,
    [first, then]: [usize; 2],
    title: &str,
) {
    let (group, [ana, _ben, _carol]) = with_a_floor(breaking).await;
    let app = App::new(breaking);
    let laptop = restoring(&group, &ana, app.at(first)).await;
    match stops {
        Stops::BeforeRegistering => laptop.sync.pass().await.map(drop).unwrap(),
        Stops::AfterRegistering => register(&laptop).await,
    }
    let newer = app.at(then);
    let laptop = update_app(&group, laptop, App { installs: Installs::Join, ..newer }).await;
    if let Stops::BeforeRegistering = stops {
        register(&laptop).await;
    }
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, newer).await;
    settle(&[&ana, &laptop]).await;
    for device in [&ana, &laptop] {
        let shown = read(device.database(), "SELECT title FROM notes WHERE id='note'").await;
        assert_eq!(shown, [title]);
        let lost = device.database().lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
    }
    edit(&ana, "INSERT INTO notes(id,title) VALUES('then','first')").await;
    edit(&laptop, "INSERT INTO notes(id,title) VALUES('too','restored')").await;
    settle(&[&ana, &laptop]).await;
    let added = "SELECT title FROM notes WHERE id<>'note' ORDER BY id";
    each_reads(vec![ana, laptop], added, &["first", "restored"]).await;
}

/// The restore of the old app loads two notes and stops, and Ana deletes one.
/// The app that resumes it moves each note to a new key: the laptop keeps
/// neither row that its own migration made, and reads what the raise brings.
#[tokio::test]
async fn a_restore_resumed_keeps_no_row_of_its_own_migration() {
    let (group, [ana, _ben, _carol]) = three(Breaking::Rekey).await;
    let app = App::new(Breaking::Rekey);
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    write_before_the_migration(&ana).await;
    edit(&ana, "INSERT INTO notes(id,title) VALUES('gone','later deleted')").await;
    send(&ana).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    publish_a_floor(&group, &ana).await;
    let laptop = restoring(&group, &ana, app.at(2)).await;
    laptop.sync.pass().await.unwrap();
    edit(&ana, "DELETE FROM notes WHERE id='gone'").await;
    send(&ana).await;
    let laptop = update_app(&group, laptop, App { installs: Installs::Join, ..app }).await;
    register(&laptop).await;
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, app).await;
    settle(&[&ana, &laptop]).await;
    let notes = "SELECT id||' '||title FROM notes ORDER BY id";
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), notes).await, ["moved-note ana"]);
        let lost = device.database().lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        device.database().close().await.unwrap();
    }
}

/// The restore of the old app loads a pin and stops, and two apps resume it,
/// one after the other: the first renames the pins' table and drops a column,
/// and the second changes each title.
#[tokio::test]
async fn a_restore_resumed_twice_across_a_renamed_table_goes_on() {
    let (group, [ana, _ben, _carol]) = three(Breaking::Rename).await;
    let app = App::new(Breaking::Rename);
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    edit(&ana, format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','store','pin')")).await;
    send(&ana).await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    publish_a_floor(&group, &ana).await;
    let laptop = restoring(&group, &ana, app.at(2)).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(read(laptop.database(), PINS).await, ["pin"]);
    let resume = App { installs: Installs::Join, ..app };
    let laptop = update_app(&group, laptop, resume).await;
    let laptop = update_app(&group, laptop, resume.at(5)).await;
    register(&laptop).await;
    settle(&[&laptop]).await;
    let ana = update_app(&group, ana, app.at(5)).await;
    settle(&[&ana, &laptop]).await;
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), "SELECT title FROM tacks").await, ["pin."]);
        let lost = device.database().lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        device.database().close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    from_a_floor_with_a_circle_ahead;
    a_restore_loads_a_circle_ahead_of_the_store_and_converts(Breaking::Upper);
    a_restore_loads_a_circle_ahead_of_the_store_and_drops_old_writes(Breaking::DropOldWrites);
}
coven_foundation::test_cases! {
    tokio::test;
    with_a_circle_made_before_the_registration;
    a_restore_waits_for_a_circle_made_before_its_registration_and_converts(Breaking::Upper);
    a_restore_waits_for_a_circle_made_before_its_registration_and_drops_old_writes(Breaking::DropOldWrites);
}
coven_foundation::test_cases! {
    tokio::test;
    from_a_floor;
    a_restore_from_a_floor_goes_on_and_converts(Breaking::Upper);
    a_restore_from_a_floor_goes_on_and_drops_old_writes(Breaking::DropOldWrites);
}
coven_foundation::test_cases! {
    tokio::test;
    from_a_floor_with_a_circle_below;
    a_restore_rebuilds_a_circle_below_the_store_and_converts(Breaking::Upper);
    a_restore_rebuilds_a_circle_below_the_store_and_drops_old_writes(Breaking::DropOldWrites);
}
coven_foundation::test_cases! {
    tokio::test;
    with_no_floor;
    a_restore_with_no_floor_goes_on_and_converts(Breaking::Upper);
    a_restore_with_no_floor_goes_on_and_drops_old_writes(Breaking::DropOldWrites);
    a_restore_with_no_floor_goes_on_and_drops_a_column(Breaking::DropColor);
}
coven_foundation::test_cases! {
    tokio::test;
    with_no_floor_after_a_raise;
    a_restore_after_a_raise_goes_on_and_converts(Breaking::Upper);
    a_restore_after_a_raise_goes_on_and_drops_old_writes(Breaking::DropOldWrites);
    a_restore_after_a_raise_goes_on_and_drops_a_column(Breaking::DropColor);
}
coven_foundation::test_cases! {
    tokio::test;
    by_a_member_who_did_not_create_it;
    a_members_restore_goes_on_and_converts(Breaking::Upper);
    a_members_restore_goes_on_and_drops_old_writes(Breaking::DropOldWrites);
    a_members_restore_goes_on_and_drops_a_column(Breaking::DropColor);
}
coven_foundation::test_cases! {
    tokio::test;
    with_an_admin_slot_before_the_registration;
    a_restore_keeps_its_waits_over_an_admin_slot_and_converts(Breaking::Upper);
    a_restore_keeps_its_waits_over_an_admin_slot_and_drops_old_writes(Breaking::DropOldWrites);
}
coven_foundation::test_cases! {
    tokio::test;
    resumed_by_a_newer_app;
    a_restore_of_the_old_app_resumed_before_its_registration_and_converts(Breaking::Upper, Stops::BeforeRegistering, [2, 3], "ANA");
    a_restore_of_the_old_app_resumed_before_its_registration_and_drops_old_writes(Breaking::DropOldWrites, Stops::BeforeRegistering, [2, 3], "ana");
    a_restore_of_the_old_app_resumed_before_its_registration_and_drops_a_column(Breaking::DropColor, Stops::BeforeRegistering, [2, 3], "ana");
    a_restore_resumed_before_its_registration_and_converts(Breaking::Upper, Stops::BeforeRegistering, [3, 5], "ANA.");
    a_restore_resumed_before_its_registration_and_drops_old_writes(Breaking::DropOldWrites, Stops::BeforeRegistering, [3, 5], "ana.");
    a_restore_of_the_old_app_resumed_after_its_registration_and_converts(Breaking::Upper, Stops::AfterRegistering, [2, 3], "ANA");
    a_restore_of_the_old_app_resumed_after_its_registration_and_drops_old_writes(Breaking::DropOldWrites, Stops::AfterRegistering, [2, 3], "ana");
    a_restore_of_the_old_app_resumed_after_its_registration_and_drops_a_column(Breaking::DropColor, Stops::AfterRegistering, [2, 3], "ana");
    a_restore_resumed_after_its_registration_and_converts(Breaking::Upper, Stops::AfterRegistering, [3, 5], "ANA.");
    a_restore_resumed_after_its_registration_and_drops_old_writes(Breaking::DropOldWrites, Stops::AfterRegistering, [3, 5], "ana.");
}
