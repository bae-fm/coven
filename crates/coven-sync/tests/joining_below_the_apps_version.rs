//! A device whose app is newer than the store registers while audiences of it
//! wait for their rebuild, which refuses writes into them. Its joining write
//! runs once, when the last of those waits ends (§13.2, §18.3).

#![cfg(feature = "test-utils")]

use coven_format::admin::StoreChange;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_sync::test_support::{
    app_updates::{each_reads, edit, open, raise, read, send, settle, update_app, Installs},
    around_migrations::*,
    group::{private_circle, Device, Group},
    operations::admit_as_admin,
    sequence::MadeStores,
};

/// Ana's device and Ben's, with her circle and a pin in it, before any
/// migration.
async fn with_a_circle() -> (Group, Device, Device, CircleId) {
    static CIRCLED: MadeStores<CircleId> = MadeStores::new();
    let group = Group::new();
    let (made, garden) = CIRCLED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let [ana, ben, carol] = three_in(&group, Breaking::Upper).await;
            let garden = circle(&ana, &[]).await;
            group.made([&ana, &ben, &carol], garden).await
        })
        .await;
    let [ana, ben, _carol] = open_copies(&group, made, App::old(Breaking::Upper)).await;
    (group, ana, ben, garden)
}

/// The joining write hasn't run on `device`, whose store and circle `garden`
/// wait; delete the circle now when `deleted`. Its passes then rebuild what
/// waits and run the write once, with nothing left waiting, and Ana's updated
/// app reads what it wrote.
async fn runs_once(group: &Group, ana: Device, device: Device, garden: CircleId, deleted: bool) {
    let waits = device.database().rebuilds_waiting().await.unwrap();
    assert!(waits.contains_key(&Audience::Store));
    assert!(waits.contains_key(&Audience::Circle(garden)));
    let runs = "SELECT CAST(waiting AS TEXT) FROM runs";
    assert!(read(device.database(), runs).await.is_empty());
    if deleted {
        let delete = StoreChange::DeleteCircle { circle: garden };
        ana.sync.operations().administer(delete).await.unwrap();
    }
    // The write is made as the last rebuild installs, and is sent once the
    // raises that the rebuilds capture have landed, so a second round sends it.
    for _ in 0..2 {
        device.sync.pass().await.unwrap();
        raise(&device).await;
    }
    settle(&[&device]).await;
    assert_eq!(read(device.database(), runs).await, ["0"]);
    let ana = update_app(group, ana, App::new(Breaking::Upper)).await;
    for _ in 0..3 {
        ana.sync.pass().await.unwrap();
        device.sync.pass().await.unwrap();
    }
    let written = "SELECT title FROM notes WHERE title='joined'";
    each_reads(vec![ana, device], written, &["joined"]).await;
}

/// What happens on the laptop between its registration and its last wait.
#[derive(Clone, Copy, PartialEq)]
enum Between {
    Nothing,
    /// The circle is deleted while it waits.
    Deletion,
    /// The app closes and opens again.
    Restart,
    /// Ana makes another circle, which starts to wait, and deletes the first.
    LaterWait,
}

/// Ana restores on a laptop, which reads the store from slot 1: the store and
/// her two circles wait as it registers.
async fn a_restore(between: Between) {
    let (group, ana, _ben, garden) = with_a_circle().await;
    let app = App::new(Breaking::Upper).joining();
    let mut laptop = restoring(&group, &ana, app).await;
    register(&laptop).await;
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert!(waits.contains_key(&Audience::Circle(private_circle(&ana).await)));
    // What the app has as the restore's call returns: none of the rows of what
    // waits, and a pending record of each.
    assert!(read(laptop.database(), "SELECT title FROM notes").await.is_empty());
    let pending = "SELECT CAST(count(*) AS TEXT) FROM coven_pending";
    assert_eq!(read(laptop.database(), pending).await, [waits.len().to_string()]);
    if between == Between::Restart {
        laptop = update_app(&group, laptop, App { installs: Installs::Join, ..app }).await;
    }
    if between == Between::LaterWait {
        let shed = ana.invites().create_circle("Shed".into()).await.unwrap();
        edit(&ana, format!("INSERT INTO pins(id,audience,title) VALUES('00000000-0000-4000-8000-000000000002','{shed}','SHED')")).await;
        send(&ana).await;
    }
    let deleted = matches!(between, Between::Deletion | Between::LaterWait);
    runs_once(&group, ana, laptop, garden, deleted).await;
}

/// Ana admits a member and adds them to her circle before their new app has
/// loaded anything, and publishes a floor: the load brings the registration
/// with the store and both of their circles waiting.
async fn a_join(deleted: bool) {
    let (group, ana, _ben, garden) = with_a_circle().await;
    let (temp, _) = group.directory();
    let app = App { installs: Installs::Join, ..App::new(Breaking::Upper).joining() };
    let dan = open(&group, temp, group.member(4), app).await;
    admit_as_admin(&group, ana.sync.operations(), &dan, &dan.identity).await;
    add(&ana, &dan, garden).await;
    ana.sync.pass().await.unwrap();
    for audience in
        [Audience::Store, Audience::Circle(garden), Audience::Circle(private_circle(&ana).await)]
    {
        ana.sync.operations().snapshot(audience).await.unwrap();
    }
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > 1);
    dan.sync.pass().await.unwrap();
    runs_once(&group, ana, dan, garden, deleted).await;
}

/// Ana's updated app has raised the store and her private circle, so the
/// garden alone waits as the laptop registers. Ben then adds Ana to his circle
/// Shed, which is below the app's version, and Ana deletes the garden. The slot
/// that deletes it applies while Shed waits, and the write, which writes into
/// Shed, runs once Shed is rebuilt.
#[tokio::test]
async fn a_restores_joining_write_is_held_over_the_slot_that_ends_the_registrations_waits() {
    let (group, ana, ben, garden) = with_a_circle().await;
    let shed = ben.invites().create_circle("Shed".into()).await.unwrap();
    send(&ben).await;
    let new = App::new(Breaking::Upper);
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    for audience in [Audience::Store, Audience::Circle(private_circle(&ana).await)] {
        ana.sync.operations().raise_schema(audience, 3).await.unwrap();
    }
    let laptop = restoring(&group, &ana, new.joining()).await;
    register(&laptop).await;
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waits.keys().collect::<Vec<_>>(), [&Audience::Circle(garden)]);
    let ben = update_app(&group, ben, new).await;
    ben.sync.pass().await.unwrap();
    add(&ben, &ana, shed).await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().administer(StoreChange::DeleteCircle { circle: garden }).await.unwrap();
    laptop.sync.pass().await.unwrap();
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waits.keys().collect::<Vec<_>>(), [&Audience::Circle(shed)]);
    let runs = "SELECT CAST(waiting AS TEXT) FROM runs";
    assert!(read(laptop.database(), runs).await.is_empty());
    for _ in 0..2 {
        laptop.sync.pass().await.unwrap();
        raise(&laptop).await;
    }
    settle(&[&laptop, &ben]).await;
    assert_eq!(read(laptop.database(), runs).await, ["0"]);
    each_reads(vec![laptop, ben], "SELECT title FROM pins WHERE title='joined'", &["joined"]).await;
}

/// Ana deletes her private circle, which the joining write writes into, while
/// the laptop's store and circles wait: the write doesn't run, and the laptop
/// goes on syncing.
#[tokio::test]
async fn a_restores_joining_write_does_not_run_once_its_circle_is_deleted() {
    let (group, ana, _ben, _garden) = with_a_circle().await;
    let app = App::new(Breaking::Upper);
    let laptop = restoring(&group, &ana, app.joining()).await;
    register(&laptop).await;
    let own = private_circle(&ana).await;
    ana.sync.operations().administer(StoreChange::DeleteCircle { circle: own }).await.unwrap();
    for _ in 0..2 {
        laptop.sync.pass().await.unwrap();
        raise(&laptop).await;
    }
    settle(&[&laptop]).await;
    assert!(laptop.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(read(laptop.database(), "SELECT CAST(waiting AS TEXT) FROM runs").await.is_empty());
    let ana = update_app(&group, ana, app).await;
    edit(&ana, "INSERT INTO notes(id,title) VALUES('then','first')").await;
    settle(&[&ana, &laptop]).await;
    each_reads(vec![ana, laptop], "SELECT title FROM notes WHERE id='then'", &["first"]).await;
}

/// A floor passes the registered laptop while it waits, after Ana deleted her
/// garden: the laptop's load of the floor ends the garden's wait, and the
/// write runs once what still waits is rebuilt.
#[tokio::test]
async fn a_restores_joining_write_runs_after_a_floor_passes_a_deletion() {
    let (group, ana, _ben, garden) = with_a_circle().await;
    let app = App::new(Breaking::Upper);
    let laptop = restoring(&group, &ana, app.joining()).await;
    register(&laptop).await;
    let registered = laptop.database().applied_slot().await.unwrap();
    // A slot after the registration, which the floor's snapshots cover and the
    // floor then deletes.
    edit(&ana, "INSERT INTO notes(id,title) VALUES('then','first')").await;
    send(&ana).await;
    let own = private_circle(&ana).await;
    for audience in [Audience::Store, Audience::Circle(garden), Audience::Circle(own)] {
        ana.sync.operations().snapshot(audience).await.unwrap();
    }
    ana.sync.operations().administer(StoreChange::DeleteCircle { circle: garden }).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > registered + 1);
    laptop.sync.pass().await.unwrap();
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert!(!waits.contains_key(&Audience::Circle(garden)), "{waits:?}");
    for _ in 0..2 {
        laptop.sync.pass().await.unwrap();
        raise(&laptop).await;
    }
    settle(&[&laptop]).await;
    assert_eq!(read(laptop.database(), "SELECT CAST(waiting AS TEXT) FROM runs").await, ["0"]);
}

coven_foundation::test_cases! {
    tokio::test;
    a_restore;
    a_restores_joining_write_runs_once_when_the_last_wait_ends(Between::Nothing);
    a_restores_joining_write_runs_once_with_a_circle_deleted_while_it_waits(Between::Deletion);
    a_restores_joining_write_runs_once_after_a_restart(Between::Restart);
    a_restores_joining_write_waits_for_a_circle_that_waits_later(Between::LaterWait);
}
coven_foundation::test_cases! {
    tokio::test;
    a_join;
    a_joins_joining_write_runs_once_when_the_last_wait_ends(false);
    a_joins_joining_write_runs_once_with_a_circle_deleted_while_it_waits(true);
}
