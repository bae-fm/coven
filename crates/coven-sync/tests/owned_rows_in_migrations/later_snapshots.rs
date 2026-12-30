//! What the snapshots after a breaking migration's raises prove of the rows
//! that the migration changed (§9.6, D7.5): each device that loads them can
//! write the next one, and a new device loads that.

use super::*;
use coven_foundation::id_source::DeviceId;
use coven_sync::test_support::app_updates::{App, Installs, Raises};
use coven_sync::test_support::group::private_circle;
use coven_sync::test_support::operations::admit_as_admin;
use std::collections::BTreeSet;

/// The titles of the cards, by audience: the circle's cards before the
/// store's.
const BY_AUDIENCE: &str = "SELECT title FROM cards ORDER BY audience='store',audience";

/// Ana and Ben, each in Garden, with a card titled 'first' in the store and one
/// in Garden, both Ana's, on the app before the migration.
async fn with_a_garden() -> (Group, Device, Device, CircleId) {
    static MADE: MadeStores<CircleId> = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], garden) = MADE
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = make_admin_and_member(&group).await;
            let garden = circle(&ana).await;
            add(&ana, &ben, garden).await;
            let other = "00000000-0000-4000-8000-000000000003";
            edit(
                &ana,
                format!(
                    "INSERT INTO cards(id,audience,title) VALUES('{ROW}','store','first');
                     INSERT INTO cards(id,audience,title) VALUES('{other}','{garden}','first')"
                ),
            )
            .await
            .unwrap();
            ana.sync.pass().await.unwrap();
            ben.sync.pass().await.unwrap();
            group.made([&ana, &ben], garden).await
        })
        .await;
    let ana = open(&group, ana.temp, ana.identity, None).await;
    let ben = open(&group, ben.temp, ben.identity, None).await;
    (group, ana, ben, garden)
}

/// The devices whose migration writes' signed headers `device` keeps.
fn migration_headers(device: &Device) -> BTreeSet<DeviceId> {
    device.database().inspect_writer(|db, _| {
        db.query("SELECT write_id FROM _coven_write_evidence WHERE migration=1", [], |row| {
            row.get::<_, Vec<u8>>(0)
        })
        .unwrap()
        .into_iter()
        .map(|write| coven_format::merge_fields::decode_write_id(&write).unwrap().device)
        .collect()
    })
}

/// Ana admits Carol and adds her to `garden`. Ana and Ben each take a snapshot
/// of their own circle, and `writer` one of the store and of Garden. A floor
/// then deletes the slots they cover, so Carol's new install of the app that
/// runs `breaking` starts from those snapshots.
async fn joins_from_a_floor(
    group: &Group,
    [ana, ben]: [&Device; 2],
    writer: &Device,
    breaking: &'static str,
    garden: CircleId,
) -> Device {
    let (temp, _) = group.directory();
    let app = App {
        tables: tables(),
        migrations: migrations(Some(breaking)),
        raises: Raises::ByTheTest,
        installs: Installs::Join,
        joining: None,
    };
    let carol = app_updates::open(group, temp, group.member(3), app).await;
    admit_as_admin(group, ana.sync.operations(), &carol, &carol.identity).await;
    add(ana, &carol, garden).await;
    for device in [ana, ben] {
        device.sync.pass().await.unwrap();
        let own = Audience::Circle(private_circle(device).await);
        device.sync.operations().snapshot(own).await.unwrap();
    }
    writer.sync.pass().await.unwrap();
    for audience in [Audience::Store, Audience::Circle(garden)] {
        writer.sync.operations().snapshot(audience).await.unwrap();
    }
    let past_grace = std::time::UNIX_EPOCH + coven_sync_base::GRACE;
    group.clock.set(past_grace + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > 1);
    carol.sync.pass().await.unwrap();
    assert!(carol.database().reloading_audiences().await.unwrap().is_empty());
    carol
}

/// The migration changes Ana's card in Garden and nothing in the store. Ben's
/// raise of the store goes out and loads before he writes Garden's, whose
/// snapshot names his migration write. Ana loads both and writes the next
/// snapshots, from which Carol starts.
#[tokio::test]
async fn a_circles_raise_after_the_stores_proves_what_the_migration_set_there() {
    const IN_CIRCLES: &str = "UPDATE cards SET title=upper(title) WHERE audience<>'store'";
    let (group, ana, ben, garden) = with_a_garden().await;
    let ben = update_app(&group, ben, IN_CIRCLES).await;
    raise(&ben).await;
    let state = ben.database().store_state().await.unwrap();
    for audience in [Audience::Store, Audience::Circle(garden)] {
        assert_eq!(state.schema[&audience].snapshot.device, ben.device_id());
    }
    let ana = update_app(&group, ana, IN_CIRCLES).await;
    // Her own circle is hers alone to raise, and her pass loads Ben's raises.
    raise(&ana).await;
    each_shows(&[&ana, &ben], BY_AUDIENCE, &["FIRST", "first"]).await;
    let carol = joins_from_a_floor(&group, [&ana, &ben], &ana, IN_CIRCLES, garden).await;
    each_shows(&[&ana, &ben, &carol], BY_AUDIENCE, &["FIRST", "first"]).await;
    carol.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    close(vec![ana, ben, carol]).await;
}

/// Ana's and Ben's apps both migrate. Ben's raise of the store lands first, and
/// Ana's of Garden. Each drops the header of no write that a raise attests, and
/// each writes snapshots from which Carol starts.
#[tokio::test]
async fn after_two_raises_at_once_each_device_writes_the_next_snapshot() {
    let (group, ana, ben, garden) = with_a_garden().await;
    let ana = update_app(&group, ana, UPPER).await;
    let ben = update_app(&group, ben, UPPER).await;
    ben.sync.pass().await.unwrap();
    ben.sync.operations().raise_schema(Audience::Store, 3).await.unwrap();
    raise(&ana).await;
    app_updates::settle(&[&ana, &ben]).await;
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Store].snapshot.device, ben.device_id());
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ana.device_id());
    each_shows(&[&ana, &ben], CARDS, &["FIRST", "FIRST"]).await;
    let both = BTreeSet::from([ana.device_id(), ben.device_id()]);
    assert_eq!(migration_headers(&ana), both);
    assert_eq!(migration_headers(&ben), both);
    ben.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    let carol = joins_from_a_floor(&group, [&ana, &ben], &ana, UPPER, garden).await;
    each_shows(&[&ana, &ben, &carol], CARDS, &["FIRST", "FIRST"]).await;
    assert_eq!(migration_headers(&carol), both);
    carol.sync.operations().snapshot(Audience::Store).await.unwrap();
    carol.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    close(vec![ana, ben, carol]).await;
}

/// Ben's raises of the store and of Garden land before Ana's app runs the same
/// migration. No raise attests her migration write, and she keeps no header of
/// it.
#[tokio::test]
async fn a_device_whose_raise_lost_drops_its_migration_writes_header() {
    let (group, ana, ben, garden) = with_a_garden().await;
    let ben = update_app(&group, ben, UPPER).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, UPPER).await;
    raise(&ana).await;
    // Her own circle is hers alone to raise, and that raise loads Ben's too.
    ana.sync.pass().await.unwrap();
    assert!(ana.database().raise_captures().await.unwrap().is_empty());
    assert_eq!(migration_headers(&ana), BTreeSet::from([ben.device_id()]));
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    close(vec![ana, ben]).await;
}

/// Ben's app has migrated when Ana's old app adds him to Garden, so he rebuilds
/// it and raises it. The rebuild's snapshot attests his migration write, his
/// raise attests it again, and Carol starts from the snapshots that Ana writes
/// after loading that raise.
#[tokio::test]
async fn what_a_rebuild_migrated_is_proven_on_each_later_device() {
    let (group, ana, ben) = admin_and_member().await;
    let ben = update_app(&group, ben, UPPER).await;
    let garden = circle(&ana).await;
    make_rows(&ana, &garden.to_string()).await;
    add(&ana, &ben, garden).await;
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    ben.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    let ana = update_app(&group, ana, UPPER).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    let carol = joins_from_a_floor(&group, [&ana, &ben], &ana, UPPER, garden).await;
    each_shows(&[&ana, &ben, &carol], CARDS, &["FIRST"]).await;
    carol.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    close(vec![ana, ben, carol]).await;
}
