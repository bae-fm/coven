//! What a device keeps of changes whose values its rows show no more, while
//! devices run a breaking migration: each write counts alike on every device,
//! and a snapshot of any device loads on a new one (§9.5, §16.7, §18.5).
#![cfg(feature = "test-utils")]
use coven_database::test_support::snapshots;
use coven_database::{types, Migration, Replacement, RowIdentity, SyncedTable};
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::snapshot::SnapshotRecord;
use coven_foundation::clock::Clock;
use coven_foundation::id_source::CircleId;
use coven_merge::{Audience, WriteId};
use coven_sync::test_support::app_updates::{
    self, convert, each_reads, edit, group_migration, group_tables, open, raise, send, settle,
    update_app, updated, Installs, Raises,
};
use coven_sync::test_support::group::{private_circle, Device, Group};
use coven_sync_sequence::test_support::MadeStores;

/// Version 2: reviews and cards, which their creators alone change, and rules,
/// which admins alone change.
const OWNED: &str = "CREATE TABLE reviews(id TEXT PRIMARY KEY NOT NULL, body TEXT, mark TEXT);
 CREATE TABLE cards(id TEXT PRIMARY KEY NOT NULL, audience TEXT NOT NULL, body TEXT);
 CREATE TABLE rules(id TEXT PRIMARY KEY NOT NULL, body TEXT, mark TEXT)";

/// Version 3, breaking: each body in upper case, and no marks.
const UPPER: &str = "UPDATE reviews SET body=upper(body);
 UPDATE cards SET body=upper(body);
 ALTER TABLE reviews DROP COLUMN mark;
 ALTER TABLE rules DROP COLUMN mark";

fn tables() -> Vec<SyncedTable> {
    let mut tables = group_tables();
    tables.extend([
        SyncedTable::new("reviews", RowIdentity::SharedKey).owner_only(),
        SyncedTable::new("cards", RowIdentity::IndependentUuid)
            .audience_column("audience")
            .owner_only(),
        SyncedTable::new("rules", RowIdentity::SharedKey).admin_only(),
    ]);
    tables
}

/// The app at `version`.
fn app(version: usize) -> app_updates::App {
    let old_writes = convert(|row| {
        row.columns.retain(|column| column.name != "mark");
        for column in &mut row.columns {
            if let ("body", types::Value::Text(body)) = (column.name.as_str(), &mut column.value) {
                *body = body.to_uppercase();
            }
        }
    });
    let migrations = [
        group_migration(),
        Migration::addition(2, "owned", OWNED),
        Migration::breaking(3, "upper", UPPER, old_writes, tables()),
    ];
    app_updates::App {
        tables: tables(),
        migrations: migrations.into_iter().take(version).collect(),
        raises: Raises::ByTheTest,
        installs: Installs::Update,
        joining: None,
    }
}

/// The devices of Ana, an admin, and of Ben and Carol, on version 2.
async fn three() -> (Group, [Device; 3]) {
    static UPDATED: MadeStores = MadeStores::new();
    let group = Group::new();
    let devices = updated(&UPDATED, &group, || app(2), async |_| ()).await;
    (group, devices)
}

/// Ana's device writes a floor whose store snapshot is `from`'s, and a new device
/// of hers loads it. `devices` are one of each member, and `circles` the circles
/// that Ana is in besides her own.
async fn joined_from(
    group: &Group,
    from: &Device,
    devices: [&Device; 3],
    circles: &[CircleId],
) -> Device {
    let [ana, ..] = devices;
    let before = ana.database().applied_slot().await.unwrap();
    for device in devices {
        device.sync.pass().await.unwrap();
        let circle = Audience::Circle(private_circle(device).await);
        device.sync.operations().snapshot(circle).await.unwrap();
    }
    for circle in circles {
        ana.sync.operations().snapshot(Audience::Circle(*circle)).await.unwrap();
    }
    from.sync.operations().snapshot(Audience::Store).await.unwrap();
    let grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    group.clock.set(group.clock.now() + grace);
    ana.sync.pass().await.unwrap();
    // The floor is past the slot that each device had read before it.
    assert!(ana.stored_floor().await.header.first.get() > before);
    let (temp, _) = group.directory();
    let app = app_updates::App { installs: Installs::Join, ..app(3) };
    let laptop = open(group, temp, ana.identity.clone(), app).await;
    laptop
        .sync
        .operations()
        .administer(StoreChange::AddDevice { name: "laptop".into(), replaces: None, keeps: None })
        .await
        .unwrap();
    laptop.sync.pass().await.unwrap();
    laptop
}

/// The writes that a snapshot of the store on `device` has an entry of a past
/// change of.
async fn past_writes(device: &Device) -> Vec<WriteId> {
    let id = snapshots::id(Audience::Store);
    let (_, records) = snapshots::decode(&snapshots::capture(device.database(), id).await);
    let writes = records.into_iter().filter_map(|record| match record {
        SnapshotRecord::PastChange(past) => Some(past.change.write),
        _ => None,
    });
    writes.collect()
}

const REVIEWS: &str = "SELECT body FROM reviews ORDER BY id";

/// Ben, offline on the old app, deletes his review and makes it again. His app
/// updates and changes the new one, and then he sends the three writes.
#[tokio::test]
async fn a_row_made_again_and_migrated_before_it_is_sent_counts() {
    let (group, [ana, ben, carol]) = three().await;
    edit(&ben, "INSERT INTO reviews VALUES('r','first','x')").await;
    settle(&[&ben, &ana, &carol]).await;
    edit(&ben, "DELETE FROM reviews").await;
    edit(&ben, "INSERT INTO reviews VALUES('r','again','y')").await;
    let ben = update_app(&group, ben, app(3)).await;
    settle(&[&ben]).await;
    edit(&ben, "UPDATE reviews SET body=body||'!'").await;
    let ana = update_app(&group, ana, app(3)).await;
    let carol = update_app(&group, carol, app(3)).await;
    settle(&[&ben, &ana, &carol]).await;
    let laptop = joined_from(&group, &carol, [&ana, &ben, &carol], &[]).await;
    each_reads(vec![ana, ben, carol, laptop], REVIEWS, &["AGAIN!"]).await;
}

/// Ana's own migration replaces the body of Carol's review, and Ben's raise,
/// which lands first, still shows the review as Carol's. After Ana loads his
/// raise, her snapshot proves that Carol made it.
#[tokio::test]
async fn a_snapshot_after_another_devices_raise_proves_an_owned_row() {
    let (group, [ana, ben, carol]) = three().await;
    edit(&carol, "INSERT INTO reviews VALUES('r','good','x')").await;
    settle(&[&carol, &ana, &ben]).await;
    let ana = update_app(&group, ana, app(3)).await;
    let ben = update_app(&group, ben, app(3)).await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let carol = update_app(&group, carol, app(3)).await;
    settle(&[&ana, &ben, &carol]).await;
    let laptop = joined_from(&group, &ana, [&ana, &ben, &carol], &[]).await;
    settle(&[&carol, &ana, &ben, &laptop]).await;
    each_reads(vec![ana, ben, carol, laptop], REVIEWS, &["GOOD"]).await;
}

/// Carol edits the body that a migration gave her review. Her snapshot, which
/// she takes before she sends the edit, has no entry of what it replaces. One
/// that she takes after it lands loads on a new device.
#[tokio::test]
async fn snapshots_around_an_unsent_edit_of_a_migrated_value_load() {
    let (group, [ana, ben, carol]) = three().await;
    edit(&carol, "INSERT INTO reviews VALUES('r','good','x')").await;
    settle(&[&carol, &ana, &ben]).await;
    let ben = update_app(&group, ben, app(3)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, app(3)).await;
    let carol = update_app(&group, carol, app(3)).await;
    settle(&[&ana, &carol]).await;
    let before = past_writes(&carol).await;
    edit(&carol, "UPDATE reviews SET body='better'").await;
    assert_eq!(past_writes(&carol).await, before);
    settle(&[&carol, &ana, &ben]).await;
    let laptop = joined_from(&group, &carol, [&ana, &ben, &carol], &[]).await;
    each_reads(vec![ana, ben, carol, laptop], REVIEWS, &["better"]).await;
}

/// Ben, an admin, edits a rule twice and doesn't send, and Ana makes him a
/// member. `updates` runs between, with his app on version 3 when it is true,
/// which drops the marks that his first edit set. Neither edit counts on any
/// device, the second because it was made over the first, and no device keeps an
/// entry of either.
async fn unsent_edits_of_a_demoted_admin_are_lost(updates: bool) {
    let (group, [ana, ben, carol]) = three().await;
    let role = |role| StoreChange::ChangeRole { member: ben.identity.member(), role };
    ana.sync.operations().administer(role(MemberRole::Admin)).await.unwrap();
    edit(&ana, "INSERT INTO rules VALUES('r','rule','a')").await;
    settle(&[&ana, &ben, &carol]).await;
    let first = edit(&ben, "UPDATE rules SET mark='b', body='one'").await.position;
    let second = edit(&ben, "UPDATE rules SET body='two'").await.position;
    ana.sync.operations().administer(role(MemberRole::Member)).await.unwrap();
    if !updates {
        settle(&[&ben, &ana, &carol]).await;
    }
    let ben = update_app(&group, ben, app(3)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, app(3)).await;
    let carol = update_app(&group, carol, app(3)).await;
    settle(&[&ben, &ana, &carol]).await;
    for device in [&ana, &ben, &carol] {
        let past = past_writes(device).await;
        assert!(!past.contains(&first) && !past.contains(&second), "{past:?}");
        let lost = device.database().lost_values().await.unwrap();
        assert!(
            lost.iter().any(|lost| matches!(
                &lost.replaced_by,
                Replacement::DataDependency { write, .. } if *write == second
            )),
            "{lost:?}"
        );
    }
    each_reads(vec![ana, ben, carol], "SELECT body FROM rules", &["rule"]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    unsent_edits_of_a_demoted_admin_are_lost;
    unsent_edits_of_a_demoted_admin_are_lost_on_every_device(false);
    unsent_edits_of_a_demoted_admin_are_lost_when_a_migration_drops_their_column(true);
}

/// Ana's circle Garden, with Ben in it.
async fn garden(ana: &Device, ben: &Device) -> CircleId {
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    garden
}

const CARD: &str = "00000000-0000-4000-8000-000000000001";
const SHARED: &str = "00000000-0000-4000-8000-000000000002";

/// Ben's migration changes his card in the store and his card in Garden. He
/// edits Garden's until every device in it has read past what the migration set
/// there. A snapshot of the store still proves his other card.
#[tokio::test]
async fn a_store_snapshot_loads_after_a_circles_part_of_the_migration_is_forgotten() {
    let (group, [ana, ben, carol]) = three().await;
    let garden = garden(&ana, &ben).await;
    edit(
        &ben,
        format!(
            "INSERT INTO cards VALUES('{SHARED}','store','shared');
             INSERT INTO cards VALUES('{CARD}','{garden}','secret')"
        ),
    )
    .await;
    settle(&[&ben, &ana, &carol]).await;
    let ben = update_app(&group, ben, app(3)).await;
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, app(3)).await;
    let carol = update_app(&group, carol, app(3)).await;
    settle(&[&ben, &ana, &carol]).await;
    for body in ["one", "two", "three"] {
        edit(&ben, format!("UPDATE cards SET body='{body}' WHERE id='{CARD}'")).await;
        settle(&[&ben, &ana, &carol]).await;
        for (device, name) in [(&ana, "ana"), (&carol, "carol")] {
            edit(device, format!("INSERT INTO notes(id,title) VALUES('{name} {body}','n')")).await;
            settle(&[&ana, &carol, &ben]).await;
        }
    }
    let laptop = joined_from(&group, &carol, [&ana, &ben, &carol], &[garden]).await;
    settle(&[&laptop, &ana, &ben]).await;
    each_reads(
        vec![ana, ben, carol, laptop],
        "SELECT body FROM cards WHERE audience='store'",
        &["SHARED"],
    )
    .await;
}

/// Carol's old app writes three neighbouring reviews in one late write, whose
/// converter changes each. She replaces the outer two, and Ana's snapshot still
/// proves the middle one by the change that Carol signed.
#[tokio::test]
async fn a_snapshot_proves_a_converted_row_whose_neighbours_were_replaced() {
    let (group, [ana, ben, carol]) = three().await;
    let ben = update_app(&group, ben, app(3)).await;
    settle(&[&ben]).await;
    edit(&carol, "INSERT INTO reviews VALUES('a','a','x'),('b','b','y'),('c','c','z')").await;
    let carol = update_app(&group, carol, app(3)).await;
    let ana = update_app(&group, ana, app(3)).await;
    settle(&[&carol, &ana, &ben]).await;
    for body in ["one", "two"] {
        edit(&carol, format!("UPDATE reviews SET body='{body}' WHERE id<>'b'")).await;
        for (device, note) in [(&ana, "ana"), (&ben, "ben")] {
            settle(&[&carol, device]).await;
            edit(device, format!("INSERT INTO notes(id,title) VALUES('{note} {body}','n')")).await;
        }
        settle(&[&ana, &ben, &carol]).await;
    }
    let laptop = joined_from(&group, &ana, [&ana, &ben, &carol], &[]).await;
    settle(&[&ana, &ben, &carol, &laptop]).await;
    let second = joined_from(&group, &laptop, [&ana, &ben, &carol], &[]).await;
    each_reads(vec![ana, ben, carol, laptop, second], REVIEWS, &["two", "B", "two"]).await;
}

/// Ben, offline, makes a card in Garden and moves it to the store. Ana's card
/// of that key lands in the store first. Ben's write lands after it and changes
/// nothing of hers.
#[tokio::test]
async fn a_card_copied_to_the_store_before_it_is_sent_meets_anothers() {
    let (_group, [ana, ben, carol]) = three().await;
    let garden = garden(&ana, &ben).await;
    edit(&ben, format!("INSERT INTO cards VALUES('{CARD}','{garden}','ben')")).await;
    edit(&ben, format!("UPDATE cards SET audience='store' WHERE id='{CARD}'")).await;
    edit(&ana, format!("INSERT INTO cards VALUES('{CARD}','store','ana')")).await;
    send(&ana).await;
    settle(&[&ben, &ana, &carol]).await;
    let store = "SELECT body FROM cards WHERE audience='store'";
    each_reads(vec![ana, ben, carol], store, &["ana"]).await;
}
