//! A device that loads a snapshot, and the slots after it, judges each write by
//! its author's role just before the write's slot, as the devices that read the
//! slots in order did (§9.6).
#![cfg(feature = "test-utils")]
use coven_database::{Migration, RowIdentity, SyncedTable};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::MemberId;
use coven_sync::test_support::app_updates::{
    edit, group_migration, group_tables, read, send, three_updated, update_app, App, Installs,
    Raises,
};
use coven_sync::test_support::group::{Device, Group};
use coven_sync_sequence::test_support::MadeStores;

/// An app with the admins' table `rules`.
fn app() -> App {
    let mut tables = group_tables();
    tables.push(SyncedTable::new("rules", RowIdentity::SharedKey).admin_only());
    let rules = "CREATE TABLE rules(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL)";
    App {
        tables,
        migrations: vec![group_migration(), Migration::addition(2, "rules", rules)],
        raises: Raises::ByTheTest,
        installs: Installs::Update,
        joining: None,
    }
}

/// Ben, an admin, edits a rule, and his edit lands. Then Ana makes the change
/// `after` to him, and adds Dan. Dan's device loads the store and shows Ben's
/// edit, as Ana's does, with no lost value.
async fn an_edit_that_landed_before(after: fn(MemberId) -> StoreChange) {
    static MADE: MadeStores = MadeStores::new();
    let group = Group::new();
    let begin = async |devices: [&Device; 3]| {
        edit(devices[0], "INSERT INTO rules(id,title) VALUES('x','first')").await;
        for device in devices {
            device.sync.pass().await.unwrap();
        }
    };
    let [ana, ben, carol] = three_updated(&MADE, &group, app, begin).await;
    edit(&ben, "UPDATE rules SET title='ben'").await;
    send(&ben).await;
    ana.sync.operations().administer(after(ben.identity.member())).await.unwrap();
    let dan = group.device(4).await;
    let dan = update_app(&group, dan, app()).await;
    group.admit(&ana, &dan).await;
    for device in [&ana, &dan] {
        assert_eq!(read(device.database(), "SELECT title FROM rules").await, ["ben"]);
        assert_eq!(device.database().lost_values().await.unwrap(), []);
    }
    for device in [ana, ben, carol, dan] {
        device.database().close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    an_edit_that_landed_before;
    a_loading_device_keeps_an_edit_from_before_a_demotion(
        |member| StoreChange::ChangeRole { member, role: MemberRole::Member }
    );
    a_loading_device_keeps_an_edit_from_before_a_removal(
        |member| StoreChange::RemoveMember { member }
    );
}
