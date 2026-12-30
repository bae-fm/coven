//! A breaking migration changes the rows of tables with owners and of admins'
//! tables, whichever member's device runs it, and its raise gives every device
//! what it did (§9.6, §18.4).
#![cfg(feature = "test-utils")]
use coven_database::{
    DatabaseBuilder, DbError, Migration, OldWrites, Replacement, RowIdentity, StoreDatabase,
    SyncedTable,
};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::{
    files::StoreDirectories,
    id_source::{CircleId, MemberId},
    task::HeardBugs,
};
use coven_merge::Audience;
use coven_sync::test_support::app_updates;
use coven_sync::test_support::group::{Device, Group};
use coven_sync_sequence::test_support::MadeStores;

#[path = "owned_rows_in_migrations/later_snapshots.rs"]
mod later_snapshots;

/// The titles in the owner table, and those in the admin table.
const CARDS: &str = "SELECT title FROM cards ORDER BY id";
const RULES: &str = "SELECT title FROM rules ORDER BY id";
const ROW: &str = "00000000-0000-4000-8000-000000000001";
const NEW_ROW: &str = "00000000-0000-4000-8000-000000000002";

fn tables() -> Vec<SyncedTable> {
    let table = |name| SyncedTable::new(name, RowIdentity::IndependentUuid);
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        table("cards").audience_column("audience").owner_only(),
        table("rules").audience_column("audience").admin_only(),
    ]
}

/// A breaking migration that changes a cell of each row.
const UPPER: &str = "UPDATE cards SET title=upper(title); UPDATE rules SET title=upper(title)";

/// The app's migrations, with the breaking one `breaking` once it runs it.
fn migrations(breaking: Option<&'static str>) -> Vec<Migration> {
    let mut migrations = vec![
        Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL)",
        ),
        Migration::addition(
            2,
            "cards",
            "CREATE TABLE cards(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL,note TEXT REFERENCES notes(id) ON DELETE CASCADE);
             CREATE TABLE rules(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL)",
        ),
    ];
    if let Some(sql) = breaking {
        migrations.push(Migration::breaking(3, "breaking", sql, OldWrites::Drop, tables()));
    }
    migrations
}

/// Open the installation in `temp` with the app before the breaking migration
/// `breaking`, or with the one that runs it.
async fn open(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
    breaking: Option<&'static str>,
) -> Device {
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .synced_tables(tables())
        .migrations(migrations(breaking))
        .open()
        .await
        .unwrap();
    let ring = Some(group.ring.clone());
    group.attach(temp, identity, ring, group.storage.for_device(), database).await
}

/// Close `device` and open it again with the app that runs `breaking`.
async fn update_app(group: &Group, device: Device, breaking: &'static str) -> Device {
    device.database().close().await.unwrap();
    open(group, device._temp, device.identity, Some(breaking)).await
}

/// Ana, an admin, and Ben, a plain member, on the app before the migration.
async fn admin_and_member() -> (Group, Device, Device) {
    static MADE: MadeStores = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], ()) = MADE
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = make_admin_and_member(&group).await;
            group.made([&ana, &ben], ()).await
        })
        .await;
    let ana = open(&group, ana.temp, ana.identity, None).await;
    let ben = open(&group, ben.temp, ben.identity, None).await;
    (group, ana, ben)
}

/// Make the state of [`admin_and_member`] in `group`.
async fn make_admin_and_member(group: &Group) -> (Device, Device) {
    let (ana, ben) = (group.device(1).await, group.device(2).await);
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    set_role(&ana, &ben, MemberRole::Member).await;
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
    let ana = open(group, ana._temp, ana.identity, None).await;
    let ben = open(group, ben._temp, ben.identity, None).await;
    ben.sync.pass().await.unwrap();
    (ana, ben)
}

async fn set_role(ana: &Device, member: &Device, role: MemberRole) {
    let member = member.identity.member();
    ana.sync.operations().administer(StoreChange::ChangeRole { member, role }).await.unwrap();
}

async fn edit(device: &Device, sql: impl Into<String>) -> Result<(), DbError> {
    let sql = sql.into();
    device
        .database()
        .write(move |db| {
            for statement in sql.split(';') {
                db.execute(statement, [])?;
            }
            Ok(())
        })
        .await
}

/// Ana makes a card and a rule, each titled 'first', in `audience`.
async fn make_rows(ana: &Device, audience: &str) {
    let values = format!("(id,audience,title) VALUES('{ROW}','{audience}','first')");
    edit(ana, format!("INSERT INTO cards{values};INSERT INTO rules{values}")).await.unwrap();
    ana.sync.pass().await.unwrap();
}

/// `device` sends its migration's write and raises each audience that it still
/// has to raise.
async fn raise(device: &Device) {
    device.sync.pass().await.unwrap();
    app_updates::raise(device).await;
    device.sync.pass().await.unwrap();
}

async fn read(database: &StoreDatabase, sql: &'static str) -> Vec<String> {
    database.read(move |db| Ok::<_, DbError>(db.query(sql, [], |row| row.get(0))?)).await.unwrap()
}

/// Check that each device reads `expected` with `sql` and lists no lost value.
async fn each_shows(devices: &[&Device], sql: &'static str, expected: &[&str]) {
    for device in devices {
        let lost = device.database().lost_values().await.unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        assert_eq!(read(device.database(), sql).await, expected);
    }
}

/// The member who owns the one card, as `other`'s refused edit of it names it.
async fn owner(other: &Device) -> MemberId {
    match edit(other, "UPDATE cards SET title='taken'").await {
        Err(DbError::NotOwner { owner, .. }) => owner,
        result => panic!("the card is {:?}'s own: {result:?}", other.identity.member()),
    }
}

async fn close(devices: Vec<Device>) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ana makes a card and a rule. Ben's app migrates and he raises the store, and
/// Ana's app updates. Both show what his migration did to her rows.
#[tokio::test]
async fn a_members_migration_changes_rows_that_the_member_may_not_edit() {
    let (group, ana, ben) = admin_and_member().await;
    make_rows(&ana, "store").await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, UPPER).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, UPPER).await;
    ana.sync.pass().await.unwrap();
    for rows in [CARDS, RULES] {
        each_shows(&[&ana, &ben], rows, &["FIRST"]).await;
    }
    assert_eq!(owner(&ben).await, ana.identity.member());
    close(vec![ana, ben]).await;
}

/// Ben's app has migrated when Ana's old app makes a circle with a card and a
/// rule in it, and adds him. He rebuilds the circle at his version and raises
/// it.
#[tokio::test]
async fn a_members_rebuild_changes_rows_that_the_member_may_not_edit() {
    let (group, ana, ben) = admin_and_member().await;
    let ben = update_app(&group, ben, UPPER).await;
    let garden = circle(&ana).await;
    make_rows(&ana, &garden.to_string()).await;
    add(&ana, &ben, garden).await;
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device_id());
    let ana = update_app(&group, ana, UPPER).await;
    ana.sync.pass().await.unwrap();
    for rows in [CARDS, RULES] {
        each_shows(&[&ana, &ben], rows, &["FIRST"]).await;
    }
    close(vec![ana, ben]).await;
}

async fn circle(ana: &Device) -> CircleId {
    ana.invites().create_circle("Garden".into()).await.unwrap()
}

async fn add(ana: &Device, member: &Device, circle: CircleId) {
    let member = member.identity.member();
    let change = StoreChange::AddCircleMember { circle, member };
    ana.sync.operations().administer(change).await.unwrap();
}

#[tokio::test]
async fn a_members_migration_deletes_rows_that_the_member_may_not_edit() {
    const DELETE: &str = "DELETE FROM cards; DELETE FROM rules";
    let (group, ana, ben) = admin_and_member().await;
    make_rows(&ana, "store").await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, DELETE).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, DELETE).await;
    ana.sync.pass().await.unwrap();
    for rows in [CARDS, RULES] {
        each_shows(&[&ana, &ben], rows, &[]).await;
    }
    close(vec![ana, ben]).await;
}

/// Ana's and Ben's apps both migrate, and each migration makes the same card.
/// Ben's raise lands first, so the card is his on both devices.
#[tokio::test]
async fn a_row_that_a_migration_makes_belongs_to_the_member_whose_raise_landed() {
    const MAKE: &str = "INSERT INTO cards(id,audience,title)
         VALUES('00000000-0000-4000-8000-000000000001','store','made')";
    let (group, ana, ben) = admin_and_member().await;
    let ana = update_app(&group, ana, MAKE).await;
    let ben = update_app(&group, ben, MAKE).await;
    raise(&ben).await;
    raise(&ana).await;
    ben.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], CARDS, &["made"]).await;
    assert_eq!(owner(&ana).await, ben.identity.member());
    edit(&ben, "UPDATE cards SET title='his'").await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], CARDS, &["his"]).await;
    close(vec![ana, ben]).await;
}

/// Ben's migration moves Ana's card from the store to the circle that a note
/// names. The card stays Ana's.
#[tokio::test]
async fn a_row_that_a_migration_moves_keeps_its_owner() {
    const MOVE: &str = "UPDATE cards SET audience=(SELECT title FROM notes)";
    let (group, ana, ben) = admin_and_member().await;
    let garden = circle(&ana).await;
    add(&ana, &ben, garden).await;
    edit(&ana, format!("INSERT INTO notes(id,title) VALUES('garden','{garden}')")).await.unwrap();
    make_rows(&ana, "store").await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, MOVE).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, MOVE).await;
    // She raises her own circle, and her later edits go out after that.
    raise(&ana).await;
    each_shows(&[&ana, &ben], CARDS, &["first"]).await;
    let audiences = "SELECT audience FROM cards";
    each_shows(&[&ana, &ben], audiences, &[&garden.to_string()]).await;
    assert_eq!(owner(&ben).await, ana.identity.member());
    edit(&ana, "UPDATE cards SET title='hers'").await.unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], CARDS, &["hers"]).await;
    close(vec![ana, ben]).await;
}

/// Ben's migration gives Ana's card a new key. Its SQL doesn't say which card
/// the new one was, so the new card is Ben's.
#[tokio::test]
async fn a_row_that_a_migration_gives_a_new_key_belongs_to_the_raises_member() {
    const NEW_KEY: &str = "UPDATE cards SET id='00000000-0000-4000-8000-000000000002'";
    let (group, ana, ben) = admin_and_member().await;
    make_rows(&ana, "store").await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, NEW_KEY).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, NEW_KEY).await;
    ana.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], "SELECT id FROM cards", &[NEW_ROW]).await;
    assert_eq!(owner(&ana).await, ben.identity.member());
    edit(&ben, "UPDATE cards SET title='his'").await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], CARDS, &["his"]).await;
    close(vec![ana, ben]).await;
}

/// Ben is an admin when his app migrates, and Ana makes him a plain member
/// before his migration's write lands.
#[tokio::test]
async fn a_migration_run_before_its_member_was_demoted_still_changes_the_admins_rows() {
    let (group, ana, ben) = admin_and_member().await;
    make_rows(&ana, "store").await;
    set_role(&ana, &ben, MemberRole::Admin).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, UPPER).await;
    set_role(&ana, &ben, MemberRole::Member).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, UPPER).await;
    ana.sync.pass().await.unwrap();
    each_shows(&[&ana, &ben], RULES, &["FIRST"]).await;
    close(vec![ana, ben]).await;
}

/// The migration puts Ben's card under another note. Ana's app runs it too, and
/// Ben's raise lands first. Before her app reads it, she deletes that note,
/// which deletes the card. No history holds the reference that her own
/// migration set, so each device drops her delete of the card, and names that
/// migration's write as what it had used.
#[tokio::test]
async fn a_cascade_through_an_unpublished_migrations_reference_is_lost_on_every_device() {
    const REFER: &str = "UPDATE cards SET note='new'";
    let (group, ana, ben) = admin_and_member().await;
    edit(&ben, "INSERT INTO notes(id,title) VALUES('old','old'),('new','new')").await.unwrap();
    let card = format!("(id,audience,title,note) VALUES('{ROW}','store','first','old')");
    edit(&ben, format!("INSERT INTO cards{card}")).await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, REFER).await;
    let ana = update_app(&group, ana, REFER).await;
    let migration = ana.database().raise_captures().await.unwrap()[0].through;
    raise(&ben).await;
    edit(&ana, "DELETE FROM notes WHERE id='new'").await.unwrap();
    let waiting = ana.database().waiting_snapshot_headers().await.unwrap();
    let delete = waiting.last().unwrap().header.position;
    raise(&ana).await;
    ben.sync.pass().await.unwrap();
    let lost = ana.database().lost_values().await.unwrap();
    assert!(
        lost.iter().any(|lost| lost.table == "cards"
            && matches!(
                &lost.replaced_by,
                Replacement::DataDependency { write, sources } if *write == delete
                    && sources.iter().any(|source| source.write == migration)
            )),
        "{lost:?}"
    );
    assert_eq!(ben.database().lost_values().await.unwrap(), lost);
    close(vec![ana, ben]).await;
}
