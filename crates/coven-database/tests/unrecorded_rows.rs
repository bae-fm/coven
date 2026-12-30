//! `drafts`, which the app kept to each device until a breaking migration that
//! starts syncing it, opened on a device that makes no migration write: a row
//! that no merge record names leaves it with the run.

use coven_database::test_support::joining::{dan, registered, registration, CIRCLE};
use coven_database::test_support::migrations::connect;
use coven_database::test_support::snapshots::frames;
use coven_database::test_support::{notes, TestStore, NOTES};
use coven_database::StoreDatabase;
use coven_database_base::{DbError, OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::{Joining, JoiningWrite, Migration};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;

const DRAFTS: &str =
    "CREATE TABLE drafts(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,title TEXT)";

/// The row that the migration inserting one inserts.
const SEED: &str = "INSERT INTO drafts(id,audience,title) VALUES('00000000-0000-4000-8000-000000000009','store','seed')";

/// A migration that keeps the drafts aside, for the joining write.
const KEEP: &str =
    "CREATE TABLE kept(id TEXT NOT NULL PRIMARY KEY,title TEXT); INSERT INTO kept SELECT id,title FROM drafts";

/// The tables the app declares once it syncs `drafts`.
fn all() -> Vec<SyncedTable> {
    let mut tables = notes();
    tables
        .push(SyncedTable::new("drafts", RowIdentity::IndependentUuid).audience_column("audience"));
    tables
}

/// The app before it syncs `drafts`.
fn before() -> Vec<Migration> {
    vec![Migration::addition(1, "notes", NOTES), Migration::addition(2, "drafts", DRAFTS)]
}

/// The app that syncs `drafts`, its migration running `statements`.
fn syncing(statements: &'static str) -> Vec<Migration> {
    let mut migrations = before();
    migrations.push(Migration::breaking(3, "sync drafts", statements, OldWrites::Drop, notes()));
    migrations
}

/// A later release, whose breaking migration checks that each synced row has a
/// merge record.
fn later(statements: &'static str) -> Vec<Migration> {
    let mut migrations = syncing(statements);
    migrations.push(Migration::breaking(
        4,
        "again",
        "UPDATE drafts SET title=upper(title)",
        OldWrites::Drop,
        all(),
    ));
    migrations
}

fn draft(number: u8, audience: Audience) -> String {
    format!(
        "INSERT INTO drafts(id,audience,title) VALUES('00000000-0000-4000-8000-00000000000{number}','{audience}','app')"
    )
}

/// The app's drafts: one in the store, one naming a circle the device doesn't
/// read.
async fn write_drafts(db: &StoreDatabase) {
    for statement in [draft(1, Audience::Store), draft(2, Audience::Circle(CIRCLE))] {
        db.write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    }
}

fn drafts(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query("SELECT title FROM drafts ORDER BY id", [], |r| r.get(0)).unwrap()
    })
}

/// Open the later release, which fails where a synced row has no record.
async fn a_later_breaking_migration_opens(store: &TestStore, statements: &'static str) {
    let db = store
        .builder(all(), later(statements))
        .pending_records::<coven_database::test_support::pending::Record>()
        .open()
        .await
        .unwrap();
    db.close().await.unwrap();
}

/// What a new installation's first open is for.
#[derive(Clone, Copy)]
enum Installs {
    /// A join, whose store the app then opens as its own.
    Join,
    /// A restore or a reset device, which no ordinary open takes until it has
    /// finished.
    Restore,
}

/// A store a join published, its app at the version before `drafts` syncs.
async fn joined(store: &TestStore) -> StoreDatabase {
    let db = store.builder(notes(), before()).loading_store().open().await.unwrap();
    db.initialize_joined_store("Household".into(), coven_merge::slot(1)).await.unwrap();
    db
}

/// A join's app writes drafts before its store loads, and an update starts
/// syncing them.
async fn an_update_before_the_load_takes_out_the_apps_rows(statements: &'static str) {
    let store = TestStore::new();
    let db = joined(&store).await;
    write_drafts(&db).await;
    db.close().await.unwrap();
    let db = store.builder(all(), syncing(statements)).open().await.unwrap();
    assert_eq!(drafts(&db), Vec::<String>::new());
    db.close().await.unwrap();
    a_later_breaking_migration_opens(&store, statements).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_update_before_the_load_takes_out_the_apps_rows;
    with_rows_the_app_wrote("");
    with_a_row_the_migration_inserted(SEED);
}

/// A new installation whose first open already syncs `drafts`, with a row its
/// migration inserts.
async fn a_first_open_takes_out_the_rows_a_migration_inserted(installs: Installs) {
    let store = TestStore::new();
    let db = store.builder(all(), syncing(SEED)).loading_store().open().await.unwrap();
    assert_eq!(drafts(&db), Vec::<String>::new());
    if let Installs::Join = installs {
        db.initialize_joined_store("Household".into(), coven_merge::slot(1)).await.unwrap();
    }
    db.close().await.unwrap();
    let reopened = match installs {
        Installs::Join => store.builder(all(), later(SEED)),
        Installs::Restore => store.builder(all(), later(SEED)).loading_store(),
    };
    reopened.open().await.unwrap().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_first_open_takes_out_the_rows_a_migration_inserted;
    on_a_join(Installs::Join);
    on_a_restore(Installs::Restore);
}

/// A device that applies the slots from the first, and so loads nothing, keeps
/// no such row either.
#[tokio::test]
async fn a_device_that_applies_the_slots_from_the_first_has_no_row_without_a_record() {
    let store = TestStore::new();
    let db = store.builder(all(), syncing(SEED)).loading_store().open().await.unwrap();
    db.admin_fixture(registration(), registered(&store, dan()), None).await.unwrap();
    assert_eq!(drafts(&db), Vec::<String>::new());
    db.close().await.unwrap();
    a_later_breaking_migration_opens(&store, SEED).await;
}

/// A device that has loaded its store and hasn't applied its registration
/// waits for its rebuild, and takes out the rows as well.
async fn an_update_after_the_load_takes_out_the_rows(statements: &'static str, installs: Installs) {
    let ids = SequentialIds::new();
    let [writer_store, store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let writer = writer_store.builder(notes(), before()).open().await.unwrap();
    connect(&writer).await;
    let snapshot = frames(&writer, Audience::Store).await;
    let db = match installs {
        Installs::Join => joined(&store).await,
        Installs::Restore => store.builder(notes(), before()).loading_store().open().await.unwrap(),
    };
    let mut reload = coven_database::test_support::reload::<_, std::io::Empty>(
        &db,
        vec![snapshot.input()],
        vec![],
        std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
    )
    .await;
    reload.state = writer.store_state().await.unwrap();
    db.load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .unwrap();
    // A restore takes no write of the app's until it has finished.
    if let Installs::Join = installs {
        write_drafts(&db).await;
    }
    db.close().await.unwrap();
    let update = store
        .builder(all(), syncing(statements))
        .pending_records::<coven_database::test_support::pending::Record>();
    let update = match installs {
        Installs::Join => update,
        Installs::Restore => update.loading_store(),
    };
    let db = update.open().await.unwrap();
    assert_eq!(drafts(&db), Vec::<String>::new());
    db.close().await.unwrap();
    writer.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_update_after_the_load_takes_out_the_rows;
    a_joins_rows_the_app_wrote("", Installs::Join);
    a_joins_row_the_migration_inserted(SEED, Installs::Join);
    a_restores_row_the_migration_inserted(SEED, Installs::Restore);
}

/// The joining write inserts a draft that the migration kept aside, under its
/// old key.
#[tokio::test]
async fn the_joining_write_inserts_a_kept_row_under_its_old_key() {
    let store = TestStore::new();
    let db = joined(&store).await;
    write_drafts(&db).await;
    db.close().await.unwrap();
    let joining = |sql: &JoiningWrite<'_>, _: &Joining| -> Result<(), DbError> {
        sql.execute_batch(
            "INSERT INTO drafts(id,audience,title) SELECT id,'store',title FROM kept",
        )?;
        Ok(())
    };
    let db = store.builder(all(), syncing(KEEP)).joining_write(joining).open().await.unwrap();
    assert_eq!(drafts(&db), Vec::<String>::new());
    db.admin_fixture(registration(), registered(&store, dan()), None).await.unwrap();
    assert_eq!(drafts(&db), ["app", "app"]);
    db.close().await.unwrap();
}
