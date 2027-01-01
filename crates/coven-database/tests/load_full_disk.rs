//! A disk that fills during a load leaves the store with the rows it had,
//! and the next load works once there is room (§16.5). `PRAGMA
//! max_page_count` fails the statements that allocate pages, and sqlive's
//! full disk the writes it can't: the WAL's, a checkpoint's and those of
//! temporary and sort files. That disk is the whole process's, so these
//! tests run one at a time.

use coven_database::test_support::library::{library, Held, LIBRARY, TABLES};
use coven_database::test_support::snapshots::{file_after, frames, id, load_files, SnapshotFrames};
use coven_database::test_support::{self, TestStore};
use coven_database::test_utils::{LiveSql, TestAuthorship};
use coven_database::{SnapshotStaging, StoreDatabase};
use coven_database_base::DbError;
use coven_database_transactions::Migration;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use sqlive::full_disk::{self, DiskFile, FullDisk};
use sqlive::{CacheSize, CommitPoint, SqliteSettings, WalAutocheckpoint};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// The library, with an index of the tracks' titles.
fn schema() -> String {
    format!("{LIBRARY}\nCREATE INDEX tracks_title ON tracks(title);")
}

/// A device-local table that the app's trigger writes as a release arrives,
/// naming a track that arrives later.
const SEEN: &str = "
CREATE TABLE seen(track TEXT NOT NULL PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE);
CREATE TRIGGER seen_release AFTER INSERT ON releases WHEN NEW.id GLOB 'r*' BEGIN
  INSERT INTO seen VALUES('t' || substr(NEW.id, 2));
END;";

/// As many pages as SQLite gives a database.
const ROOM: u32 = 1_073_741_823;

/// Each test holds the disk alone.
async fn alone() -> tokio::sync::MutexGuard<'static, ()> {
    static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let alone = ALONE.lock().await;
    full_disk::install();
    alone
}

async fn open(store: &TestStore, schema: &str, settings: SqliteSettings) -> StoreDatabase {
    let schema: &'static str = schema.to_owned().leak();
    store
        .builder(library(), vec![Migration::addition(1, "library", schema)])
        .sqlite_settings(settings)
        .open()
        .await
        .unwrap()
}

async fn run(db: &StoreDatabase, statements: String) -> Result<(), DbError> {
    db.write(move |context| {
        context.execute_batch(&statements)?;
        Ok::<_, DbError>(())
    })
    .await
}

/// `count` releases, each with a track and a file, and titles of `length`
/// bytes.
fn releases(count: u32, length: u32) -> String {
    let numbers =
        format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{count})");
    let title = format!("printf('%0{length}d', i)");
    format!(
        "INSERT INTO releases {numbers} SELECT 'r'||i,{title},1,2 FROM n;
         INSERT INTO tracks(id,release_id,position,title,cover)
         {numbers} SELECT 't'||i,'r'||i,1,{title},'r'||i FROM n;
         INSERT INTO files {numbers} SELECT 'f'||i,'t'||i,'path '||i,i FROM n"
    )
}

/// The snapshot of another device's `count` releases, made once.
async fn snapshot_of(ids: &SequentialIds, count: u32, length: u32) -> SnapshotFrames {
    static MADE: tokio::sync::Mutex<BTreeMap<(u32, u32), SnapshotFrames>> =
        tokio::sync::Mutex::const_new(BTreeMap::new());
    // Every call draws the source's ids, so the store that loads is another
    // device.
    let source_store = TestStore::with_ids(ids);
    let mut made = MADE.lock().await;
    if let Some(snapshot) = made.get(&(count, length)) {
        return snapshot.clone();
    }
    let source = open(&source_store, &schema(), SqliteSettings::default()).await;
    run(&source, releases(count, length)).await.unwrap();
    let snapshot = frames(&source, Audience::Store).await;
    source.close().await.unwrap();
    made.insert((count, length), snapshot.clone());
    snapshot
}

/// A store with the library, and a snapshot of another device's `count`
/// releases for it to load.
async fn fixture(
    count: u32,
    length: u32,
    schema: &str,
    settings: SqliteSettings,
) -> (TestStore, StoreDatabase, SnapshotFrames) {
    let ids = SequentialIds::new();
    let snapshot = snapshot_of(&ids, count, length).await;
    let store = TestStore::with_ids(&ids);
    let db = open(&store, schema, settings).await;
    (store, db, snapshot)
}

async fn stage(db: &StoreDatabase, snapshot: &SnapshotFrames) -> Result<SnapshotStaging, DbError> {
    let mut staging =
        db.begin_load().await?.stage_snapshot(id(Audience::Store), snapshot.prefix.clone()).await?;
    let mut staged = Ok(());
    for chunk in snapshot.concat().chunks(coven_format::chunks::CHUNK_SIZE) {
        staged = staging.stage(chunk.to_vec()).await;
        if staged.is_err() {
            break;
        }
    }
    if staged.is_ok() {
        staged = staging.finish().await;
    }
    match staged {
        Ok(()) => Ok(staging),
        Err(error) => {
            // A disk still full may refuse the removal too.
            if let Err(removal) = staging.discard().await {
                assert_full(&removal);
            }
            Err(error)
        }
    }
}

async fn load(db: &StoreDatabase, staging: SnapshotStaging, through: u64) -> Result<(), DbError> {
    let state = db.store_state().await.unwrap();
    let member = test_support::member(1);
    db.load_snapshots::<test_support::pending::Record, std::io::Empty>(
        coven_database_transactions::SnapshotReload {
            target: through,
            snapshots: vec![coven_database_transactions::SnapshotSource::file(
                id(Audience::Store),
                staging,
            )],
            slots: vec![],
            reads: state.readable_circles(&member),
            not_left: state.readable_circles(&member),
            state,
            roles: Vec::new(),
            cutoffs: vec![],
            provider_access: Vec::new(),
            boundaries: vec![],
            operation: None,
            rebuilds: Vec::new(),
            member,
            authorship: Arc::new(TestAuthorship),
        },
        None,
    )
    .await
}

async fn stage_and_load(db: &StoreDatabase, snapshot: &SnapshotFrames) -> Result<(), DbError> {
    let staging = stage(db, snapshot).await?;
    load(db, staging, snapshot.prefix.through).await
}

fn releases_held(db: &StoreDatabase) -> i64 {
    test_support::count(db, "releases")
}

/// The number `pragma` gives on `db`'s writer.
fn writer_pragma(db: &StoreDatabase, pragma: &str) -> u32 {
    db.inspect_writer(|db, _| db.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0)).unwrap())
}

/// Run `statement` on the input database's connections.
fn on_inputs(db: &StoreDatabase, statement: &str) {
    db.inspect_connections(|connection| {
        let file: String = connection
            .query_row("SELECT file FROM pragma_database_list WHERE name='main'", [], |r| r.get(0))
            .unwrap();
        if file.ends_with("inputs.db") {
            connection.batch(statement).unwrap();
        }
    });
}

/// The number `pragma` gives on the input writer, which alone has temporary
/// tables.
fn input_pragma(db: &StoreDatabase, pragma: &str) -> u32 {
    let mut most = 0;
    db.inspect_connections(|connection| {
        let file: String = connection
            .query_row("SELECT file FROM pragma_database_list WHERE name='main'", [], |r| r.get(0))
            .unwrap();
        if file.ends_with("inputs.db") {
            let value: u32 =
                connection.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0)).unwrap();
            most = most.max(value);
        }
    });
    most
}

#[track_caller]
fn assert_full(error: &DbError) {
    assert!(error.is_disk_full() && error.is_disk(), "{error:?}");
}

/// Give `db`'s library a row, so that it stages in temporary tables and its
/// load copies them to the writer's.
async fn have_a_row(db: &StoreDatabase) {
    run(db, "INSERT INTO releases VALUES('had','had',1,2)".into()).await.unwrap();
}

/// The store that failed a load for a full disk reads and takes writes, has
/// what it had, and loads once there is room, without a restart. `left` is
/// the staged records that the full disk refused to remove, which that load
/// neither reads nor changes.
async fn goes_on(db: &StoreDatabase, before: Held, left: u64, snapshot: &SnapshotFrames) {
    assert_eq!(Held::of(db), before);
    let had = releases_held(db);
    run(db, "INSERT INTO releases VALUES('mine','kept',1,2)".into()).await.unwrap();
    assert_eq!(releases_held(db), had + 1);
    stage_and_load(db, snapshot).await.unwrap();
    assert!(releases_held(db) > had + 1);
    assert_eq!(db.staged_snapshot_records().await.unwrap(), left);
}

/// Staging that fills the input database's temporary tables fails with the
/// full disk and leaves nothing staged. The dropped tables' pages stay in
/// that database's file, which the next staging fills: it needs no page
/// more.
#[tokio::test]
async fn a_staging_that_fills_the_disk_stages_into_the_same_pages_once_there_is_room() {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), SqliteSettings::default()).await;
    have_a_row(&db).await;
    let before = Held::of(&db);
    let pages = input_pragma(&db, "temp.page_count");
    on_inputs(&db, &format!("PRAGMA temp.max_page_count={}", pages + 40));
    let error = stage(&db, &snapshot).await.map(drop).unwrap_err();
    assert_full(&error);
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    assert_eq!(Held::of(&db), before);

    on_inputs(&db, &format!("PRAGMA temp.max_page_count={ROOM}"));
    stage(&db, &snapshot).await.unwrap().discard().await.unwrap();
    let filled = input_pragma(&db, "temp.page_count");
    assert!(input_pragma(&db, "temp.freelist_count") > 100);
    on_inputs(&db, &format!("PRAGMA temp.max_page_count={filled}"));
    let staging = stage(&db, &snapshot).await.unwrap();
    assert_eq!(input_pragma(&db, "temp.page_count"), filled);
    on_inputs(&db, &format!("PRAGMA temp.max_page_count={ROOM}"));
    load(&db, staging, snapshot.prefix.through).await.unwrap();
    assert_eq!(releases_held(&db), 201);
    db.close().await.unwrap();
}

/// A load of an empty library stages in a file. A disk that fills as staging
/// writes it, or has no room for it at all, gives its space back with the file.
async fn a_staging_file_that_fills_the_disk_is_deleted(room: u64) {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), SqliteSettings::default()).await;
    let before = Held::of(&db);
    let full = full_disk::fill(&[DiskFile::Database], room);
    let error = stage(&db, &snapshot).await.map(drop).unwrap_err();
    assert_full(&error);
    assert!(full.refused(DiskFile::Database) > 0);
    drop(full);
    test_support::assert_no_staging(&db).await;
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_staging_file_that_fills_the_disk_is_deleted;
    a_staging_file_with_no_room_is_deleted(0);
    a_staging_file_with_room_for_some_batches_is_deleted(200_000);
}

/// A load writes nothing to its staging file, for a snapshot of several files
/// too: with no room for a page of it at the store's COMMIT, the load commits
/// and the library has its rows.
#[tokio::test]
async fn a_load_commits_with_no_room_in_its_staging_file() {
    let _alone = alone().await;
    let ids = SequentialIds::new();
    let (source_store, store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let source = open(&source_store, &schema(), SqliteSettings::default()).await;
    run(&source, releases(20, 100)).await.unwrap();
    test_support::library::publish(&source, &[&source]).await;
    let whole = file_after(&source, 0, 1).await;
    run(&source, "UPDATE releases SET title='edited' WHERE id='r1'".into()).await.unwrap();
    test_support::library::publish(&source, &[&source]).await;
    let files = [whole.clone(), file_after(&source, whole.prefix.through, 2).await];
    let db = open(&store, &schema(), SqliteSettings::default()).await;
    let full: Arc<Mutex<Option<FullDisk>>> = Arc::default();
    let filling = full.clone();
    db.inspect_writer(|db, _| {
        db.on_commit_point(move |point| {
            *filling.lock().unwrap() = match point {
                CommitPoint::Judged => Some(full_disk::fill(&[DiskFile::Database], 0)),
                CommitPoint::Committed | CommitPoint::Observed => None,
            };
        })
    });
    load_files(&db, &files).await.unwrap();
    db.inspect_writer(|db, _| db.on_commit_point(|_| {}));
    test_support::library::assert_installed(&source, &db, &[Audience::Store]).await;
    test_support::assert_no_staging(&db).await;
    for db in [source, db] {
        db.close().await.unwrap();
    }
}

/// The install fills the store's database, or its writer's temporary tables.
async fn an_install_that_allocates_past_the_disk_changes_nothing(database: &str, rows: bool) {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), SqliteSettings::default()).await;
    if rows {
        have_a_row(&db).await;
    }
    db.inspect_writer(|db, _| db.test_fill_without_indexes_from(1));
    let before = Held::of(&db);
    // A temporary database a load has used has pages of its own.
    let pages = writer_pragma(&db, &format!("{database}.page_count")).max(1);
    writer_pragma(&db, &format!("{database}.max_page_count={pages}"));
    let error = stage_and_load(&db, &snapshot).await.unwrap_err();
    assert_full(&error);
    writer_pragma(&db, &format!("{database}.max_page_count={ROOM}"));
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_install_that_allocates_past_the_disk_changes_nothing;
    a_full_store_database_fails_the_install_whole("main", true);
    a_full_temporary_database_of_the_writer_fails_the_install_whole("temp", true);
    a_full_store_database_fails_the_first_install_whole("main", false);
    a_full_temporary_database_of_the_writer_fails_the_first_install_whole("temp", false);
}

/// Fill the store's database as the writer passes `point`, and tell when it
/// did.
fn full_at(db: &StoreDatabase, point: &'static str) -> Arc<Mutex<bool>> {
    let passed = Arc::new(Mutex::new(false));
    let told = passed.clone();
    db.inspect_writer(|db, _| {
        db.test_fill_without_indexes_from(1);
        db.on_test_point(move |db, name| {
            if name == point {
                let pages: u32 = db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
                db.batch(&format!("PRAGMA max_page_count={pages}")).unwrap();
                *told.lock().unwrap() = true;
            }
        })
    });
    passed
}

/// SQLite can end a transaction itself where a statement finds the disk full.
/// No statement of the load then runs outside one: the store has what it had,
/// its triggers and indexes among it. The disk fills in the second try of a
/// statement that failed a key (`keys deferred`), and in the build of the
/// app's indexes, after their rows.
async fn a_disk_that_fills_late_in_an_install_changes_nothing(schema: &str, point: &'static str) {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, schema, SqliteSettings::default()).await;
    let before = Held::of(&db);
    let passed = full_at(&db, point);
    let error = stage_and_load(&db, &snapshot).await.unwrap_err();
    assert_full(&error);
    assert!(*passed.lock().unwrap(), "the load passed {point}");
    db.inspect_writer(|db, _| db.on_test_point(|_, _| {}));
    writer_pragma(&db, &format!("max_page_count={ROOM}"));
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_disk_that_fills_in_a_statements_second_try_changes_nothing() {
    a_disk_that_fills_late_in_an_install_changes_nothing(
        &format!("{}{SEEN}", schema()),
        "keys deferred",
    )
    .await;
}

#[tokio::test]
async fn a_disk_that_fills_as_the_indexes_are_made_changes_nothing() {
    a_disk_that_fills_late_in_an_install_changes_nothing(&schema(), "filled tracks").await;
}

/// The WAL has no room, for the COMMIT of a load whose pages the cache holds,
/// or for the pages a smaller cache writes before it. It may take the first of
/// them: `room` bytes.
async fn a_load_that_the_wal_has_no_room_for_changes_nothing(cache: Option<CacheSize>, room: u64) {
    let _alone = alone().await;
    let settings = SqliteSettings { cache_size: cache, ..Default::default() };
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), settings).await;
    let before = Held::of(&db);
    let staging = stage(&db, &snapshot).await.unwrap();
    let full = full_disk::fill(&[DiskFile::Wal], room);
    let error = load(&db, staging, snapshot.prefix.through).await.unwrap_err();
    assert_full(&error);
    assert!(full.refused(DiskFile::Wal) > 0);
    drop(full);
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_that_the_wal_has_no_room_for_changes_nothing;
    a_commit_the_wal_has_no_room_for_changes_nothing(None, 0);
    a_commit_the_wal_has_room_for_half_of_changes_nothing(None, 200_000);
    a_spill_the_wal_has_no_room_for_changes_nothing(Some(CacheSize::Pages(10)), 0);
}

/// A load writes journals of single statements, and files of the tables that
/// SQLite makes for one statement.
async fn a_load_whose_statements_have_no_room_for_their_files_changes_nothing(
    file: DiskFile,
    releases: u32,
    length: u32,
) {
    let _alone = alone().await;
    let (_store, db, snapshot) =
        fixture(releases, length, &format!("{}{SEEN}", schema()), SqliteSettings::default()).await;
    let before = Held::of(&db);
    let staging = stage(&db, &snapshot).await.unwrap();
    let full = full_disk::fill(&[file], 0);
    let error = load(&db, staging, snapshot.prefix.through).await.unwrap_err();
    assert_full(&error);
    assert!(full.refused(file) > 0);
    drop(full);
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_whose_statements_have_no_room_for_their_files_changes_nothing;
    a_statement_journal_with_no_room_fails_the_install_whole(DiskFile::StatementJournal, 600, 1000);
    a_transient_table_with_no_room_fails_the_install_whole(DiskFile::Transient, 600, 5000);
}

/// The temporary tables spill to their files, staging's on the input
/// connection and the install's on the writer, once their rows pass the cache.
/// A disk that refuses their writes may refuse the removal of what was staged
/// too: those records stay until the store closes.
#[tokio::test]
async fn a_temporary_file_with_no_room_fails_the_staging_and_the_install_whole() {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), SqliteSettings::default()).await;
    have_a_row(&db).await;
    let before = Held::of(&db);
    on_inputs(&db, "PRAGMA temp.cache_size=50");
    db.inspect_writer(|db, _| db.batch("PRAGMA temp.cache_size=50").unwrap());
    let full = full_disk::fill(&[DiskFile::TemporaryDatabase], 0);
    let error = stage(&db, &snapshot).await.map(drop).unwrap_err();
    assert_full(&error);
    assert!(full.refused(DiskFile::TemporaryDatabase) > 0);
    drop(full);

    let staging = stage(&db, &snapshot).await.unwrap();
    let full = full_disk::fill(&[DiskFile::TemporaryDatabase], 0);
    let error = load(&db, staging, snapshot.prefix.through).await.unwrap_err();
    assert_full(&error);
    assert!(full.refused(DiskFile::TemporaryDatabase) > 0);
    // The staging's removal runs again as it drops, on a disk still full.
    db.abandoned_stagings_removed().await;
    drop(full);
    let left = db.staged_snapshot_records().await.unwrap();
    goes_on(&db, before, left, &snapshot).await;
    db.close().await.unwrap();
}

/// An index of more entries than SQLite sorts in memory sorts them in files.
#[tokio::test]
async fn a_sort_file_with_no_room_fails_the_install_whole() {
    let _alone = alone().await;
    let settings = SqliteSettings { cache_size: Some(CacheSize::Pages(100)), ..Default::default() };
    let (_store, db, snapshot) = fixture(600, 3000, &schema(), settings).await;
    let before = Held::of(&db);
    let full: Arc<Mutex<Option<FullDisk>>> = Arc::default();
    let filling = full.clone();
    db.inspect_writer(|db, _| {
        db.test_fill_without_indexes_from(1);
        db.on_test_point(move |_, name| {
            if name == "filled tracks" {
                *filling.lock().unwrap() = Some(full_disk::fill(&[DiskFile::TemporaryJournal], 0));
            }
        })
    });
    let error = stage_and_load(&db, &snapshot).await.unwrap_err();
    assert_full(&error);
    let full = full.lock().unwrap().take().expect("the load built the indexes");
    assert!(full.refused(DiskFile::TemporaryJournal) > 0);
    drop(full);
    db.inspect_writer(|db, _| db.on_test_point(|_, _| {}));
    goes_on(&db, before, 0, &snapshot).await;
    db.close().await.unwrap();
}

/// Once the store's commit has succeeded, the load has: here the disk then
/// has no room to end the input connection's transaction or to remove what
/// was staged. The next load reads none of that.
#[tokio::test]
async fn a_load_that_committed_succeeds_though_its_staging_cant_be_removed() {
    let _alone = alone().await;
    let (_store, db, snapshot) = fixture(200, 1000, &schema(), SqliteSettings::default()).await;
    have_a_row(&db).await;
    let staging = stage(&db, &snapshot).await.unwrap();
    on_inputs(&db, "PRAGMA temp.cache_size=50");
    let full: Arc<Mutex<Option<FullDisk>>> = Arc::default();
    let filling = full.clone();
    db.inspect_writer(|db, _| {
        db.on_commit_point(move |point| {
            let mut full = filling.lock().unwrap();
            if point == CommitPoint::Committed && full.is_none() {
                *full = Some(full_disk::fill(&[DiskFile::TemporaryDatabase], 0));
            }
        })
    });
    load(&db, staging, snapshot.prefix.through).await.unwrap();
    let full = full.lock().unwrap().take().expect("the load committed");
    assert!(full.refused(DiskFile::TemporaryDatabase) > 0);
    // The staging's removal runs again as it drops, on a disk still full.
    tokio::time::timeout(HANG_GUARD, db.abandoned_stagings_removed()).await.unwrap();
    drop(full);
    assert_eq!(releases_held(&db), 201);
    db.inspect_writer(|db, _| db.on_commit_point(|_| {}));
    stage_and_load(&db, &snapshot).await.unwrap();
    assert_eq!(releases_held(&db), 201);
    db.close().await.unwrap();
}

/// A checkpoint that finds the disk full fails the store's handle until it is
/// opened again (§4), which has the whole load.
#[tokio::test]
async fn a_checkpoint_after_a_load_that_finds_the_disk_full_keeps_the_load() {
    let _alone = alone().await;
    let settings = SqliteSettings {
        wal_autocheckpoint: Some(WalAutocheckpoint::Pages(500.try_into().unwrap())),
        ..Default::default()
    };
    let (store, db, snapshot) = fixture(20, 100, &schema(), settings.clone()).await;
    let mut titles: coven_database_base::LiveQuery<Vec<String>, DbError> =
        db.subscribe(LiveSql::of("SELECT title FROM releases WHERE id='big'", |r| r.get(0)));
    test_support::next(&mut titles).await;
    stage_and_load(&db, &snapshot).await.unwrap();
    let loaded = Held::of(&db);

    let full = full_disk::fill(&[DiskFile::Database], 0);
    // More of the WAL than a checkpoint leaves.
    let big =
        run(&db, "INSERT INTO releases VALUES('big',hex(randomblob(2000000)),1,2)".into()).await;
    assert!(matches!(big, Ok(()) | Err(DbError::CheckpointFailed(_))), "{big:?}");
    let failed = loop {
        if let Err(error) = test_support::next_result(&mut titles).await {
            break error;
        }
    };
    assert!(matches!(failed, DbError::CheckpointFailed(_)), "{failed:?}");
    assert_full(&failed);
    drop(full);
    let refused = run(&db, "DELETE FROM releases".into()).await;
    assert!(matches!(refused, Err(DbError::CheckpointFailed(_))), "{refused:?}");
    drop(titles);
    drop(db);
    let db = open(&store, &schema(), settings).await;
    assert_eq!(releases_held(&db), 21);
    run(&db, "DELETE FROM releases WHERE id='big'".into()).await.unwrap();
    assert_eq!(Held::of(&db).rows(&TABLES), loaded.rows(&TABLES));
    db.close().await.unwrap();
}
