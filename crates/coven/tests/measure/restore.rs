//! What restoring a library-sized store on a new device costs locally, with
//! in-memory storage, so every millisecond is coven's own work: key
//! derivation, decryption, SQLite and the app's triggers.
//!
//! The store holds a music library's rows: 3,000 releases, 39,000 tracks and
//! 39,000 files, written as an import writes them, ten releases a write, with
//! a sync pass after each, then 200 small edits. One run gives the tables
//! triggers that keep a listing and an FTS5 search index, as an app's
//! device-local projections do; another has none, so the difference is
//! the triggers' cost. A third gives each table a CHECK and a STORED
//! generated column, so the loading device judges each row by its table's
//! schema (§9.3). Each restores from a floor, as on a store whose snapshots
//! are a week old.
//!
//! `snapshot_cost` measures the two costs that the snapshot gap's k trades
//! (§16.2): installing a snapshot, and replaying slots, per byte, on the
//! plain schema.

use crate::grace_clock::GraceClock;
use coven::{
    Clock, Coven, CovenBuilder, CovenHandle, CovenResult, CovenWrite, MemoryStorage, Migration,
    ObjectPath, ObjectPrefix, RetryOutcome, RowIdentity, S3Credentials, SecretText, Storage,
    SyncedTable,
};
use coven_database::test_utils::{report_cost, report_time};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const RELEASES: usize = 3_000;
const TRACKS_PER_RELEASE: usize = 13;
const RELEASES_PER_WRITE: usize = 10;
const EDITS: usize = 200;

macro_rules! tables {
    () => {
        "
CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, artist TEXT NOT NULL,
  year INTEGER, label TEXT, catalog TEXT, created_at INTEGER NOT NULL);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL, title TEXT NOT NULL,
  position INTEGER NOT NULL, duration_ms INTEGER NOT NULL, created_at INTEGER NOT NULL);
CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY, track_id TEXT NOT NULL, path TEXT NOT NULL,
  size INTEGER NOT NULL, format TEXT NOT NULL, created_at INTEGER NOT NULL);"
    };
}

/// The tables with a CHECK that reads two columns and a STORED generated
/// column each.
macro_rules! checked_tables {
    () => {
        "
CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, artist TEXT NOT NULL,
  year INTEGER, label TEXT, catalog TEXT, created_at INTEGER NOT NULL,
  sort_name TEXT AS (lower(artist || ' ' || title)) STORED,
  CHECK(length(title) > 0 AND length(artist) > 0));
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL, title TEXT NOT NULL,
  position INTEGER NOT NULL, duration_ms INTEGER NOT NULL, created_at INTEGER NOT NULL,
  seconds INTEGER AS (duration_ms / 1000) STORED,
  CHECK(position > 0 AND duration_ms > 0));
CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY, track_id TEXT NOT NULL, path TEXT NOT NULL,
  size INTEGER NOT NULL, format TEXT NOT NULL, created_at INTEGER NOT NULL,
  name TEXT AS (lower(path || '.' || format)) STORED,
  CHECK(size > 0 AND length(format) > 0));"
    };
}

/// The app's tables in each measured library.
#[derive(Clone, Copy, Debug)]
enum Library {
    /// The tables alone.
    Plain,
    /// The tables with triggers keeping a listing and a search index.
    Projections,
    /// The tables with a CHECK and a generated column each.
    Checked,
}

/// Device-local projections kept by triggers on every row, as a library's
/// listing table and FTS5 search index are.
macro_rules! projections {
    () => {
        "
CREATE TABLE release_listing(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL,
  artist TEXT NOT NULL, tracks INTEGER NOT NULL, duration_ms INTEGER NOT NULL);
CREATE INDEX release_listing_artist ON release_listing(artist, title);
CREATE VIRTUAL TABLE track_search USING fts5(words, track_id UNINDEXED, tokenize = 'trigram');
CREATE INDEX tracks_release ON tracks(release_id, position);
CREATE INDEX files_track ON files(track_id);
CREATE TRIGGER releases_listed AFTER INSERT ON releases BEGIN
  INSERT OR REPLACE INTO release_listing VALUES(NEW.id, NEW.title, NEW.artist,
    (SELECT count(*) FROM tracks WHERE release_id = NEW.id),
    (SELECT coalesce(sum(duration_ms), 0) FROM tracks WHERE release_id = NEW.id));
END;
CREATE TRIGGER releases_renamed AFTER UPDATE ON releases BEGIN
  UPDATE release_listing SET title = NEW.title, artist = NEW.artist WHERE id = NEW.id;
END;
CREATE TRIGGER tracks_listed AFTER INSERT ON tracks BEGIN
  UPDATE release_listing SET tracks = tracks + 1, duration_ms = duration_ms + NEW.duration_ms
    WHERE id = NEW.release_id;
  INSERT INTO track_search(words, track_id) VALUES(lower(NEW.title || ' ' ||
    coalesce((SELECT title || ' ' || artist FROM releases WHERE id = NEW.release_id), '')),
    NEW.id);
END;"
    };
}

/// A builder for a device of `library`.
fn configured(builder: CovenBuilder, library: Library) -> CovenBuilder {
    let tables = ["releases", "tracks", "files"]
        .into_iter()
        .map(|name| SyncedTable::new(name, RowIdentity::SharedKey))
        .collect();
    let sql = match library {
        Library::Plain => tables!(),
        Library::Projections => concat!(tables!(), projections!()),
        Library::Checked => checked_tables!(),
    };
    builder.synced_tables(tables).migrations(vec![Migration::addition(1, "library", sql)])
}

/// One sync pass that starts after this call: the retry's answer comes from
/// the pass that took the request, not one already running.
async fn pass(handle: &CovenHandle, clock: &GraceClock) {
    let after = clock.now();
    match handle.retry_now().await.unwrap().await {
        RetryOutcome::Synced { finished_at } => assert!(finished_at >= after),
        outcome => panic!("{outcome:?}"),
    }
}

/// Write `releases` releases, ten a write, with a sync pass after each.
async fn import(handle: &CovenHandle, clock: &GraceClock, releases: usize) {
    for write in 0..releases / RELEASES_PER_WRITE {
        let rows = write * RELEASES_PER_WRITE..(write + 1) * RELEASES_PER_WRITE;
        handle.write(move |sql| insert_releases(&sql, rows)).await.unwrap();
        pass(handle, clock).await;
    }
}

/// Insert `releases`, each before its tracks and each track before its file.
fn insert_releases(sql: &CovenWrite<'_>, releases: std::ops::Range<usize>) -> CovenResult<()> {
    for release in releases {
        let id = format!("release-{release:05}");
        let created = 1_700_000_000_i64 + release as i64;
        sql.execute(
            "INSERT INTO releases VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            (
                &id,
                format!("Album {release}"),
                format!("Artist {}", release % 400),
                1960_i64 + (release % 60) as i64,
                "Label",
                format!("CAT-{release}"),
                created,
            ),
        )?;
        for track in 0..TRACKS_PER_RELEASE {
            let track_id = format!("{id}-track-{track:02}");
            sql.execute(
                "INSERT INTO tracks VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
                (
                    &track_id,
                    &id,
                    format!("Track {track} of release {release}"),
                    track as i64 + 1,
                    180_000_i64 + track as i64,
                    created,
                ),
            )?;
            let file_id = format!("{track_id}-file");
            let path = format!("Artist {}/Album {release}/{track:02}.flac", release % 400);
            sql.execute(
                "INSERT INTO files VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
                (file_id, &track_id, path, 30_000_000_i64, "flac", created),
            )?;
        }
    }
    Ok(())
}

async fn edit(handle: &CovenHandle, clock: &GraceClock) {
    for edit in 0..EDITS {
        handle
            .write(move |sql| {
                sql.execute(
                    "UPDATE releases SET title = ?1 WHERE id = ?2",
                    (format!("Album {edit} (remastered)"), format!("release-{edit:05}")),
                )?;
                Ok::<_, coven::CovenError>(())
            })
            .await
            .unwrap();
        pass(handle, clock).await;
    }
}

/// Ana's new store on `storage`, syncing.
async fn create(
    storage: &Arc<MemoryStorage>,
    clock: &Arc<GraceClock>,
    root: &std::path::Path,
    library: Library,
) -> CovenHandle {
    let handle = configured(Coven::in_memory(root.into()).builder(), library)
        .clock(clock.clone())
        .storage_connector(storage.clone())
        .create_store("Library", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    handle
        .setup_s3_storage(storage.config(), "key".into(), SecretText::new("secret".into()), |_| {})
        .await
        .unwrap();
    handle.start_sync().await.unwrap();
    handle
}

/// The key `create` set the store up with: a restore code carries none, so a
/// new device enters it.
fn owner_key() -> S3Credentials {
    S3Credentials {
        access_key_id: "key".into(),
        secret_access_key: SecretText::new("secret".into()),
    }
}

/// Restore `code` on a new device, returning its handle and how long the
/// restore took.
async fn restore(
    storage: &Arc<MemoryStorage>,
    clock: &Arc<GraceClock>,
    root: &std::path::Path,
    library: Library,
    code: &str,
) -> (CovenHandle, Duration) {
    let (_cancelling, cancel) = tokio::sync::watch::channel(false);
    let restoring = Instant::now();
    let restored = coven::restore_from_code(
        configured(Coven::in_memory(root.into()).builder(), library)
            .clock(clock.clone())
            .storage_connector(Arc::new(storage.for_device())),
        code,
        Some(owner_key()),
        "Ana's phone",
        |_| {},
        &cancel,
    )
    .await
    .unwrap();
    (restored, restoring.elapsed())
}

async fn restore_cost(library: Library) {
    let clock = GraceClock::new();
    let storage = Arc::new(MemoryStorage::builder().clock(clock.clone()).build().unwrap());
    let owner_root = tempfile::tempdir().unwrap();
    let handle = create(&storage, &clock, owner_root.path(), library).await;
    let building = Instant::now();
    import(&handle, &clock, RELEASES).await;
    // Past retention's week of grace, the next pass writes the floor.
    clock.pass_grace();
    pass(&handle, &clock).await;
    pass(&handle, &clock).await;
    edit(&handle, &clock).await;
    println!("built the store in {:?} ({library:?})", building.elapsed());
    let code = handle.restore_code().await.unwrap();
    handle.close().await.unwrap();

    let device_root = tempfile::tempdir().unwrap();
    let (restored, restored_in) =
        restore(&storage, &clock, device_root.path(), library, &code).await;
    let tracks = track_count(&restored).await;
    assert_eq!(tracks, (RELEASES * TRACKS_PER_RELEASE) as i64);
    println!("restored {tracks} tracks in {restored_in:?} ({library:?})");
    report_time(&format!("restore/{library:?}_floor_true"), restored_in);
    restored.close().await.unwrap();
}

async fn track_count(handle: &CovenHandle) -> i64 {
    handle
        .read(|sql| {
            let count =
                sql.query_row("SELECT count(*) FROM tracks", [], |row| row.get::<_, i64>(0))?;
            Ok::<_, coven::CovenError>(count)
        })
        .await
        .unwrap()
}

/// The sealed bytes of every slot in storage, and how many there are.
async fn slot_bytes(storage: &MemoryStorage, store: coven::StoreId) -> (u64, u64) {
    let (mut bytes, mut slots) = (0, 0);
    for object in storage.list(&ObjectPrefix::all(store)).await.unwrap() {
        if object.path.slot_number().is_some() {
            bytes += object.size;
            slots += 1;
        }
    }
    (bytes, slots)
}

/// The newest snapshot's size: the one the floor names after a pass that
/// covered every slot.
async fn newest_snapshot_bytes(storage: &MemoryStorage, store: coven::StoreId) -> u64 {
    storage
        .list(&ObjectPrefix::all(store))
        .await
        .unwrap()
        .into_iter()
        .filter(|object| object.path.snapshot_id().is_some())
        .max_by_key(|object| object.stored_at)
        .expect("a snapshot")
        .size
}

/// a / b, a measurement's suggestion for the snapshot gap's k (§16.2): a,
/// what installing a snapshot costs per byte, and b, what replaying slots
/// costs per byte, each on a restore with the fixed work of an empty store's
/// restore taken out.
///
/// The same 1,000-release store is restored twice. First by replay: its
/// floor is removed from storage, so the new device reads every slot from
/// slot 1, as before any snapshot. That device then passes the week of
/// grace, snapshots every slot and writes the floor naming it, and a second
/// new device restores from that snapshot and the few slots after it.
async fn snapshot_and_replay_cost(releases: usize) {
    let clock = GraceClock::new();
    let memory = || Arc::new(MemoryStorage::builder().clock(clock.clone()).build().unwrap());

    // The fixed work of a restore: an empty store's.
    let empty = memory();
    let root = tempfile::tempdir().unwrap();
    let handle = create(&empty, &clock, root.path(), Library::Plain).await;
    pass(&handle, &clock).await;
    let code = handle.restore_code().await.unwrap();
    handle.close().await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let (restored, fixed) = restore(&empty, &clock, root.path(), Library::Plain, &code).await;
    restored.close().await.unwrap();

    let storage = memory();
    let owner = tempfile::tempdir().unwrap();
    let handle = create(&storage, &clock, owner.path(), Library::Plain).await;
    let store = handle.store_id();
    import(&handle, &clock, releases).await;
    let code = handle.restore_code().await.unwrap();
    handle.close().await.unwrap();

    storage.delete(&ObjectPath::floor(store)).await.unwrap();
    let (slots_bytes, slots) = slot_bytes(&storage, store).await;
    let replayer = tempfile::tempdir().unwrap();
    let (replayed, replay) =
        restore(&storage, &clock, replayer.path(), Library::Plain, &code).await;
    assert_eq!(track_count(&replayed).await, (releases * TRACKS_PER_RELEASE) as i64);

    replayed.start_sync().await.unwrap();
    clock.pass_grace();
    pass(&replayed, &clock).await;
    pass(&replayed, &clock).await;
    let code = replayed.restore_code().await.unwrap();
    println!("snapshot sections: {:?}", replayed.test_snapshot_section_bytes().await.unwrap());
    replayed.close().await.unwrap();
    let snapshot_bytes = newest_snapshot_bytes(&storage, store).await;
    let (after_bytes, after) = slot_bytes(&storage, store).await;
    let loader = tempfile::tempdir().unwrap();
    let (loaded, load) = restore(&storage, &clock, loader.path(), Library::Plain, &code).await;
    assert_eq!(track_count(&loaded).await, (releases * TRACKS_PER_RELEASE) as i64);
    loaded.close().await.unwrap();

    let per_mb = |time: Duration, bytes: u64| {
        time.saturating_sub(fixed).as_secs_f64() / (bytes as f64 / 1_000_000.0)
    };
    println!("an empty store restores in {fixed:?}");
    println!(
        "replay: {slots} slots, {slots_bytes} bytes, in {replay:?}: b = {:.3} s per MB",
        per_mb(replay, slots_bytes)
    );
    println!(
        "snapshot: {snapshot_bytes} bytes, with {after} slots of {after_bytes} bytes still \
         kept, in {load:?}: a = {:.3} s per MB",
        per_mb(load, snapshot_bytes)
    );
    let (a, b) = (per_mb(load, snapshot_bytes), per_mb(replay, slots_bytes));
    report_cost("snapshot_cost/install_ms_per_mb", a * 1000.0, "ms");
    report_cost("snapshot_cost/replay_ms_per_mb", b * 1000.0, "ms");
    println!("a / b = {:.3}", a / b);
}

/// Print coven's info lines, or what `RUST_LOG` asks for.
fn logs() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

/// Restoring the store into tables with listing and search triggers.
pub(crate) async fn restore_projections() {
    logs();
    restore_cost(Library::Projections).await;
}

/// Restoring the store into tables without triggers.
pub(crate) async fn restore_plain() {
    logs();
    restore_cost(Library::Plain).await;
}

/// Restoring the store into tables whose rows the load judges.
pub(crate) async fn restore_checked() {
    logs();
    restore_cost(Library::Checked).await;
}

/// The two costs that the snapshot gap's k trades, on 1,000 releases.
pub(crate) async fn snapshot_cost() {
    logs();
    snapshot_and_replay_cost(1_000).await;
}
