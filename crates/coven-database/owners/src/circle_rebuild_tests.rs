use super::*;
use crate::test_support::migrations::connect;
use crate::test_support::snapshots::{frames, SnapshotFrames};
use crate::test_support::{count, sql};
use crate::test_support::{MadeStores, TestStore};
use coven_database_base::{FileColumn, OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_foundation::files::FileArea;
use coven_foundation::id_source::{CircleId, SequentialIds};

const PINS: &str =
    "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT NOT NULL)";

fn tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience")]
}

pub(crate) fn garden() -> CircleId {
    CircleId(uuid::Uuid::from_u128(11))
}

/// Version 1 makes the tables; 2 renames a column (breaking); 3 adds a table.
fn migrations(starts_from: Vec<SyncedTable>) -> Vec<Migration> {
    vec![
        Migration::addition(1, "pins", PINS),
        Migration::breaking(
            2,
            "rename",
            "ALTER TABLE pins RENAME COLUMN title TO name",
            OldWrites::Drop,
            starts_from,
        ),
        Migration::addition(3, "extra", "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY)"),
    ]
}

async fn open_app(store: &TestStore) -> StoreDatabase {
    store.builder(tables(), migrations(tables())).open().await.unwrap()
}

/// The folder a rebuild's store takes in the real store's.
pub(crate) fn rebuild_folder(store: &TestStore) -> std::path::PathBuf {
    store.directory().area_path(FileArea::Cache).parent().unwrap().join("rebuild")
}

fn schema_of(rebuild: &RebuildDatabase, table: &'static str) -> String {
    rebuild.database.as_ref().unwrap().inspect_writer(|db, _| {
        db.query_row("SELECT sql FROM main.sqlite_schema WHERE name=?1", [table], |r| r.get(0))
            .unwrap()
    })
}

/// A device at version 1 holding a pin in Garden, and its snapshots of the
/// circle and of the store. Its id is the one each `TestStore::new` takes.
async fn version_one() -> (TestStore, StoreDatabase, SnapshotFrames, SnapshotFrames) {
    static MADE: MadeVersionOne = MadeStores::new();
    copy_version_one(&MADE, &SequentialIds::new()).await
}

/// `version_one` with an id of its own, the one after the app's store that
/// alone took `ids` before.
async fn version_one_beside_app(
    ids: &SequentialIds,
) -> (TestStore, StoreDatabase, SnapshotFrames, SnapshotFrames) {
    static MADE: MadeVersionOne = MadeStores::new();
    copy_version_one(&MADE, ids).await
}

/// The store at version 1, with its circle's and its store's snapshots.
type MadeVersionOne = MadeStores<1, (SnapshotFrames, SnapshotFrames)>;

async fn copy_version_one(
    made: &MadeVersionOne,
    ids: &SequentialIds,
) -> (TestStore, StoreDatabase, SnapshotFrames, SnapshotFrames) {
    let open = async |store: &TestStore| {
        store.builder(tables(), vec![Migration::addition(1, "pins", PINS)]).open().await.unwrap()
    };
    let ([store], (circle, store_frames)) = made
        .copy(ids, async |[store]| {
            let db = open(store).await;
            connect(&db).await;
            store.join_circle(&db, garden());
            let statement = format!(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001','{}','song')",
                Audience::Circle(garden())
            );
            db.write(move |context| {
                context.execute_batch(&statement)?;
                Ok(())
            })
            .await
            .unwrap();
            let circle = frames(&db, Audience::Circle(garden())).await;
            let store_frames = crate::test_support::snapshots::capture(
                &db,
                crate::test_support::snapshots::id(Audience::Store),
            )
            .await;
            ([db], (circle, store_frames))
        })
        .await;
    let db = open(&store).await;
    (store, db, circle, store_frames)
}

async fn stage(load: &crate::LoadStagings, snapshot: &SnapshotFrames) -> crate::SnapshotStaging {
    let (id, prefix, _) = snapshot.input();
    let mut staging = load.stage_snapshot(id, prefix).await.unwrap();
    for chunk in snapshot.concat().chunks(coven_format::chunks::CHUNK_SIZE) {
        staging.stage(chunk.to_vec()).await.unwrap();
    }
    staging.finish().await.unwrap();
    staging
}

#[tokio::test]
async fn a_circle_at_version_one_opens_a_rebuild_at_that_version() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    assert!(schema_of(&rebuild, "pins").contains("title"), "the scratch is at version 1");
    assert!(rebuild.database.as_ref().unwrap().schema_version().await.unwrap() <= 1);
    assert!(rebuild_folder(&store).exists());
    // The real store reads and writes meanwhile.
    sql(&app, "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000002','store','real')")
        .await
        .unwrap();
    assert_eq!(count(&app, "pins"), 1);
    assert_eq!(app.schema_version().await.unwrap(), 3);
    rebuild.discard().await.unwrap();
    assert!(!rebuild_folder(&store).exists(), "discard leaves no folder");
    app.close().await.unwrap();
}

#[tokio::test]
async fn snapshots_of_version_one_load_into_it() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    load_version_one_into_a_rebuild(app).await;
}

/// The rebuild's store leaves out the app's fills: a trigger that one names may
/// come with a later migration.
#[tokio::test]
async fn a_rebuild_loads_where_a_fill_names_a_later_migrations_trigger() {
    let store = TestStore::new();
    let mut migrations = migrations(tables());
    migrations.push(Migration::addition(
        4,
        "copies",
        "CREATE TABLE copies(id TEXT NOT NULL PRIMARY KEY);
         CREATE TRIGGER copied AFTER INSERT ON extra BEGIN INSERT INTO copies VALUES(new.id); END",
    ));
    let app = store
        .builder(tables(), migrations)
        .fill(coven_database_base::Fill {
            name: "copies",
            triggers: &["copied"],
            tables: &["copies"],
            sql: "DELETE FROM copies; INSERT INTO copies SELECT id FROM extra",
        })
        .open()
        .await
        .unwrap();
    load_version_one_into_a_rebuild(app).await;
}

/// Load the snapshots of a store at version 1 into a rebuild of `app`'s.
async fn load_version_one_into_a_rebuild(app: StoreDatabase) {
    let (_source_store, source, circle, store_frames) = version_one().await;
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let state = source.store_state().await.unwrap();
    let target = circle.prefix.through.max(store_frames.prefix.through);
    let load = rebuild.begin_load().await.unwrap();
    let mut snapshots = Vec::new();
    for snapshot in [&store_frames, &circle] {
        let (id, _, _) = snapshot.input();
        snapshots.push(coven_database_transactions::SnapshotSource::file(
            id,
            stage(&load, snapshot).await,
        ));
    }
    rebuild
        .load::<crate::test_support::pending::Record, std::io::Empty>(
            coven_database_transactions::SnapshotReload {
                snapshots,
                slots: vec![],
                target,
                reads: state.readable_circles(&crate::test_support::member(1)),
                not_left: state.readable_circles(&crate::test_support::member(1)),
                state,
                provider_access: Vec::new(),
                roles: Vec::new(),
                cutoffs: vec![],
                boundaries: vec![],
                operation: None,
                rebuilds: Vec::new(),
                member: crate::test_support::member(1),
                authorship: std::sync::Arc::new(crate::test_utils::TestAuthorship),
            },
            target,
        )
        .await
        .unwrap();
    assert_eq!(count(rebuild.database.as_ref().unwrap(), "pins"), 1);
    rebuild.discard().await.unwrap();
    source.close().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_circle_not_below_a_breaking_migration_has_nothing_to_rebuild() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    for version in [2, 3] {
        match app.open_rebuild(Audience::Circle(garden()), version, Vec::new()).await {
            Err(RebuildError::NotBelow { version: found, .. }) => assert_eq!(found, version),
            other => panic!("expected NotBelow, found {:?}", other.err()),
        }
    }
    assert!(!rebuild_folder(&store).exists());
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_folder_a_crash_left_is_replaced() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    let left = store.directory().rebuild_directory().await.unwrap();
    let file = left.area_path(FileArea::Cache).join("left");
    std::fs::write(&file, b"left").unwrap();
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    assert!(!file.exists());
    rebuild.discard().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_starts_from_naming_a_missing_table_fails_the_open_and_leaves_no_folder() {
    let store = TestStore::new();
    open_app(&store).await.close().await.unwrap();
    // Opened again with every migration applied, so no check runs.
    let ghost = vec![SyncedTable::new("ghost", RowIdentity::SharedKey)];
    let app = store.builder(tables(), migrations(ghost)).open().await.unwrap();
    match app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await {
        Err(RebuildError::Open(_)) => (),
        other => panic!("expected Open, found {:?}", other.err()),
    }
    assert!(!rebuild_folder(&store).exists());
    app.close().await.unwrap();
}

const ATTACHMENTS: &str =
    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, attachment TEXT)";
const NOTES_ALONE: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)";

fn declared_notes() -> SyncedTable {
    SyncedTable::new("notes", RowIdentity::SharedKey)
}

/// The rebuild's database has no record of older declarations, and finds the
/// kind of version 2 from `starts_from` as the device that upgraded did.
async fn a_rebuild_finds_a_declaration_change(
    initial: &'static str,
    change: &'static str,
    after: SyncedTable,
) {
    let store = TestStore::new();
    let first = Migration::addition(1, "notes", initial);
    store
        .builder(vec![declared_notes()], vec![first.clone()])
        .open()
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let migrations = vec![
        first,
        Migration::breaking(2, "change", change, OldWrites::Drop, vec![declared_notes()]),
        Migration::breaking(
            3,
            "rename",
            "ALTER TABLE notes RENAME COLUMN title TO name",
            OldWrites::Drop,
            vec![after.clone()],
        ),
    ];
    let app = store.builder(vec![after], migrations).open().await.unwrap();
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 2, Vec::new()).await.unwrap();
    rebuild.discard().await.unwrap();
    app.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_rebuild_finds_a_declaration_change;
    a_rebuild_finds_a_permission_change(NOTES_ALONE, "", declared_notes().owner_only());
    a_rebuild_finds_a_file_reference_change(
        ATTACHMENTS,
        "",
        declared_notes().file_column(FileColumn::new("attachment"))
    );
    a_rebuild_finds_a_new_file_reference_column(
        NOTES_ALONE,
        "ALTER TABLE notes ADD COLUMN attachment TEXT",
        declared_notes().file_column(FileColumn::new("attachment"))
    );
}

fn pin_ids(rebuild: &RebuildDatabase) -> Vec<String> {
    rebuild.database.as_ref().unwrap().inspect_writer(|db, _| {
        db.query("SELECT id FROM pins ORDER BY id", [], |r| r.get::<_, String>(0)).unwrap()
    })
}

/// The rebuild holds exactly one frozen lost value for each pin id in `ids`,
/// replaced by the breaking version `needed`, in that order.
async fn assert_kept_as_lost_values(rebuild: &RebuildDatabase, ids: &[&str], needed: u32) {
    let mut lost = rebuild.database.as_ref().unwrap().lost_values().await.unwrap();
    lost.sort_by_key(|value| format!("{:?}", value.key));
    assert_eq!(lost.len(), ids.len(), "{lost:#?}");
    for (value, id) in lost.iter().zip(ids) {
        assert_eq!(value.table, "pins");
        assert_eq!(value.key, coven_database_base::RowKey::from(*id));
        assert!(value.frozen);
        assert_eq!(
            value.replaced_by,
            coven_database_base::Replacement::SchemaChange { version: needed }
        );
    }
}

/// A reload into the rebuild of the version one `snapshots` and `writes` as
/// slots after them, with the store state of `source`.
pub(crate) async fn reload_into(
    rebuild: &RebuildDatabase,
    source: &StoreDatabase,
    snapshots: [&SnapshotFrames; 2],
    writes: &[coven_format::write::WriteRecord],
) -> coven_database_transactions::SnapshotReload<
    crate::SnapshotStaging,
    coven_database_transactions::DownloadedWriteStream<std::io::Cursor<Vec<u8>>>,
> {
    let scratch = rebuild.database.as_ref().unwrap();
    let inputs = snapshots.iter().map(|snapshot| snapshot.input()).collect();
    let mut reload = crate::test_support::reload(
        scratch,
        inputs,
        writes.iter().map(crate::test_support::snapshots::stream).collect(),
        std::sync::Arc::new(crate::test_utils::TestAuthorship),
    )
    .await;
    reload.state = source.store_state().await.unwrap();
    reload
}

fn pin(position: u32, audience: &Audience) -> String {
    format!("INSERT INTO pins VALUES('00000000-0000-4000-8000-00000000000{position}','{audience}','later')")
}

/// A rebuild's first open loads its store, so the rows that the migrations up
/// to the circle's version insert go: the snapshots and slots bring the
/// store's (§18.4).
#[tokio::test]
async fn a_rebuilds_first_open_takes_out_the_rows_its_migrations_insert() {
    let store = TestStore::new();
    let migrations = vec![
        Migration::addition(1, "pins", PINS),
        Migration::breaking(
            2,
            "fill",
            "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000009','store','made')",
            OldWrites::Drop,
            tables(),
        ),
        Migration::breaking(
            3,
            "index",
            "CREATE INDEX pins_title ON pins(title)",
            OldWrites::Drop,
            tables(),
        ),
    ];
    let app = store.builder(tables(), migrations).open().await.unwrap();
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 2, Vec::new()).await.unwrap();
    assert_eq!(pin_ids(&rebuild), Vec::<String>::new());
    rebuild.discard().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_rebuild_reads_the_store_only_through_its_input_slot() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    let (_source_store, source, circle, store_frames) = version_one().await;
    let first = circle.prefix.through.min(store_frames.prefix.through);
    let mut writes = Vec::new();
    for (position, audience) in
        [(2, Audience::Store), (3, Audience::Store), (4, Audience::Circle(garden()))]
    {
        let statement = pin(position, &audience);
        source
            .write(move |context| {
                context.execute_batch(&statement)?;
                Ok(())
            })
            .await
            .unwrap();
        writes.push(crate::test_support::records(&source).pop().unwrap());
    }
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &writes).await;
    // The store's input slot is the first of the three slots.
    rebuild.load::<crate::test_support::pending::Record, _>(reload, first + 1).await.unwrap();
    let ids = pin_ids(&rebuild);
    assert_eq!(
        ids,
        [
            "00000000-0000-4000-8000-000000000001",
            "00000000-0000-4000-8000-000000000002",
            "00000000-0000-4000-8000-000000000004"
        ],
        "the store's second pin comes after its input slot and isn't read"
    );
    rebuild.discard().await.unwrap();
    source.close().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn writes_above_the_rebuilds_version_are_kept_as_lost_values_not_waited_for() {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let app = open_app(&store).await;
    let (_source_store, source, circle, store_frames) = version_one_beside_app(&ids).await;
    // A device on the newest app: its writes carry schema version 3.
    let newest_store = TestStore::with_ids(&ids);
    let newest = open_app(&newest_store).await;
    newest_store.join_circle(&newest, garden());
    for (position, audience) in [(5, Audience::Store), (6, Audience::Circle(garden()))] {
        let statement = format!(
            "INSERT INTO pins VALUES('00000000-0000-4000-8000-00000000000{position}','{audience}','ahead')"
        );
        newest
            .write(move |context| {
                context.execute_batch(&statement)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    // Its migration marker comes first, as in the slots the rebuild reads.
    let writes = crate::test_support::records(&newest);
    assert!(writes.iter().all(|write| write.header.schema_version == 3));
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &writes).await;
    let through = reload.target;
    rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await.unwrap();
    assert_eq!(
        pin_ids(&rebuild),
        ["00000000-0000-4000-8000-000000000001"],
        "neither write's part applies in the rebuild"
    );
    assert_kept_as_lost_values(
        &rebuild,
        &["00000000-0000-4000-8000-000000000005", "00000000-0000-4000-8000-000000000006"],
        2,
    )
    .await;
    rebuild.discard().await.unwrap();
    for db in [newest, source, app] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn the_rebuilds_files_count_in_the_storage_figures_while_it_lives() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    let mut bytes = app.subscribe_local_bytes::<DbError>();
    let before = crate::test_support::next(&mut bytes).await.library;
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let during = crate::test_support::next(&mut bytes).await.library;
    assert!(during > before, "the rebuild's database is on disk: {during} against {before}");
    rebuild.discard().await.unwrap();
    let after = crate::test_support::next(&mut bytes).await.library;
    assert!(after < during, "its bytes go with it: {after} against {during}");
    app.close().await.unwrap();
}

/// The writes of a device on the newest app (schema version 3) that has
/// joined Garden: its migration marker, then a write into each audience.
async fn newest_writes(
    ids: &SequentialIds,
    audience_note: &'static str,
) -> (TestStore, StoreDatabase, Vec<coven_format::write::WriteRecord>) {
    let store = TestStore::with_ids(ids);
    let newest = open_app(&store).await;
    store.join_circle(&newest, garden());
    for (position, audience) in [(5, Audience::Store), (6, Audience::Circle(garden()))] {
        let statement = format!(
            "INSERT INTO pins VALUES('00000000-0000-4000-8000-00000000000{position}','{audience}','{audience_note}')"
        );
        newest
            .write(move |context| {
                context.execute_batch(&statement)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    let writes = crate::test_support::records(&newest);
    (store, newest, writes)
}

#[tokio::test]
async fn a_migration_marker_is_consumed_without_waiting() {
    let ids = SequentialIds::new();
    use coven_format::write::WriteDisposition;
    let store = TestStore::with_ids(&ids);
    let app = open_app(&store).await;
    let (_source_store, source, circle, store_frames) = version_one_beside_app(&ids).await;
    let (_newest_store, newest, writes) = newest_writes(&ids, "ahead").await;
    let marker: Vec<_> = writes
        .into_iter()
        .filter(|w| w.header.disposition == WriteDisposition::Migration)
        .collect();
    assert_eq!(marker.len(), 1, "the newest app's breaking migration queued a marker");
    assert_eq!(marker[0].header.schema_version, 3);
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &marker).await;
    let through = reload.target;
    rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await.unwrap();
    assert_eq!(pin_ids(&rebuild), ["00000000-0000-4000-8000-000000000001"]);
    assert!(
        rebuild.database.as_ref().unwrap().lost_values().await.unwrap().is_empty(),
        "the marker has no row changes, so it freezes nothing"
    );
    rebuild.discard().await.unwrap();
    for db in [newest, source, app] {
        db.close().await.unwrap();
    }
}

async fn a_write_ahead_of_its_audience_is_kept_as_a_lost_value(audience: Audience) {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let app = open_app(&store).await;
    let (_source_store, source, circle, store_frames) = version_one_beside_app(&ids).await;
    let (_newest_store, newest, writes) = newest_writes(&ids, "ahead").await;
    let ahead = writes
        .into_iter()
        .find(|w| {
            w.header.disposition != coven_format::write::WriteDisposition::Migration
                && w.parts.iter().any(|part| part.audience == audience)
        })
        .unwrap();
    let statement = pin(7, &audience);
    source
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    let after = crate::test_support::records(&source).pop().unwrap();
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &[ahead, after]).await;
    let through = reload.target;
    rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await.unwrap();
    assert_eq!(
        pin_ids(&rebuild),
        ["00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000007"],
        "{audience}: the ahead write's row is absent and the one after it applies"
    );
    let ahead_pin = match audience {
        Audience::Store => "00000000-0000-4000-8000-000000000005",
        Audience::Circle(_) => "00000000-0000-4000-8000-000000000006",
    };
    assert_kept_as_lost_values(&rebuild, &[ahead_pin], 2).await;
    rebuild.discard().await.unwrap();
    for db in [newest, source, app] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_write_ahead_of_its_audience_is_kept_as_a_lost_value;
    a_store_write_ahead_of_its_audience_is_kept_as_a_lost_value_and_the_writes_after_it_still_apply(
        Audience::Store
    );
    a_circle_write_ahead_of_its_audience_is_kept_as_a_lost_value_and_the_writes_after_it_still_apply(
        Audience::Circle(garden())
    );
}

const GIFTS: &str =
    "CREATE TABLE gifts(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, note TEXT NOT NULL)";

/// The app of version 3 that also adds a synced table, which version 1 and
/// the rebuild at it don't have.
async fn open_app_with_gifts(store: &TestStore) -> StoreDatabase {
    let both = || {
        let mut tables = tables();
        tables.push(
            SyncedTable::new("gifts", RowIdentity::IndependentUuid).audience_column("audience"),
        );
        tables
    };
    let mut migrations = migrations(tables());
    migrations[2] = Migration::addition(3, "gifts", GIFTS);
    store.builder(both(), migrations).open().await.unwrap()
}

#[tokio::test]
async fn a_write_into_a_table_the_rebuilds_version_lacks_is_kept_as_a_lost_value() {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let app = open_app_with_gifts(&store).await;
    let (_source_store, source, circle, store_frames) = version_one_beside_app(&ids).await;
    let newest_store = TestStore::with_ids(&ids);
    let newest = open_app_with_gifts(&newest_store).await;
    newest_store.join_circle(&newest, garden());
    let statement = format!(
        "INSERT INTO gifts VALUES('00000000-0000-4000-8000-000000000008','{}','scarf')",
        Audience::Circle(garden())
    );
    newest
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    let write = crate::test_support::records(&newest)
        .into_iter()
        .find(|w| w.header.disposition != coven_format::write::WriteDisposition::Migration)
        .unwrap();
    assert_eq!(write.header.schema_version, 3);
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &[write]).await;
    let through = reload.target;
    rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await.unwrap();
    assert_eq!(pin_ids(&rebuild), ["00000000-0000-4000-8000-000000000001"]);
    let lost = rebuild.database.as_ref().unwrap().lost_values().await.unwrap();
    assert_eq!(lost.len(), 1, "{lost:#?}");
    assert_eq!(lost[0].table, "gifts");
    assert_eq!(
        lost[0].key,
        coven_database_base::RowKey::from("00000000-0000-4000-8000-000000000008")
    );
    assert!(lost[0].frozen);
    assert_eq!(lost[0].replaced_by, coven_database_base::Replacement::SchemaChange { version: 2 });
    rebuild.discard().await.unwrap();
    for db in [newest, source, app] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_write_of_the_rebuilds_version_naming_a_table_no_version_had_is_refused() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    let (_source_store, source, circle, store_frames) = version_one().await;
    let statement = pin(2, &Audience::Circle(garden()));
    source
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    let mut forged = crate::test_support::records(&source).pop().unwrap();
    assert_eq!(forged.header.schema_version, 1);
    forged.parts[0].rows[0].row.table = "absent".into();
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &[forged]).await;
    let through = reload.target;
    let refused = rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await;
    assert!(
        matches!(
            refused,
            Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(
                "row names a table that does not sync"
            )))
        ),
        "{refused:?}"
    );
    rebuild.discard().await.unwrap();
    source.close().await.unwrap();
    app.close().await.unwrap();
}

const PINS_AND_DRAFTS: &str = "CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT NOT NULL); CREATE TABLE drafts(id TEXT NOT NULL PRIMARY KEY)";

/// The version of a write beside that of the rebuild it reaches.
#[derive(Clone, Copy)]
enum Written {
    AtItsVersion,
    Above,
}

/// Version 1 also makes `drafts`, which the app never declares. A write of the
/// rebuild's version that changes it stops the rebuild as it would stop the
/// device: an app that declares the table applies what this one can't. A write
/// above that version is kept as a lost value.
async fn a_rebuild_meets_a_write_of_a_table_the_app_leaves_out(written: Written) {
    let store = TestStore::new();
    let mut app_migrations = migrations(tables());
    app_migrations[0] = Migration::addition(1, "pins", PINS_AND_DRAFTS);
    let app = store.builder(tables(), app_migrations).open().await.unwrap();
    let (_source_store, source, circle, store_frames) = version_one().await;
    let statement = pin(2, &Audience::Circle(garden()));
    source
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    let mut other = crate::test_support::records(&source).pop().unwrap();
    other.parts[0].rows[0].row.table = "drafts".into();
    if let Written::Above = written {
        other.header.schema_version = 2;
    }
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &[other]).await;
    let through = reload.target;
    let loaded = rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await;
    match written {
        Written::AtItsVersion => assert!(
            matches!(&loaded, Err(DbError::UndeclaredTable { table }) if table == "drafts"),
            "{loaded:?}"
        ),
        Written::Above => {
            loaded.unwrap();
            let lost = rebuild.database.as_ref().unwrap().lost_values().await.unwrap();
            assert_eq!(lost.len(), 1, "{lost:#?}");
            assert_eq!(lost[0].table, "drafts");
        }
    }
    rebuild.discard().await.unwrap();
    source.close().await.unwrap();
    app.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_rebuild_meets_a_write_of_a_table_the_app_leaves_out;
    at_its_version_the_table_left_out_stops_it(Written::AtItsVersion);
    above_its_version_the_change_is_kept_as_lost(Written::Above);
}

/// Version 2 stops syncing `drafts`, and version 3 is breaking, so a circle at
/// version 2 is rebuilt at version 2, by a store whose migrations record the
/// stop. A write of `drafts` made at version 1 lands late: the rebuild leaves it
/// out, as a device that holds the circle does.
#[tokio::test]
async fn a_rebuild_leaves_out_a_late_write_from_before_a_stop() {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let source_store = TestStore::with_ids(&ids);
    let both = || {
        let mut both = tables();
        both.push(SyncedTable::new("drafts", RowIdentity::IndependentUuid));
        both
    };
    let history = || {
        vec![
            Migration::addition(1, "pins", PINS_AND_DRAFTS),
            Migration::breaking(2, "stop syncing", "", OldWrites::Drop, both()),
            Migration::breaking(
                3,
                "another",
                "UPDATE pins SET title=title",
                OldWrites::Drop,
                tables(),
            ),
        ]
    };
    let app = store.builder(tables(), history()).open().await.unwrap();
    let source = source_store.builder(tables(), history()[..2].to_vec()).open().await.unwrap();
    connect(&source).await;
    source_store.join_circle(&source, garden());
    let statement = pin(1, &Audience::Circle(garden()));
    source
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    source.discard_raise_capture(Audience::Store, 2).await.unwrap();
    let circle = frames(&source, Audience::Circle(garden())).await;
    let store_frames = crate::test_support::snapshots::capture(
        &source,
        crate::test_support::snapshots::id(Audience::Store),
    )
    .await;
    let statement = pin(2, &Audience::Circle(garden()));
    source
        .write(move |context| {
            context.execute_batch(&statement)?;
            Ok(())
        })
        .await
        .unwrap();
    let mut late = crate::test_support::records(&source).pop().unwrap();
    late.parts[0].rows[0].row.table = "drafts".into();
    late.header.schema_version = 1;
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 2, Vec::new()).await.unwrap();
    let reload = reload_into(&rebuild, &source, [&store_frames, &circle], &[late]).await;
    let through = reload.target;
    rebuild.load::<crate::test_support::pending::Record, _>(reload, through).await.unwrap();
    assert!(rebuild.database.as_ref().unwrap().lost_values().await.unwrap().is_empty());
    assert_eq!(pin_ids(&rebuild), ["00000000-0000-4000-8000-000000000001"]);
    rebuild.discard().await.unwrap();
    source.close().await.unwrap();
    app.close().await.unwrap();
}

/// The real store's `rebuild` row, while there is one.
fn rebuild_row(app: &StoreDatabase) -> Option<i64> {
    app.inspect_writer(|db, _| {
        db.query("SELECT bytes FROM coven_library_bytes WHERE part='rebuild'", [], |r| r.get(0))
            .unwrap()
            .pop()
    })
}

/// The real store's `coven_library_bytes` has a `rebuild` row from the
/// rebuild's opening, holding the sum of the rebuild's store's own rows,
/// and coven deletes the row when it deletes the rebuild's folder (§17.8,
/// §18.3).
#[tokio::test]
async fn the_rebuilds_store_has_a_row_while_its_folder_is_there() {
    let store = TestStore::new();
    let app = open_app(&store).await;
    assert_eq!(rebuild_row(&app), None);
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let own: i64 = rebuild.database.as_ref().unwrap().inspect_writer(|db, _| {
        db.query_row("SELECT sum(bytes) FROM coven_library_bytes", [], |r| r.get(0)).unwrap()
    });
    assert!(own > 0);
    assert_eq!(rebuild_row(&app), Some(own));
    rebuild.discard().await.unwrap();
    assert_eq!(rebuild_row(&app), None);
    assert!(!rebuild_folder(&store).exists());
    app.close().await.unwrap();
}
