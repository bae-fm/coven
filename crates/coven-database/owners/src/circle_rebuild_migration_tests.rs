use super::*;
use crate::database::circle_rebuild::tests::{garden, rebuild_folder, reload_into};
use crate::database::snapshots::tests::load_stops::{self, Report, Stop};
use crate::database::StoreDatabase;
use crate::test_support::library::Held;
use crate::test_support::migrations::connect;
use crate::test_support::snapshots::SnapshotFrames;
use crate::test_support::{MadeStores, TestStore};
use coven_database_base::{OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::snapshot::SnapshotRecord;
use coven_format::value::Value;
use coven_format::write::{RowChange, WriteDisposition, WriteHeader, WritePart, WriteRecord};
use coven_foundation::files::StoreDirAccess;
use coven_foundation::id_source::SequentialIds;
use coven_foundation::id_source::{DeviceId, KeyId};
use coven_merge::Audience;

const FILLED_V1: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT NOT NULL, note TEXT NOT NULL)";

/// Renames a pin's column and fills a new one from the store's note it names.
const FILL: &str = "ALTER TABLE pins RENAME COLUMN title TO name; ALTER TABLE pins ADD COLUMN note_title TEXT; UPDATE pins SET note_title=(SELECT title FROM notes WHERE notes.id=pins.note)";

fn filled_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}

fn filled_migrations(statement: &'static str, old_writes: OldWrites) -> Vec<Migration> {
    vec![
        Migration::addition(1, "initial", FILLED_V1),
        Migration::breaking(2, "fill", statement, old_writes, filled_tables()),
    ]
}

fn convert() -> OldWrites {
    OldWrites::Convert(std::sync::Arc::new(|row| {
        if row.table == "pins" {
            row.rename_column("title", "name");
        }
        Ok(())
    }))
}

async fn run(db: &StoreDatabase, statement: String) {
    db.write(move |context| {
        context.execute_batch(&statement)?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Count every write `db` has queued, as the next slots.
async fn count_queue(db: &StoreDatabase) {
    for record in records_of(db) {
        db.receive(record.into()).await.unwrap();
    }
}

fn records_of(db: &StoreDatabase) -> Vec<WriteRecord> {
    crate::test_support::records(db)
}

fn garden_pin(position: u32, title: &str, note: &str) -> String {
    format!(
        "INSERT INTO pins VALUES('00000000-0000-4000-8000-00000000000{position}','{}','{title}','{note}')",
        Audience::Circle(garden())
    )
}

/// The row change of `table`'s row whose `id` column is `id`, as `edits`
/// would change it, read from what `records` wrote of it.
fn edit_of(records: &[WriteRecord], table: &str, id: &str, edits: &[(&str, Value)]) -> RowChange {
    use coven_merge::Operation;
    let rows: Vec<_> = records
        .iter()
        .flat_map(|r| &r.parts)
        .flat_map(|p| &p.rows)
        .filter(|r| r.row.table == table)
        .collect();
    let key = rows
        .iter()
        .find_map(|r| match &r.change.operation {
            Operation::Insert(columns) if columns["id"].value == Value::Text(id.into()) => {
                Some(r.row.key.clone())
            }
            _ => None,
        })
        .expect("the row was inserted");
    let rows: Vec<_> = rows.into_iter().filter(|r| r.row.key == key).collect();
    let mut row = (*rows.last().unwrap()).clone();
    row.change.generation += u64::from(matches!(row.change.operation, Operation::Insert(_)));
    row.old.clear();
    let mut columns = std::collections::BTreeMap::new();
    for (name, value) in edits {
        let previous = rows
            .iter()
            .rev()
            .find_map(|r| match &r.change.operation {
                Operation::Insert(columns) | Operation::Update(columns) => columns.get(*name),
                Operation::Delete => None,
            })
            .expect("an authored column");
        let mut column = previous.clone();
        column.value = value.clone();
        columns.insert((*name).into(), column);
    }
    row.change.operation = Operation::Update(columns);
    row
}

/// A new pin as `insert`, the insert of an existing pin, made it, with its
/// own id.
fn another_pin(insert: &RowChange, id: &str, title: &str) -> RowChange {
    use coven_merge::Operation;
    let mut row = insert.clone();
    let Operation::Insert(columns) = &mut row.change.operation else {
        panic!("an insert");
    };
    columns.get_mut("id").unwrap().value = Value::Text(id.into());
    columns.get_mut("title").unwrap().value = Value::Text(title.into());
    row.row.key = coven_format::key::encode_key(&[Value::Text(id.into())]).unwrap();
    row
}

/// `change` as a write of another device made after `after`, having read
/// through `read_through`, which `db` hasn't applied: its sources are read
/// from `db`'s state.
fn written_by_another(
    db: &StoreDatabase,
    another: u64,
    change: RowChange,
    read_through: u64,
    after: &WriteHeader,
) -> WriteRecord {
    let row = db.inspect_writer_schema(|connection, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(connection, schema);
        let store =
            coven_database_domains::merge::merge_store::MergeStore::new(connection, call, &app);
        coven_database_domains::history::write_sources::authored(
            connection,
            call,
            &store,
            change.row,
            change.change,
        )
        .unwrap()
    });
    let device = DeviceId(another);
    // Newer than the migration write that comes after `after`.
    let timestamp =
        coven_merge::Timestamp::new(after.timestamp.milliseconds() + 60_000 + another, 0, device)
            .unwrap();
    WriteRecord {
        header: WriteHeader {
            position: coven_merge::WriteId { device, number: 1 },
            timestamp,
            read_through,
            schema_version: 1,
            disposition: WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            audience: row.row.audience.clone(),
            rows: vec![row],
            executions: vec![],
            dismissals: vec![],
        }],
    }
}

/// This device holding Garden and the store, which its app migrated after
/// version 1 had applied the slots `saw` tells of.
struct Holder {
    store: TestStore,
    db: StoreDatabase,
    saw: Saw,
}

/// What the device saw at version 1, through slot `applied`: the snapshots
/// it took early, the slots after them, and the writes of another device made
/// after `applied` that land next.
#[derive(Clone)]
struct Saw {
    store_snapshot: SnapshotFrames,
    circle_snapshot: SnapshotFrames,
    /// The slots after the snapshots, through `applied`.
    counted: Vec<WriteRecord>,
    /// Version 1 writes of another device that land after `applied`: an edit
    /// of a pin's old column, an edit of a column the migration leaves, and
    /// a new pin.
    late: [WriteRecord; 3],
    applied: u64,
}

/// Fill `store` at version 1, and return it open with what it saw.
async fn hold_garden(store: &TestStore) -> (StoreDatabase, Saw) {
    let db = store
        .builder(filled_tables(), vec![Migration::addition(1, "initial", FILLED_V1)])
        .open()
        .await
        .unwrap();
    connect(&db).await;
    store.join_circle(&db, garden());
    run(&db, "INSERT INTO notes VALUES('n1','alpha')".into()).await;
    run(&db, garden_pin(1, "song", "n1")).await;
    // Early snapshots, taken after the first two slots.
    let store_snapshot = crate::test_support::snapshots::frames(&db, Audience::Store).await;
    let circle_snapshot =
        crate::test_support::snapshots::frames(&db, Audience::Circle(garden())).await;
    let before = records_of(&db).len();
    run(&db, garden_pin(2, "second", "n1")).await;
    run(
        &db,
        "UPDATE pins SET title='edited' WHERE id='00000000-0000-4000-8000-000000000001'".into(),
    )
    .await;
    run(&db, "UPDATE notes SET title='alpha two' WHERE id='n1'".into()).await;
    count_queue(&db).await;
    let applied = db.applied_slot().await.unwrap();
    let all = records_of(&db);
    let counted = all[before..].to_vec();
    let last = all.last().unwrap().header.clone();
    let pin = |position: u32| format!("00000000-0000-4000-8000-00000000000{position}");
    let title = edit_of(&all, "pins", &pin(1), &[("title", Value::Text("late".into()))]);
    let note = edit_of(&all, "pins", &pin(2), &[("note", Value::Text("n2".into()))]);
    let insert = all
        .iter()
        .flat_map(|r| &r.parts)
        .flat_map(|p| &p.rows)
        .find(|r| matches!(&r.change.operation, coven_merge::Operation::Insert(c) if c["id"].value == Value::Text(pin(2))))
        .unwrap();
    let new = another_pin(insert, &pin(3), "ana's");
    let late = [
        written_by_another(&db, 10_001, title, applied, &last),
        written_by_another(&db, 10_002, note, applied, &last),
        written_by_another(&db, 10_003, new, applied, &last),
    ];
    (db, Saw { store_snapshot, circle_snapshot, counted, late, applied })
}

/// The holder opened at the newest app, which declares `host_tables`, and whose
/// migration write is the last of its queue.
async fn holder(migrations: Vec<Migration>, host_tables: &[&'static str]) -> (Holder, WriteRecord) {
    static MADE: MadeStores<1, Saw> = MadeStores::new();
    let ([store], saw) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let (db, saw) = hold_garden(store).await;
            ([db], saw)
        })
        .await;
    let db =
        store.builder(filled_tables(), migrations).host_tables(host_tables).open().await.unwrap();
    let marker = records_of(&db).pop().unwrap();
    assert_eq!(marker.header.disposition, WriteDisposition::Migration);
    assert_eq!(marker.header.read_through, saw.applied);
    (Holder { store, db, saw }, marker)
}

/// A reload of the slots `writes` after slot `after`, every audience as it
/// stands, with the store state of `holder`.
async fn read_forward(
    holder: &Holder,
    after: u64,
    writes: &[WriteRecord],
) -> coven_database_transactions::SnapshotReload<
    crate::SnapshotStaging,
    coven_database_transactions::DownloadedWriteStream<std::io::Cursor<Vec<u8>>>,
> {
    let state = holder.db.store_state().await.unwrap();
    let slots = writes
        .iter()
        .enumerate()
        .map(|(index, write)| {
            let slot = coven_merge::slot(after + index as u64 + 1);
            let device = write.header.position.device;
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot,
                header: coven_format::sequence::SlotHeader {
                    device,
                    claim: write.header.position.number,
                    author: state
                        .devices
                        .get(&device)
                        .map_or(crate::test_support::member(1), |d| d.member),
                    after: slot.get() - 1,
                },
                content: coven_database_transactions::SlotContent::Writes {
                    size: 1,
                    writes: vec![crate::test_support::snapshots::stream(write)],
                },
            }
        })
        .collect();
    coven_database_transactions::SnapshotReload {
        snapshots: vec![
            coven_database_transactions::SnapshotSource::Current(Audience::Store),
            coven_database_transactions::SnapshotSource::Current(Audience::Circle(garden())),
        ],
        slots,
        target: after + writes.len() as u64,
        reads: state.readable_circles(&crate::test_support::member(1)),
        not_left: state.readable_circles(&crate::test_support::member(1)),
        state,
        roles: Vec::new(),
        cutoffs: vec![],
        provider_access: Vec::new(),
        boundaries: vec![],
        operation: None,
        rebuilds: Vec::new(),
        member: crate::test_support::member(1),
        authorship: std::sync::Arc::new(crate::test_utils::TestAuthorship),
    }
}

/// A rebuild loaded with what `holder` held through its applied slot.
async fn rebuild_through_applied(app: &StoreDatabase, holder: &Holder) -> RebuildDatabase {
    let rebuild = app.open_rebuild(Audience::Circle(garden()), 1, Vec::new()).await.unwrap();
    let reload = reload_into(
        &rebuild,
        &holder.db,
        [&holder.saw.store_snapshot, &holder.saw.circle_snapshot],
        &holder.saw.counted,
    )
    .await;
    assert_eq!(reload.target, holder.saw.applied);
    rebuild
        .load::<crate::test_support::pending::Record, _>(reload, holder.saw.applied)
        .await
        .unwrap();
    rebuild
}

/// The audience's counted state as a snapshot, whether or not a raise waits.
async fn counted_frames(db: &StoreDatabase, audience: Audience) -> SnapshotFrames {
    let frames = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let metadata = std::sync::Arc::new(std::sync::Mutex::new(None));
    let output = frames.clone();
    let start = metadata.clone();
    let id = coven_format::admin::SnapshotFileId {
        audience,
        device: db.local_device().unwrap(),
        number: 1,
    };
    db.write_counted_snapshot(
        id,
        KeyId(uuid::Uuid::from_u128(7)),
        crate::test_utils::TestAuthorship::key().derive().authorship_hasher(),
        move |header| {
            *start.lock().unwrap() = Some(crate::test_support::snapshots::prefix(header));
            Ok(())
        },
        move |frame| {
            output.lock().unwrap().push(frame);
            Ok::<_, std::convert::Infallible>(())
        },
    )
    .await
    .unwrap();
    SnapshotFrames {
        prefix: std::sync::Arc::try_unwrap(metadata).unwrap().into_inner().unwrap().unwrap(),
        frames: std::sync::Arc::try_unwrap(frames).unwrap().into_inner().unwrap(),
    }
}

/// What a body holds of an audience's rows: each record but the signatures
/// and the store's slot copies, which depend on who wrote the body.
fn body_of(snapshot: &SnapshotFrames) -> (u64, Vec<String>) {
    let (header, records) = crate::test_support::snapshots::decode(snapshot);
    let mut kept: Vec<String> = records
        .iter()
        .filter(|record| {
            matches!(
                record,
                SnapshotRecord::Write(_)
                    | SnapshotRecord::Column(_)
                    | SnapshotRecord::Listed(_)
                    | SnapshotRecord::Merge(_)
                    | SnapshotRecord::Loss(_)
                    | SnapshotRecord::PastChange(_)
                    | SnapshotRecord::Creation(_)
            )
        })
        .map(|record| format!("{record:?}"))
        .collect();
    kept.sort();
    (header.through, kept)
}

async fn a_rebuilt_circle_is_the_circle_of_a_device_that_held_it_and_migrated(
    old_writes: OldWrites,
    drops: bool,
) {
    let (holder, marker) = holder(filled_migrations(FILL, old_writes.clone()), &[]).await;
    // The slots after the holder's: late writes of version 1 around its
    // marker.
    let [first, second, third] = holder.saw.late.clone();
    let next = [first, second, marker.clone(), third];
    for write in &next {
        holder.db.receive(write.clone().into()).await.unwrap();
    }
    // The rebuilder: this device's id, at the newest app, with no Garden.
    let store = TestStore::with_ids(&SequentialIds::new());
    assert_eq!(store.device(), holder.store.device());
    let app =
        store.builder(filled_tables(), filled_migrations(FILL, old_writes)).open().await.unwrap();
    let mut rebuild = rebuild_through_applied(&app, &holder).await;
    rebuild.migrate(marker.header.clone(), 2).await.unwrap();
    let forward = read_forward(&holder, holder.saw.applied, &next).await;
    let target = forward.target;
    rebuild.load::<crate::test_support::pending::Record, _>(forward, target).await.unwrap();
    let scratch = rebuild.database.as_ref().unwrap();
    for audience in [Audience::Circle(garden()), Audience::Store] {
        let rebuilt = body_of(&counted_frames(scratch, audience.clone()).await);
        let held = body_of(&counted_frames(&holder.db, audience.clone()).await);
        assert_eq!(rebuilt.0, held.0, "{audience}: covered slot");
        assert_eq!(rebuilt.1, held.1, "{audience}: records");
    }
    let pins = crate::test_support::contents(scratch)["pins"].clone();
    assert_eq!(pins, crate::test_support::contents(&holder.db)["pins"]);
    assert!(format!("{pins:?}").contains("alpha two"), "the fill read the store's note: {pins:?}");
    let held = body_of(&counted_frames(&holder.db, Audience::Circle(garden())).await).1;
    assert_eq!(
        held.iter().any(|record| record.starts_with("Loss")),
        drops,
        "late writes are kept as lost values when the migration drops them"
    );
    assert!(
        !rebuild.scratch.audience_database_path().exists(),
        "the per-audience check's database is gone"
    );
    rebuild.discard().await.unwrap();
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

/// The migration drops the late writes of the old version.
#[tokio::test]
async fn a_rebuilt_circle_is_the_circle_of_a_device_that_held_it_and_dropped_old_writes() {
    a_rebuilt_circle_is_the_circle_of_a_device_that_held_it_and_migrated(OldWrites::Drop, true)
        .await;
}

/// The migration converts the late writes of the old version.
#[tokio::test]
async fn a_rebuilt_circle_is_the_circle_of_a_device_that_held_it_and_converted_old_writes() {
    a_rebuilt_circle_is_the_circle_of_a_device_that_held_it_and_migrated(convert(), false).await;
}

fn open_error(error: RebuildError) -> coven_database_base::DbError {
    match error {
        RebuildError::Open(error) => crate::test_support::database_error(error),
        other => panic!("expected an open error, found {other:?}"),
    }
}

/// The app of the rebuilding device: its newest version, with no Garden.
async fn rebuilding_app(
    holder: &Holder,
    statement: &'static str,
    old_writes: OldWrites,
) -> (TestStore, StoreDatabase) {
    rebuilding_app_with(holder, filled_migrations(statement, old_writes), &[]).await
}

async fn rebuilding_app_with(
    holder: &Holder,
    migrations: Vec<Migration>,
    host_tables: &[&'static str],
) -> (TestStore, StoreDatabase) {
    let store = TestStore::with_ids(&SequentialIds::new());
    assert_eq!(store.device(), holder.store.device());
    // Its store loads from storage next, so it queues no migration write of
    // its own beside the holder's.
    let app = store
        .builder(filled_tables(), migrations)
        .host_tables(host_tables)
        .loading_store()
        .open()
        .await
        .unwrap();
    (store, app)
}

#[tokio::test]
async fn a_header_the_rebuilds_store_cannot_make_is_refused_before_any_statement() {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let (store, app) = rebuilding_app(&holder, FILL, OldWrites::Drop).await;
    let good = marker.header.clone();
    let device = good.position.device;
    let other = DeviceId(good.position.device.0 + 1);
    let cases = [
        (
            WriteHeader { disposition: WriteDisposition::Apply, ..good.clone() },
            "it is not a migration write",
        ),
        (
            WriteHeader { schema_version: 1, ..good.clone() },
            "it is not at a version the run reaches after its newest breaking migration",
        ),
        (
            WriteHeader { schema_version: 3, ..good.clone() },
            "it is not at a version the run reaches after its newest breaking migration",
        ),
        (
            WriteHeader {
                position: coven_merge::WriteId { device: other, number: good.position.number },
                timestamp: coven_merge::Timestamp::new(good.timestamp.milliseconds(), 0, other)
                    .unwrap(),
                ..good.clone()
            },
            "it is another device's write",
        ),
        (
            WriteHeader { position: coven_merge::WriteId { device, number: 1 }, ..good.clone() },
            "it is not newer than this device's writes in the store",
        ),
        (
            WriteHeader { read_through: good.read_through + 1, ..good.clone() },
            "it had read slots that the store has not applied",
        ),
    ];
    for (header, reason) in cases {
        let mut rebuild = rebuild_through_applied(&app, &holder).await;
        let error = rebuild.migrate(header, 2).await.unwrap_err();
        match open_error(error) {
            coven_database_base::DbError::RebuildHeader { reason: found } => {
                assert_eq!(found, reason)
            }
            other => panic!("{reason}: found {other:?}"),
        }
        assert!(!rebuild_folder(&store).exists(), "{reason}: the failed rebuild left its folder");
    }
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_migration_that_answers_differently_per_audience_fails_the_rebuild_and_leaves_no_folder()
{
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let random = "ALTER TABLE pins RENAME COLUMN title TO name; ALTER TABLE pins ADD COLUMN note_title TEXT; UPDATE pins SET note_title=CAST(random() AS TEXT)";
    let (store, app) = rebuilding_app(&holder, random, OldWrites::Drop).await;
    let mut rebuild = rebuild_through_applied(&app, &holder).await;
    match open_error(rebuild.migrate(marker.header, 2).await.unwrap_err()) {
        coven_database_base::DbError::MigrationReadsAcross { table, .. } => {
            assert_eq!(table, "pins")
        }
        other => panic!("found {other:?}"),
    }
    assert!(!rebuild_folder(&store).exists());
    rebuild.discard().await.unwrap();
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

/// A rebuild of Garden for `holder`, as far as the circle at the slots the
/// holder applied: migrated under `marker`'s header and read on through `next`.
async fn rebuilt_to_the_end(
    app: &StoreDatabase,
    holder: &Holder,
    marker: &WriteRecord,
    next: &[WriteRecord],
) -> RebuildDatabase {
    let mut rebuild = rebuild_through_applied(app, holder).await;
    rebuild.migrate(marker.header.clone(), 2).await.unwrap();
    let forward = read_forward(holder, holder.saw.applied, next).await;
    let target = forward.target;
    rebuild.load::<crate::test_support::pending::Record, _>(forward, target).await.unwrap();
    rebuild
}

fn circle_snapshot_id(holder: &Holder) -> coven_format::admin::SnapshotFileId {
    coven_format::admin::SnapshotFileId {
        audience: Audience::Circle(garden()),
        device: holder.store.device(),
        number: 1,
    }
}

/// Install into `app` the circle staged as `circle`, beside the holder's
/// store as `store`, which ends the wait that `marker` began. The holder
/// applied `next` after its snapshots.
async fn install(
    app: &StoreDatabase,
    holder: &Holder,
    marker: &WriteRecord,
    next: &[WriteRecord],
    store: (coven_format::admin::SnapshotFileId, crate::SnapshotStaging),
    circle: crate::SnapshotStaging,
) {
    let state = holder.db.store_state().await.unwrap();
    app.install_rebuilt::<crate::test_support::pending::Record, std::io::Empty>(
        coven_database_transactions::SnapshotReload {
            snapshots: vec![
                coven_database_transactions::SnapshotSource::file(store.0, store.1),
                coven_database_transactions::SnapshotSource::file(
                    circle_snapshot_id(holder),
                    circle,
                ),
            ],
            slots: vec![],
            target: holder.saw.applied + next.len() as u64,
            reads: state.readable_circles(&crate::test_support::member(1)),
            not_left: state.readable_circles(&crate::test_support::member(1)),
            state,
            roles: Vec::new(),
            cutoffs: vec![],
            provider_access: Vec::new(),
            boundaries: vec![],
            operation: None,
            rebuilds: Vec::new(),
            member: crate::test_support::member(1),
            authorship: std::sync::Arc::new(crate::test_utils::TestAuthorship),
        },
        Audience::Circle(garden()),
        marker.header.position,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn an_exported_circle_loads_as_the_circle_of_the_holder_and_the_rebuild_is_gone() {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let [first, second, third] = holder.saw.late.clone();
    let next = [first, second, marker.clone(), third];
    for write in &next {
        holder.db.receive(write.clone().into()).await.unwrap();
    }
    let (store, app) = rebuilding_app(&holder, FILL, OldWrites::Drop).await;
    let rebuild = rebuilt_to_the_end(&app, &holder, &marker, &next).await;
    let load = app.begin_load().await.unwrap();
    let (staging, _) = rebuild
        .export(
            circle_snapshot_id(&holder),
            KeyId(uuid::Uuid::from_u128(7)),
            crate::test_utils::TestAuthorship::key().derive().authorship_hasher(),
            &load,
        )
        .await
        .unwrap();
    assert!(!rebuild_folder(&store).exists(), "exporting removes the rebuild");
    // The store's rows beside it, from the holder's own snapshot.
    let store_frames = counted_frames(&holder.db, Audience::Store).await;
    let (store_id, store_prefix, store_input) = store_frames.input();
    let store_staging =
        crate::test_utils::stage_plaintext(&load, store_id.clone(), store_prefix, store_input)
            .await
            .unwrap();
    install(&app, &holder, &marker, &next, (store_id, store_staging), staging).await;
    let garden_audience = Audience::Circle(garden());
    assert_eq!(
        body_of(&counted_frames(&app, garden_audience.clone()).await),
        body_of(&counted_frames(&holder.db, garden_audience).await),
    );
    assert_eq!(app.staged_snapshot_records().await.unwrap(), 0);
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

/// The stops of the install of a rebuilt circle.
const INSTALL_STOPS: [Stop; 8] = [
    Stop::MidStaging,
    Stop::Staged,
    Stop::At("indexes dropped from _coven_rows"),
    Stop::At("inserted pins"),
    Stop::At("indexes made on _coven_rows"),
    Stop::BeforeCommit,
    Stop::BetweenCommits,
    Stop::Loaded,
];

/// Rebuild Garden for `app`, which waits for that, and install it. With
/// `stop`, end the process where it says, after reporting what `app` holds
/// before the install and the pins that the install leaves.
async fn install_garden(app: &StoreDatabase, stop: Option<(&Report, Stop)>) -> String {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let [first, second, third] = holder.saw.late.clone();
    let next = [first, second, marker.clone(), third];
    for write in &next {
        holder.db.receive(write.clone().into()).await.unwrap();
    }
    let rebuild = rebuilt_to_the_end(app, &holder, &marker, &next).await;
    let load = app.begin_load().await.unwrap();
    let (staging, _) = rebuild
        .export(
            circle_snapshot_id(&holder),
            KeyId(uuid::Uuid::from_u128(7)),
            crate::test_utils::TestAuthorship::key().derive().authorship_hasher(),
            &load,
        )
        .await
        .unwrap();
    let (store_id, store_prefix, store_input) =
        counted_frames(&holder.db, Audience::Store).await.input();
    let body = store_input.into_inner();
    let mut store_staging = load.stage_snapshot(store_id.clone(), store_prefix).await.unwrap();
    let (first, rest) = body.split_at(body.len() / 2);
    store_staging.stage(first.to_vec()).await.unwrap();
    if let Some((report, stop)) = stop {
        report.at(stop, Stop::MidStaging);
    }
    store_staging.stage(rest.to_vec()).await.unwrap();
    store_staging.finish().await.unwrap();
    let pins = format!("{:?}", crate::test_support::contents(&holder.db)["pins"]);
    if let Some((report, stop)) = stop {
        report.write("before", format!("{:?}", Held::of(app)));
        report.write("pins", &pins);
        report.at(stop, Stop::Staged);
        report.stop_in(app, stop);
    }
    install(app, &holder, &marker, &next, (store_id, store_staging), staging).await;
    if let Some((report, stop)) = stop {
        report.at(stop, Stop::Loaded);
    }
    holder.db.close().await.unwrap();
    pins
}

/// The rebuilding app's store at `directory`.
async fn waiting_app(directory: coven_foundation::files::StoreDir) -> StoreDatabase {
    crate::DatabaseBuilder::new(directory, crate::test_utils::BUILD)
        .synced_tables(filled_tables())
        .migrations(filled_migrations(FILL, OldWrites::Drop))
        .loading_store()
        .open()
        .await
        .unwrap()
}

/// Have `app` wait for the rebuild of Garden.
fn wait_for_garden(app: &StoreDatabase) {
    app.inspect_writer(|writer, call| {
        writer.transaction(|writer| {
            coven_database_base::reload_gate::require_rebuild::<crate::test_support::pending::Record>(
                writer,
                call,
                &Audience::Circle(garden()),
                None,
            )
        })
    })
    .unwrap();
}

async fn waits_for_garden(app: &StoreDatabase) -> bool {
    app.rebuilds_waiting().await.unwrap().contains_key(&Audience::Circle(garden()))
}

/// The child process: the install into a store of its own, which its parent
/// reads once it ended.
#[tokio::test]
async fn install_child() {
    let Some((report, what)) = Report::of_child() else {
        return;
    };
    let stop = INSTALL_STOPS[what.parse::<usize>().unwrap()];
    let store = TestStore::with_ids(&SequentialIds::new());
    report.write("database", store.database_path().to_str().unwrap());
    let app = waiting_app(store.directory()).await;
    wait_for_garden(&app);
    install_garden(&app, Some((&report, stop))).await;
}

/// The install of a rebuilt circle loads its snapshot and ends its wait in one
/// commit: a process that stops in it leaves the store as it was, waiting, or
/// with the whole circle and no wait.
async fn an_install_that_a_process_stops_in_leaves_the_store_whole(at: usize) {
    let shared = tempfile::tempdir().unwrap();
    let report = Report::run_child(
        shared.path(),
        "database::circle_rebuild::migration::tests::install_child",
        &at.to_string(),
    );
    let database = std::path::PathBuf::from(report.read("database"));
    let stop = INSTALL_STOPS[at];
    let app = waiting_app(load_stops::directory_at(&database)).await;
    assert_eq!(app.staged_snapshot_records().await.unwrap(), 0);
    if stop.landed() {
        assert!(!waits_for_garden(&app).await, "{stop:?}");
        let pins = format!("{:?}", crate::test_support::contents(&app)["pins"]);
        assert_eq!(pins, report.read("pins"), "{stop:?}");
    } else {
        assert!(waits_for_garden(&app).await, "{stop:?}");
        // A stop in staging comes before the child reports what it held.
        if stop != Stop::MidStaging {
            assert_eq!(format!("{:?}", Held::of(&app)), report.read("before"), "{stop:?}");
        } else {
            assert!(crate::test_support::contents(&app)["pins"].is_empty());
        }
        // The next rebuild installs the circle.
        let pins = install_garden(&app, None).await;
        assert!(!waits_for_garden(&app).await);
        assert_eq!(format!("{:?}", crate::test_support::contents(&app)["pins"]), pins);
    }
    app.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_install_that_a_process_stops_in_leaves_the_store_whole;
    an_install_stopped_in_staging(0);
    an_install_stopped_before_it_installs(1);
    an_install_stopped_without_its_indexes(2);
    an_install_stopped_in_its_app_rows(3);
    an_install_stopped_with_its_indexes_back(4);
    an_install_stopped_before_its_commit(5);
    an_install_stopped_between_its_commits(6);
    an_install_stopped_once_it_returned(7);
}

#[tokio::test]
async fn a_failed_export_leaves_no_folder_and_no_staged_records() {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let [first, second, third] = holder.saw.late.clone();
    let next = [first, second, marker.clone(), third];
    for write in &next {
        holder.db.receive(write.clone().into()).await.unwrap();
    }
    let (store, app) = rebuilding_app(&holder, FILL, OldWrites::Drop).await;
    let rebuild = rebuilt_to_the_end(&app, &holder, &marker, &next).await;
    app.damage_staged_finishes(crate::StagedDamage::Writes, 1).await.unwrap();
    let load = app.begin_load().await.unwrap();
    let error = rebuild
        .export(
            circle_snapshot_id(&holder),
            KeyId(uuid::Uuid::from_u128(7)),
            crate::test_utils::TestAuthorship::key().derive().authorship_hasher(),
            &load,
        )
        .await
        .err()
        .expect("the staged body is refused");
    assert!(matches!(error, RebuildError::Database(_)), "{error:?}");
    assert!(!rebuild_folder(&store).exists());
    assert_eq!(app.staged_snapshot_records().await.unwrap(), 0);
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

/// A staging that fails while the rebuild's store still writes frames stops
/// that writer, and the export fails with the staging's own failure.
#[tokio::test]
async fn an_export_whose_staging_finds_the_disk_full_ends_with_the_full_disk() {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    let [first, second, third] = holder.saw.late.clone();
    let next = [first, second, marker.clone(), third];
    for write in &next {
        holder.db.receive(write.clone().into()).await.unwrap();
    }
    let (store, app) = rebuilding_app(&holder, FILL, OldWrites::Drop).await;
    let rebuild = rebuilt_to_the_end(&app, &holder, &marker, &next).await;
    // A library with rows, and no room for the staging's temporary tables.
    run(&app, "INSERT INTO notes VALUES('n1','alpha')".into()).await;
    app.inspect_connections(|connection| {
        let file: String = connection
            .query_row("SELECT file FROM pragma_database_list WHERE name='main'", [], |r| r.get(0))
            .unwrap();
        if file.ends_with("inputs.db") {
            connection.batch("PRAGMA temp.max_page_count=1").unwrap();
        }
    });
    let load = app.begin_load().await.unwrap();
    let export = rebuild.export(
        circle_snapshot_id(&holder),
        KeyId(uuid::Uuid::from_u128(7)),
        crate::test_utils::TestAuthorship::key().derive().authorship_hasher(),
        &load,
    );
    let error = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, export)
        .await
        .expect("the export ends")
        .err()
        .expect("nothing has room to stage");
    assert!(error.database_error().is_some_and(|error| error.is_disk_full()), "{error:?}");
    assert!(!rebuild_folder(&store).exists());
    assert_eq!(app.staged_snapshot_records().await.unwrap(), 0);
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

#[tokio::test]
async fn a_marker_queued_before_a_later_addition_serves_the_rebuild() {
    let (holder, marker) = holder(filled_migrations(FILL, OldWrites::Drop), &[]).await;
    assert_eq!(marker.header.schema_version, 2);
    let mut migrations = filled_migrations(FILL, OldWrites::Drop);
    migrations.push(Migration::addition(
        3,
        "extra",
        "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY)",
    ));
    let (_store, app) = rebuilding_app_with(&holder, migrations, &[]).await;
    let mut rebuild = rebuild_through_applied(&app, &holder).await;
    rebuild.migrate(marker.header, 2).await.unwrap();
    let scratch = rebuild.database.as_ref().unwrap();
    assert_eq!(scratch.schema_version().await.unwrap(), 3, "the run reaches the app's version");
    rebuild.discard().await.unwrap();
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

/// The app's host table of what each of its players plays now, by the row it
/// plays.
const PLAYING: &str =
    "CREATE TABLE now_playing(player TEXT NOT NULL PRIMARY KEY, note TEXT NOT NULL)";

/// The rebuild runs the app's newest migration, the last of `after_initial`,
/// with the app's host table declared and empty, as the holder's open ran it: a
/// row the app put in that table stays out.
async fn a_rebuild_runs_the_newest_migration_with_the_apps_host_table(
    after_initial: Vec<Migration>,
) {
    let mut migrations = vec![Migration::addition(1, "initial", FILLED_V1)];
    migrations.extend(after_initial);
    let (holder, marker) = holder(migrations.clone(), &[PLAYING]).await;
    let (_store, app) = rebuilding_app_with(&holder, migrations, &[PLAYING]).await;
    app.change_host_tables(|rows| {
        let text = |value: &str| sqlive::rusqlite::types::Value::Text(value.into());
        rows.put("now_playing", vec![text("main"), text("n1")])
    })
    .await
    .unwrap();
    let mut rebuild = rebuild_through_applied(&app, &holder).await;
    let newest = marker.header.schema_version;
    rebuild.migrate(marker.header, newest).await.unwrap();
    let scratch = rebuild.database.as_ref().unwrap();
    assert_eq!(
        crate::test_support::contents(scratch)["pins"],
        crate::test_support::contents(&holder.db)["pins"]
    );
    rebuild.discard().await.unwrap();
    holder.db.close().await.unwrap();
    app.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_rebuild_runs_the_newest_migration_with_the_apps_host_table;
    a_rebuilds_newest_migration_reads_the_apps_host_table_empty(vec![Migration::breaking(
        2,
        "count",
        "ALTER TABLE pins RENAME COLUMN title TO name; ALTER TABLE pins ADD COLUMN playing INTEGER; UPDATE pins SET playing=(SELECT count(*) FROM now_playing)",
        OldWrites::Drop,
        filled_tables(),
    )]);
    a_rebuilds_newest_migration_drops_a_column_beside_a_view_of_the_apps_host_table(vec![
        Migration::addition(
            2,
            "view",
            "CREATE VIEW playing_pins AS SELECT pins.title, now_playing.player FROM pins JOIN now_playing ON now_playing.note=pins.id",
        ),
        Migration::breaking(
            3,
            "drop",
            "ALTER TABLE pins DROP COLUMN note",
            OldWrites::Drop,
            filled_tables(),
        ),
    ]);
}
