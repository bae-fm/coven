//! Who authored each change, and how a snapshot's authorship evidence is checked.
use coven_database::test_support::lean::{insert, SCHEMA};
use coven_database::test_support::snapshots::{
    decode, frames, frames_for, id, load_one, load_raised, stream, SnapshotFrames,
};
use coven_database::test_support::TestStore;
use coven_database::test_utils::TestAuthorship;
use coven_database::StoreDatabase;
use coven_database_base::{types, DbError, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::admin::SnapshotId;
use coven_format::authorship::{CellKind, Evidence, Leaf, Multiproof, WriteEvidence};
use coven_format::merge_fields;
use coven_format::snapshot::{SnapshotEncoder, SnapshotRecord};
use coven_format::value::Value;
use coven_format::write::{RowChange, WriteRecord};
use coven_format::write_sources::{CellSource, ChangeId, WriteSources};
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::{Audience, RowId};
use coven_merge::{Change, Operation};
use std::collections::BTreeMap;
use std::io::Cursor;

fn owned() -> Vec<SyncedTable> {
    vec![SyncedTable::new("rows", RowIdentity::SharedKey).owner_only()]
}

fn row() -> RowId {
    coven_database::test_support::store_row("rows", "0")
}

/// Device 101 replaces column `a` of device 100's row, having read it.
fn overwrite() -> WriteRecord {
    let created = insert(0, 0);
    let mut write = insert(1, 0);
    write.header.read_through = 1;
    let creation = ChangeId { write: created.header.position, row: row() };
    let Operation::Insert(columns) = &created.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    let mut value = columns["a"].clone();
    value.value = Value::Text("replaced".into());
    write.parts[0].rows[0] = RowChange {
        row: row(),
        change: Change {
            generation: 1,
            operation: Operation::Update(BTreeMap::from([("a".into(), value)])),
        },
        old: BTreeMap::new(),
        sources: WriteSources {
            generation: Some(creation.clone()),
            setters: BTreeMap::from([(
                "a".into(),
                CellSource { change: creation, column: "a".into() },
            )]),
        },
        creator: None,
        execution: Default::default(),
    };
    write
}

/// A database holding device 100's owned row, as streamed writes left it.
async fn source(store: &TestStore, writes: &[WriteRecord]) -> StoreDatabase {
    let db = store.schema(owned(), SCHEMA).await.unwrap();
    // Devices 100 and 101 are one member's, who may edit the row (§9.6).
    for write in writes {
        TestStore::register(&db, write.header.position.device, 1);
    }
    for write in writes {
        db.receive_stream(stream(write), || Ok(())).await.unwrap();
    }
    db
}

/// The snapshot of a store holding device 100's row and device 101's
/// replacement of its column `a`.
async fn replaced_cell() -> SnapshotFrames {
    static TAKEN: tokio::sync::OnceCell<SnapshotFrames> = tokio::sync::OnceCell::const_new();
    TAKEN
        .get_or_init(|| async {
            let store = TestStore::new();
            let db = source(&store, &[insert(0, 0), overwrite()]).await;
            let snapshot = frames(&db, Audience::Store).await;
            db.close().await.unwrap();
            snapshot
        })
        .await
        .clone()
}

fn evidence(snapshot: &SnapshotFrames) -> Vec<WriteEvidence> {
    decode(snapshot)
        .1
        .into_iter()
        .filter_map(|record| match record {
            SnapshotRecord::Evidence(Evidence::Write(evidence)) => Some(evidence),
            _ => None,
        })
        .collect()
}

/// Re-encode a snapshot after changing its evidence or creation records.
fn edited(snapshot: &SnapshotFrames, edit: impl FnOnce(&mut Vec<SnapshotRecord>)) -> Vec<u8> {
    let (mut header, mut records) = decode(snapshot);
    edit(&mut records);
    header.counts[coven_format::snapshot::section::EVIDENCE] =
        records.iter().filter(|record| matches!(record, SnapshotRecord::Evidence(_))).count()
            as u64;
    let (mut encoder, mut bytes) = SnapshotEncoder::start(header).unwrap();
    for record in records {
        bytes.extend(encoder.record(record).unwrap());
    }
    bytes.extend(encoder.finish().unwrap());
    bytes
}

async fn load(snapshot: &SnapshotFrames, bytes: Vec<u8>) -> Result<(), DbError> {
    let store = TestStore::new();
    let target = store.schema(owned(), SCHEMA).await.unwrap();
    let result =
        load_one(&target, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(bytes)).await;
    target.close().await.unwrap();
    result
}

fn refused(result: Result<(), DbError>) -> &'static str {
    match result {
        Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(reason))) => reason,
        other => panic!("expected an inconsistent snapshot, got {other:?}"),
    }
}

#[tokio::test]
async fn prepared_authorship_is_not_decoded_during_installation() {
    let snapshot = replaced_cell().await;
    assert!(!evidence(&snapshot).is_empty());
    let counter = coven_foundation::test_work::Counter::new();
    counter.run(load(&snapshot, snapshot.concat())).await.unwrap();
    let counts = counter.take();
    assert!(counts.snapshot_decodes > 0);
    assert_eq!(
        counts.snapshot_decodes_with_writer, 0,
        "snapshot evidence decoded while the application writer was held"
    );
}

/// A device keeps evidence for its own member's writes as for another's:
/// device 100 is this device's member's and device 101 is not, and each
/// leaves header evidence and leaf hashes. The snapshot this device writes
/// carries both, so a device that loads it, which may be another member's,
/// can write the next (D7.5).
#[tokio::test]
async fn a_write_by_this_devices_member_keeps_its_evidence() {
    let store = TestStore::new();
    let db = store.schema(owned(), SCHEMA).await.unwrap();
    let register = |db: &StoreDatabase| {
        TestStore::register(db, store.device(), 1);
        TestStore::register(db, DeviceId(100), 1);
        TestStore::register(db, DeviceId(101), 2);
    };
    register(&db);
    let (own, other) = (insert(0, 0), insert(1, 1));
    for write in [&own, &other] {
        db.receive_stream(stream(write), || Ok(())).await.unwrap();
    }
    let kept = |table: &str, write: &WriteRecord| {
        db.inspect_writer(|sql, _| {
            sql.query_row(
                &format!("SELECT count(*) FROM {table} WHERE write_id=?1"),
                [merge_fields::encode_write_id(&write.header.position).unwrap()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
        })
    };
    for table in ["_coven_write_evidence", "_coven_part_leaves"] {
        assert_eq!(kept(table, &own), 1, "{table}");
        assert_eq!(kept(table, &other), 1, "{table}");
    }
    let snapshot_id = SnapshotId { device: store.device(), number: 1, audience: Audience::Store };
    let snapshot = frames_for(&db, snapshot_id.clone()).await;
    let carried: Vec<_> = evidence(&snapshot).iter().map(|evidence| evidence.write).collect();
    assert_eq!(carried, [own.header.position, other.header.position]);
    let target_store = TestStore::new();
    let target = target_store.schema(owned(), SCHEMA).await.unwrap();
    register(&target);
    let (_, prefix, input) = snapshot.input();
    load_one(&target, snapshot_id, prefix, input).await.unwrap();
    let again = frames(&target, Audience::Store).await;
    assert_eq!(evidence(&again), evidence(&snapshot));
    for db in [db, target] {
        db.close().await.unwrap();
    }
}

/// Openings larger than one record's proof may be are carried in several
/// records of the write, which a loader reads together and carries on (D7.5).
#[tokio::test]
async fn a_large_opening_is_carried_in_several_records() {
    let mut created = insert(0, 0);
    let Operation::Insert(columns) = &mut created.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    for column in ["a", "b"] {
        columns.get_mut(column).unwrap().value = Value::Text("x".repeat(3 * 1024 * 1024));
    }
    let store = TestStore::new();
    let db = source(&store, &[created.clone()]).await;
    let snapshot = frames(&db, Audience::Store).await;
    let carried = evidence(&snapshot);
    assert_eq!(carried.len(), 2);
    assert!(carried.iter().all(|record| record.write == created.header.position));
    let target_store = TestStore::new();
    let target = target_store.schema(owned(), SCHEMA).await.unwrap();
    let (expected, prefix, input) = snapshot.input();
    load_one(&target, expected, prefix, input).await.unwrap();
    let again = frames(&target, Audience::Store).await;
    assert_eq!(evidence(&again), carried);
    // Once `a` is replaced, the creating write's proof opens other leaves and
    // splits elsewhere. Loading it replaces the records the first load kept.
    let later_store = TestStore::new();
    let later = source(&later_store, &[created.clone(), overwrite()]).await;
    let replaced = frames(&later, Audience::Store).await;
    TestStore::register(&target, overwrite().header.position.device, 1);
    let (expected, prefix, input) = replaced.input();
    load_one(&target, expected, prefix, input).await.unwrap();
    let rewritten = frames(&target, Audience::Store).await;
    // Each test store seals a write's header anew, so compare the proofs.
    let proofs = |frames: &SnapshotFrames| {
        evidence(frames).into_iter().map(|e| (e.write, e.proof)).collect::<Vec<_>>()
    };
    assert_eq!(proofs(&rewritten), proofs(&replaced));
    later.close().await.unwrap();
    let partial = edited(&snapshot, |records| {
        let at = records
            .iter()
            .position(|record| matches!(record, SnapshotRecord::Evidence(_)))
            .unwrap();
        records.remove(at);
    });
    assert_eq!(
        refused(load(&snapshot, partial).await),
        "snapshot claims an owned row's authorship without evidence of it"
    );
    // A smaller tree rebuilds the same root from the first record, whose
    // hidden right half then stands for fewer leaves than it claims. Read
    // beside the second record, its positions would be another tree's.
    let resized = edited(&snapshot, |records| {
        let first = records
            .iter_mut()
            .find_map(|record| match record {
                SnapshotRecord::Evidence(Evidence::Write(evidence)) => Some(evidence),
                _ => None,
            })
            .unwrap();
        assert_eq!((first.proof.leaves, first.proof.hidden.len()), (4, 1));
        first.proof.leaves = 3;
        assert_eq!(
            first.proof.root(&TestAuthorship::key().derive().authorship_hasher()).unwrap(),
            first.roots[0]
        );
    });
    assert_eq!(
        refused(load(&snapshot, resized).await),
        "snapshot's records of one tree claim different sizes of it"
    );
    for db in [db, target] {
        db.close().await.unwrap();
    }
}

type Conversion = fn(&mut coven_database_base::RowChange) -> Result<(), DbError>;

/// Append each old write's `b` to its `a`.
fn join(row: &mut coven_database_base::RowChange) -> Result<(), DbError> {
    let b = row.columns.iter().find(|column| column.name == "b").map(|b| b.value.clone());
    if let (Some(types::Value::Text(b)), Some(a)) =
        (b, row.columns.iter_mut().find(|column| column.name == "a"))
    {
        let types::Value::Text(a) = &mut a.value else { panic!("a text column") };
        a.push_str(&b);
    }
    Ok(())
}

/// `join`, run twice: another value for the same change.
fn join_twice(row: &mut coven_database_base::RowChange) -> Result<(), DbError> {
    join(row)?;
    join(row)
}

fn fail(_: &mut coven_database_base::RowChange) -> Result<(), DbError> {
    Err(DbError::Invariant { what: "the test's converter fails" })
}

/// The app's migrations to version 2, which converts old writes: `tables`
/// makes the tables `declared` sync.
fn converting(
    tables: &'static str,
    declared: Vec<SyncedTable>,
    second: Conversion,
) -> Vec<Migration> {
    vec![
        Migration::addition(1, "rows", tables),
        Migration::breaking(
            2,
            "join",
            "CREATE INDEX joined ON rows(a)",
            coven_database_base::OldWrites::Convert(std::sync::Arc::new(second)),
            declared,
        ),
    ]
}

/// A database holding what late writes of version 1 made once the store had
/// reached version 2.
async fn converted(
    store: &TestStore,
    tables: Vec<SyncedTable>,
    migrations: Vec<Migration>,
    writes: &[WriteRecord],
) -> StoreDatabase {
    let db = store.builder(tables, migrations).open().await.unwrap();
    db.exclude_later_writes(2).await;
    for write in writes {
        TestStore::register(&db, write.header.position.device, 1);
        db.receive_stream(stream(write), || Ok(())).await.unwrap();
    }
    db
}

/// Device 100 creates its row, and device 101 then replaces `b`, both under
/// version 1 and both landing after the raise to version 2.
fn late_writes() -> [WriteRecord; 2] {
    let mut replaced = overwrite();
    // The raise takes slot 1, so the creating write lands in slot 2.
    replaced.header.read_through = 2;
    let change = &mut replaced.parts[0].rows[0];
    let Operation::Update(columns) = &mut change.change.operation else { unreachable!() };
    let mut cell = columns.remove("a").unwrap();
    cell.value = Value::Text("new".into());
    columns.insert("b".into(), cell);
    let mut setter = change.sources.setters.remove("a").unwrap();
    setter.column = "b".into();
    change.sources.setters.insert("b".into(), setter);
    [insert(0, 0), replaced]
}

/// A cell a late write's converter made shows a value its author never signed.
/// The snapshot opens every leaf of the change the converter read, the
/// replaced `b` included, and each loader converts them again; with one of
/// them hidden, nothing loads (§18.6, D7.5).
#[tokio::test]
async fn a_converted_value_is_proven_by_the_whole_change() {
    let [created, replaced] = late_writes();
    // Each store's device writes its own migration marker, so they differ.
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let writes = [created.clone(), replaced];
    let db = converted(&store, owned(), converting(SCHEMA, owned(), join), &writes).await;
    let snapshot = frames(&db, Audience::Store).await;
    let carried = evidence(&snapshot);
    let columns: Vec<_> = carried[0]
        .proof
        .opened()
        .unwrap()
        .into_iter()
        .filter_map(|leaf| match leaf {
            Leaf::Cell { column, .. } => Some(column),
            _ => None,
        })
        .collect();
    assert_eq!(columns, ["a", "b", "id"]);
    let target_store = TestStore::with_ids(&ids);
    let target = converted(&target_store, owned(), converting(SCHEMA, owned(), join), &[]).await;
    TestStore::register(&target, created.header.position.device, 1);
    let (expected, prefix, input) = snapshot.input();
    load_one(&target, expected, prefix, input).await.unwrap();
    let again = frames(&target, Audience::Store).await;
    assert_eq!(evidence(&again), carried);
    let hidden = edited(&snapshot, |records| {
        for record in records.iter_mut() {
            if let SnapshotRecord::Evidence(Evidence::Write(evidence)) = record {
                if evidence.write == created.header.position {
                    evidence.proof = Multiproof::prove(
                        &TestAuthorship::key().derive().authorship_hasher(),
                        &coven_format::authorship::part_leaves(&created.parts[0]),
                        |leaf| !matches!(leaf, Leaf::Cell { column, .. } if column == "b"),
                    )
                    .unwrap();
                }
            }
        }
    });
    let refusing_store = TestStore::with_ids(&ids);
    let refusing =
        converted(&refusing_store, owned(), converting(SCHEMA, owned(), join), &[]).await;
    let (expected, prefix, _) = snapshot.input();
    assert_eq!(
        refused(load_one(&refusing, expected, prefix, Cursor::new(hidden)).await),
        "snapshot claims an owned row's authorship without evidence of it"
    );
    // An app whose released converter changed loads nothing.
    let changed_store = TestStore::with_ids(&ids);
    let changed =
        converted(&changed_store, owned(), converting(SCHEMA, owned(), join_twice), &[]).await;
    let (expected, prefix, input) = snapshot.input();
    assert_eq!(
        refused(load_one(&changed, expected, prefix, input).await),
        "snapshot claims an owned row's authorship without evidence of it"
    );
    let failing_store = TestStore::with_ids(&ids);
    let failing = converted(&failing_store, owned(), converting(SCHEMA, owned(), fail), &[]).await;
    let (expected, prefix, input) = snapshot.input();
    let failed = load_one(&failing, expected, prefix, input).await;
    assert!(
        matches!(failed, Err(DbError::Invariant { what: "the test's converter fails" })),
        "{failed:?}"
    );
    for db in [db, target, refusing, changed, failing] {
        db.close().await.unwrap();
    }
}

const TWO_TABLES: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT);
     CREATE TABLE more(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT)";

fn two_owned() -> Vec<SyncedTable> {
    let mut tables = owned();
    tables.push(SyncedTable::new("more", RowIdentity::SharedKey).owner_only());
    tables
}

/// The migrations of an app two breaking versions past its late writes, whose
/// second converter fails on any change.
fn converting_twice() -> Vec<Migration> {
    let mut migrations = converting(TWO_TABLES, two_owned(), join);
    migrations.push(Migration::breaking(
        3,
        "again",
        "CREATE INDEX again ON rows(b)",
        coven_database_base::OldWrites::Convert(std::sync::Arc::new(fail)),
        two_owned(),
    ));
    migrations
}

/// A late write that landed between two breaking migrations ran the first
/// converter alone. Its value loads under the app's later version, although
/// the second converter fails on its change and on the other table's change
/// of the same key (§18.6, D7.5).
#[tokio::test]
async fn a_value_converted_by_an_earlier_step_loads_past_a_failing_later_one() {
    let [mut created, replaced] = late_writes();
    let mut other = created.parts[0].rows[0].clone();
    other.row = coven_database::test_support::store_row("more", "0");
    created.parts[0].rows.insert(0, other);
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let writes = [created.clone(), replaced];
    converted(&store, two_owned(), converting(TWO_TABLES, two_owned(), join), &writes)
        .await
        .close()
        .await
        .unwrap();
    let db = store.builder(two_owned(), converting_twice()).open().await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let target_store = TestStore::with_ids(&ids);
    let target = target_store.builder(two_owned(), converting_twice()).open().await.unwrap();
    TestStore::register(&target, created.header.position.device, 1);
    let (expected, prefix, input) = snapshot.input();
    load_one(&target, expected, prefix, input).await.unwrap();
    assert_eq!(evidence(&frames(&target, Audience::Store).await), evidence(&snapshot));
    for db in [db, target] {
        db.close().await.unwrap();
    }
}

/// The snapshot opens the creation marker and each surviving cell of an
/// owned row, and hides the replaced value behind a hash (§9.6).
#[tokio::test]
async fn openings_name_the_creation_and_surviving_cells_but_not_replaced_ones() {
    let snapshot = replaced_cell().await;
    let carried = evidence(&snapshot);
    assert_eq!(carried.len(), 2, "the creating write and the replacing one");
    let created = &carried[0];
    assert_eq!(created.write, insert(0, 0).header.position);
    let opened = created.proof.opened().unwrap();
    assert!(matches!(&opened[0], Leaf::Creation { generation: 0, creator: None, .. }));
    let columns: Vec<_> = opened
        .iter()
        .filter_map(|leaf| match leaf {
            Leaf::Cell { column, .. } => Some(column.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(columns, ["b", "id"]);
    assert!(!created.proof.hidden.is_empty());
    let replaced = &carried[1];
    assert!(matches!(
        replaced.proof.opened().unwrap().as_slice(),
        [Leaf::Cell { kind: CellKind::Update, column, .. }, ..] if column == "a"
    ));
    load(&snapshot, snapshot.concat()).await.unwrap();
}

/// Without the creating write's evidence, the snapshot names an authorship
/// it cannot show, and nothing loads.
#[tokio::test]
async fn missing_evidence_refuses_the_snapshot() {
    let store = TestStore::new();
    let db = source(&store, &[insert(0, 0)]).await;
    let snapshot = frames(&db, Audience::Store).await;
    let bytes = edited(&snapshot, |records| {
        records.retain(|record| !matches!(record, SnapshotRecord::Evidence(_)))
    });
    assert_eq!(
        refused(load(&snapshot, bytes).await),
        "snapshot claims an owned row's authorship without evidence of it"
    );
    db.close().await.unwrap();
}

/// An opening must reproduce the signed root, and a creation claimed for a
/// write must be among its opened leaves.
#[tokio::test]
async fn forged_openings_and_invented_creations_are_refused() {
    let snapshot = replaced_cell().await;
    let forged = edited(&snapshot, |records| {
        for record in records.iter_mut() {
            if let SnapshotRecord::Evidence(Evidence::Write(evidence)) = record {
                let (_, leaf) = &mut evidence.proof.revealed[0];
                *leaf = Leaf::Deletion { row: row(), generation: 0 }.encode().unwrap();
            }
        }
    });
    assert_eq!(
        refused(load(&snapshot, forged).await),
        "write evidence opening differs from its signed root"
    );
    // Device 101's write carries authentic evidence, but no creation of the row.
    let replacing = overwrite().header.position;
    let invented = edited(&snapshot, |records| {
        for record in records.iter_mut() {
            if let SnapshotRecord::Creation(creation) = record {
                creation.write = replacing;
                creation.creator = ChangeId { write: replacing, row: row() };
            }
        }
    });
    assert_eq!(
        refused(load(&snapshot, invented).await),
        "snapshot claims an owned row's authorship without evidence of it"
    );
}

/// A device that loaded the snapshot holds only the openings, and its own
/// snapshot reuses them: authorship survives a second reload.
#[tokio::test]
async fn a_reloaded_device_carries_the_same_evidence_on() {
    let snapshot = replaced_cell().await;
    let middle_store = TestStore::new();
    let middle = middle_store.schema(owned(), SCHEMA).await.unwrap();
    let (expected, prefix, input) = snapshot.input();
    load_one(&middle, expected, prefix, input).await.unwrap();
    let again = frames(&middle, Audience::Store).await;
    assert_eq!(evidence(&again), evidence(&snapshot));
    load(&again, again.concat()).await.unwrap();
    middle.close().await.unwrap();
}

/// A migration sets a cell of an owned row, and its changes have no leaves. A
/// device that loaded the raise and then loads a circle alone still proves the
/// cell in its own snapshot of the store.
#[tokio::test]
async fn a_load_of_a_circle_keeps_the_evidence_of_a_migrated_store() {
    let migrations = || {
        vec![
            Migration::addition(1, "rows", SCHEMA),
            Migration::breaking(
                2,
                "upper",
                "UPDATE rows SET a=upper(a)",
                coven_database_base::OldWrites::Drop,
                owned(),
            ),
        ]
    };
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..3).map(|_| TestStore::with_ids(&ids)).collect();
    let migrating = source(&stores[0], &[insert(0, 0)]).await;
    migrating.close().await.unwrap();
    let migrating = stores[0].builder(owned(), migrations()).open().await.unwrap();
    TestStore::register(&migrating, stores[0].device(), 1);
    let raise = frames(&migrating, Audience::Store).await;
    let loaded = stores[1].builder(owned(), migrations()).loading_store().open().await.unwrap();
    load_raised(&loaded, &raise).await;
    let circle = coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(11));
    stores[1].join_circle(&loaded, circle);
    let mut reload = coven_database::test_support::reload::<Cursor<Vec<u8>>, std::io::Empty>(
        &loaded,
        vec![],
        vec![],
        std::sync::Arc::new(TestAuthorship),
    )
    .await;
    reload.snapshots = vec![
        coven_database_transactions::SnapshotSource::Current(Audience::Store),
        coven_database_transactions::SnapshotSource::Empty(Audience::Circle(circle), reload.target),
    ];
    loaded
        .load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .unwrap();
    let again = frames(&loaded, Audience::Store).await;
    assert_eq!(evidence(&again), evidence(&raise));
    let joined = stores[2].builder(owned(), migrations()).loading_store().open().await.unwrap();
    load_raised(&joined, &again).await;
    let shown = joined
        .read(|sql| {
            Ok::<_, DbError>(sql.query("SELECT a FROM rows", [], |r| r.get::<_, String>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(shown, ["A0"]);
    for database in [migrating, loaded, joined] {
        database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_reloaded_snapshot_hides_cells_overwritten_after_loading() {
    let mut created = insert(0, 0);
    let Operation::Insert(columns) = &mut created.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.get_mut("a").unwrap().value = Value::Text("7".into());
    columns.get_mut("b").unwrap().value = Value::Text("8".into());
    let mut replaced = overwrite();
    let change = &mut replaced.parts[0].rows[0];
    let Operation::Update(columns) = &mut change.change.operation else { unreachable!() };
    let mut cell = columns.remove("a").unwrap();
    cell.value = Value::Text("9".into());
    columns.insert("b".into(), cell);
    let mut setter = change.sources.setters.remove("a").unwrap();
    setter.column = "b".into();
    change.sources.setters.insert("b".into(), setter);

    let store = TestStore::new();
    let db = source(&store, &[created.clone()]).await;
    let snapshot = frames(&db, Audience::Store).await;
    let middle_store = TestStore::new();
    let middle = middle_store.schema(owned(), SCHEMA).await.unwrap();
    let (expected, prefix, input) = snapshot.input();
    load_one(&middle, expected, prefix, input).await.unwrap();
    TestStore::register(&middle, created.header.position.device, 1);
    TestStore::register(&middle, replaced.header.position.device, 1);
    middle.receive_stream(stream(&replaced), || Ok(())).await.unwrap();
    let again = frames(&middle, Audience::Store).await;
    let carried = evidence(&again);
    let proof = &carried.iter().find(|e| e.write == created.header.position).unwrap().proof;
    let expected = Multiproof::prove(
        &TestAuthorship::key().derive().authorship_hasher(),
        &coven_format::authorship::part_leaves(&created.parts[0]),
        |leaf| {
            matches!(leaf, Leaf::Creation { .. })
                || matches!(leaf, Leaf::Cell { column, .. } if column != "b")
        },
    )
    .unwrap();
    assert_eq!(proof, &expected);
    assert_eq!(
        proof.root(&TestAuthorship::key().derive().authorship_hasher()).unwrap(),
        carried[0].roots[0]
    );
    load(&again, again.concat()).await.unwrap();
    for db in [db, middle] {
        db.close().await.unwrap();
    }
}

/// The storage model's `prune` over `neededLeaves`, as `authorshipRunner` computes it.
fn lean_proof(runner: &std::ffi::OsStr, input: serde_json::Value) -> serde_json::Value {
    use std::io::Write as _;
    let mut child = std::process::Command::new(runner)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("start Lean authorship runner");
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "Lean input {input}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn rust_proof(proof: &Multiproof) -> serde_json::Value {
    serde_json::json!({
        "opened": proof.revealed.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        "hashes": proof.hidden.len(),
    })
}

/// A snapshot's retained opening of a part is the model's
/// `prune` of that part over `neededLeaves`: the row's creation and the
/// cells it still shows from that write (`cell_complete`,
/// `creation_complete`, `overwritten_not_opened`).
#[tokio::test]
#[ignore = "requires COVEN_AUTHORSHIP_LEAN; lean_differential_test supplies the storage runner"]
async fn retained_openings_match_the_cell_proof_model() {
    let runner = std::env::var_os("COVEN_AUTHORSHIP_LEAN").expect("built authorshipRunner");
    let store = TestStore::new();
    let created = insert(0, 0);
    let db = source(&store, &[created.clone(), overwrite()]).await;
    let snapshot = frames(&db, Audience::Store).await;
    let carried = evidence(&snapshot);
    // The cells the row still shows from the creating write, by the merge.
    let shown: Vec<(String, Value)> = db.inspect_writer_schema(|c, call, schema| {
        let store = coven_database_domains::merge::merge_store::MergeStore::from_schema(
            c,
            call,
            &schema.schema,
        );
        let state = store.row(&row()).unwrap().state;
        state
            .cells()
            .iter()
            .filter(|(_, cell)| cell.write == created.header.position)
            .map(|(column, cell)| (column.clone(), cell.value.value.clone()))
            .collect()
    });
    let leaves = coven_format::authorship::part_leaves(&created.parts[0]);
    let mut values = Vec::<Value>::new();
    let mut value = |v: &Value| match values.iter().position(|x| x == v) {
        Some(i) => i,
        None => {
            values.push(v.clone());
            values.len() - 1
        }
    };
    let columns = ["a", "b", "id"];
    let column = |c: &str| columns.iter().position(|x| *x == c).unwrap();
    let mut json_leaves = Vec::new();
    for leaf in &leaves {
        json_leaves.push(match leaf {
            Leaf::Creation { generation, .. } => {
                serde_json::json!({"kind": "creation", "key": 0, "generation": generation})
            }
            Leaf::Cell { generation, kind, column: c, value: v, .. } => serde_json::json!({
                "kind": if *kind == CellKind::Insert { "insert" } else { "update" },
                "key": 0, "generation": generation, "column": column(c), "value": value(&v.value)}),
            // A step is never opened: a key no snapshot needs.
            _ => serde_json::json!({"kind": "deletion", "key": 1, "generation": 0}),
        });
    }
    let cells: Vec<_> = shown
        .iter()
        .map(|(c, v)| {
            serde_json::json!({"key": 0, "generation": 0, "kind": "insert",
                "column": column(c), "value": value(v)})
        })
        .collect();
    let input = serde_json::json!({
        "leaves": json_leaves, "creations": [[0, 0]], "deletions": [], "cells": cells,
    });
    assert_eq!(rust_proof(&carried[0].proof), lean_proof(&runner, input));
    db.close().await.unwrap();
}
