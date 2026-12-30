//! Forgetting records: how a store drops the history of rows and what it keeps of them.
use coven_database::{
    test_support::{
        snapshots::{frames, load_one, SnapshotFrames},
        MadeStores, TestStore,
    },
    *,
};
use coven_database_base::judgement::ChangeVerdict;
use coven_format::{
    authorship::{Evidence, Leaf},
    merge_fields,
    sequence::SlotHeader,
    snapshot::SnapshotRecord,
    snapshot_rows::{PastChange, Stop},
    value::Value as Scalar,
    write::WriteRecord,
    write_sources::{CellSource, ChangeId, WriteSources},
};
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::{Audience, ColumnValue, Operation, Timestamp, WriteId};
use std::collections::BTreeMap;

const SCHEMA: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT)";
const BEN: DeviceId = DeviceId(900);
const CLEO: DeviceId = DeviceId(901);
/// A device that can still write and never does.
const DAN: DeviceId = DeviceId(902);

fn id(device: DeviceId, number: u64) -> WriteId {
    WriteId { device, number }
}

async fn open(store: &TestStore) -> StoreDatabase {
    store.schema(vec![SyncedTable::new("rows", RowIdentity::SharedKey)], SCHEMA).await.unwrap()
}

async fn store() -> (TestStore, StoreDatabase) {
    let store = TestStore::new();
    let db = open(&store).await;
    register(&db);
    (store, db)
}

fn register(db: &StoreDatabase) {
    TestStore::register(db, BEN, 2);
    TestStore::register(db, CLEO, 3);
    TestStore::register(db, DAN, 4);
}

/// `write` stamped `tick`, having read through `read`.
fn made(mut write: WriteRecord, write_id: WriteId, tick: u64, read: u64) -> WriteRecord {
    write.header.position = write_id;
    write.header.timestamp = Timestamp::new(tick, 0, write_id.device).unwrap();
    write.header.read_through = read;
    write
}

/// An insert of row `key`.
fn insert(write: WriteId, tick: u64, read: u64, key: usize) -> WriteRecord {
    made(coven_database::test_support::lean::insert(0, key), write, tick, read)
}

/// An update of row 1's `b` to `value`, over the generation `created`
/// started and the `b` that `setter` set.
fn update(write: WriteId, tick: u64, read: u64, created: WriteId, setter: WriteId) -> WriteRecord {
    update_row(1, write, tick, read, created, setter)
}

/// [`update`] of row `key`.
fn update_row(
    key: usize,
    write: WriteId,
    tick: u64,
    read: u64,
    created: WriteId,
    setter: WriteId,
) -> WriteRecord {
    let mut record = insert(write, tick, read, key);
    let row = &mut record.parts[0].rows[0];
    let source = |write| ChangeId { write, row: row.row.clone() };
    row.sources = WriteSources {
        generation: Some(source(created)),
        setters: BTreeMap::from([(
            "b".into(),
            CellSource { change: source(setter), column: "b".into() },
        )]),
    };
    row.change.generation = 1;
    row.change.operation = Operation::Update(BTreeMap::from([(
        "b".into(),
        ColumnValue { value: Scalar::Text(format!("b by {write:?}")), parents: BTreeMap::new() },
    )]));
    record
}

/// A delete of row 1, over the generation `created` started, `id` and `a`
/// as `created` set them and `b` as `setter` set it.
fn delete(write: WriteId, tick: u64, read: u64, created: WriteId, setter: WriteId) -> WriteRecord {
    let mut record = insert(write, tick, read, 1);
    let row = &mut record.parts[0].rows[0];
    let source = |write| ChangeId { write, row: row.row.clone() };
    let Operation::Insert(columns) = &row.change.operation else { unreachable!() };
    row.old = columns.iter().map(|(name, cell)| (name.clone(), cell.value.clone())).collect();
    row.old.insert("b".into(), Scalar::Text(format!("b by {setter:?}")));
    row.sources = WriteSources {
        generation: Some(source(created)),
        setters: columns
            .keys()
            .map(|column| {
                let by = if column == "b" { setter } else { created };
                (column.clone(), CellSource { change: source(by), column: column.clone() })
            })
            .collect(),
    };
    row.change.generation = 1;
    row.change.operation = Operation::Delete;
    record
}

async fn land(db: &StoreDatabase, slot: u64, write: WriteRecord, writers: &[DeviceId]) {
    try_land(db, slot, write, writers).await.unwrap();
}

/// Apply `write` alone in `slot`, with `writers` the devices that can still
/// write.
async fn try_land(
    db: &StoreDatabase,
    slot: u64,
    write: WriteRecord,
    writers: &[DeviceId],
) -> Result<ApplyOutcome, DbError> {
    let device = write.header.position.device;
    let seed = if device == BEN { 2 } else { 3 };
    db.apply_slot::<coven_database::test_support::pending::Record, _, _>(
        IncomingSlot {
            slot: coven_merge::slot(slot),
            header: SlotHeader {
                device,
                claim: slot,
                author: coven_database::test_support::member(seed),
                after: slot - 1,
            },
            digest: [slot as u8; 32],
            content: SlotContent::Writes {
                size: 1,
                writes: vec![coven_database::test_support::stream(write.into())],
            },
        },
        coven_database::test_support::member(1),
        Writers::new(writers.iter().map(|device| (*device, None)).collect()),
        || Ok(()),
    )
    .await
}

/// The entries this device has of `write`'s changes.
fn past(db: &StoreDatabase, write: WriteId) -> usize {
    entries(db).into_iter().filter(|past| past.change.write == write).count()
}

/// The entries that a snapshot of the store carries.
fn entries(db: &StoreDatabase) -> Vec<PastChange> {
    db.inspect_writer(|c, call| {
        use coven_database_domains::history::snapshot_view;
        let mut entries = Vec::new();
        snapshot_view::gather(c, call, &Audience::Store, None).unwrap();
        coven_database_domains::history::past_changes::visit::<DbError>(
            c,
            &Audience::Store,
            |past| {
                entries.push(past);
                Ok(())
            },
        )
        .unwrap();
        snapshot_view::forget_gathered(c).unwrap();
        entries
    })
}

/// What this device keeps to prove what `write` did to owned rows: the leaves
/// a snapshot can open, its part's leaf hashes, and its header evidence.
fn proof(db: &StoreDatabase, write: WriteId) -> [i64; 3] {
    let id = merge_fields::encode_write_id(&write).unwrap();
    db.inspect_writer(|c, _| {
        ["_coven_kept_leaves", "_coven_part_leaves", "_coven_write_evidence"].map(|table| {
            c.query_row(&format!("SELECT count(*) FROM {table} WHERE write_id=?1"), [&id], |r| {
                r.get(0)
            })
            .unwrap()
        })
    })
}

/// Ben inserts row 1 and edits its `b`; Cleo replaces his edit in slot 3.
/// Each then lands a write: Ben's reads through slot 3, Cleo's through 4.
async fn overwritten(db: &StoreDatabase, writers: &[DeviceId]) {
    land(db, 1, insert(id(BEN, 1), 1, 0, 1), writers).await;
    land(db, 2, update(id(BEN, 2), 2, 1, id(BEN, 1), id(BEN, 1)), writers).await;
    land(db, 3, update(id(CLEO, 1), 3, 2, id(BEN, 1), id(BEN, 2)), writers).await;
    land(db, 4, insert(id(BEN, 3), 4, 3, 2), writers).await;
}

/// The devices that can still write to a store that `written_past` gives.
#[derive(Clone, Copy, PartialEq)]
enum StillWriting {
    BenAndCleo,
    /// Dan's phone too, idle, which holds back what the store forgets.
    WithIdleDan,
}

impl StillWriting {
    fn devices(self) -> &'static [DeviceId] {
        match self {
            Self::BenAndCleo => &[BEN, CLEO],
            Self::WithIdleDan => &[BEN, CLEO, DAN],
        }
    }
}

/// A store `overwritten` with Cleo's next write landed in slot 5, which read
/// slot 4: Ben and Cleo have both written past Ben's edit.
async fn written_past(writers: StillWriting) -> (TestStore, StoreDatabase) {
    static BEN_AND_CLEO: MadeStores<1> = MadeStores::new();
    static WITH_IDLE_DAN: MadeStores<1> = MadeStores::new();
    let made = match writers {
        StillWriting::BenAndCleo => &BEN_AND_CLEO,
        StillWriting::WithIdleDan => &WITH_IDLE_DAN,
    };
    let ([store], ()) = made
        .copy(&SequentialIds::new(), async |[store]| {
            let db = open(store).await;
            register(&db);
            overwritten(&db, writers.devices()).await;
            land(&db, 5, insert(id(CLEO, 2), 5, 4, 3), writers.devices()).await;
            ([db], ())
        })
        .await;
    let db = open(&store).await;
    (store, db)
}

/// Ben's edit stopped being current in slot 3. Once Ben has landed a write
/// that read slot 3 and Cleo one that read slot 4, no write either can still
/// land names it: its entry goes, and a snapshot no longer carries it. His
/// insert and Cleo's edit are current and have none.
#[tokio::test]
async fn an_edit_every_writer_wrote_past_is_forgotten() {
    let (_store, db) = store().await;
    overwritten(&db, &[BEN, CLEO]).await;
    // Cleo's last write read only slot 2: she could still name Ben's edit.
    let [ended] = &entries(&db)[..] else { panic!("one edit was replaced") };
    assert_eq!((ended.change.write, ended.ended), (id(BEN, 2), Stop::At(coven_merge::slot(3))));
    // No snapshot proves who changed a row of a table without owners.
    assert_eq!(proof(&db, id(BEN, 2)), [0; 3]);

    land(&db, 5, insert(id(CLEO, 2), 5, 4, 3), &[BEN, CLEO]).await;
    assert_eq!(entries(&db), []);
}

/// The verdict this device gave the one change of `write`.
fn verdict(db: &StoreDatabase, write: &WriteRecord) -> ChangeVerdict {
    let row = &write.parts[0].rows[0].row;
    coven_database::test_support::judging::verdict(db, write, row)
}

/// A forged write of Ben's or Cleo's, reading through slot 5, names Ben's
/// edit that stopped being current in slot 3. A device that still holds the
/// edit's entry, since Dan's idle phone holds it back, drops the source as
/// one that ended within the write's past; a device that forgot it, and its
/// write, drops it as a landed source that has nothing in its row, which the
/// forged write read. Both give the forged change, an update or a delete, the
/// same verdict: it depends on the dropped source.
async fn a_forged_write_is_judged_alike_by_a_device_that_forgot_its_source(forged: WriteRecord) {
    let mut verdicts = Vec::new();
    for writers in [StillWriting::WithIdleDan, StillWriting::BenAndCleo] {
        let (_store, db) = written_past(writers).await;
        let idle = writers == StillWriting::WithIdleDan;
        assert_eq!(past(&db, id(BEN, 2)), usize::from(idle));
        land(&db, 6, forged.clone(), writers.devices()).await;
        let verdict = verdict(&db, &forged);
        assert!(matches!(verdict, ChangeVerdict::Dependent(_)), "{verdict:?}");
        verdicts.push(verdict);
    }
    assert_eq!(verdicts[0], verdicts[1]);
}

/// `forged`, whose source for `b` it says set `column`.
fn naming_the_column(column: &str, mut forged: WriteRecord) -> WriteRecord {
    let setters = &mut forged.parts[0].rows[0].sources.setters;
    setters.get_mut("b").unwrap().column = column.into();
    forged
}

coven_foundation::test_cases! {
    tokio::test;
    a_forged_write_is_judged_alike_by_a_device_that_forgot_its_source;
    an_authors_forged_update_naming_a_forgotten_edit_is_judged_alike(
        update(id(BEN, 4), 6, 5, id(BEN, 1), id(BEN, 2))
    );
    an_authors_forged_delete_naming_a_forgotten_edit_is_judged_alike(
        delete(id(BEN, 4), 6, 5, id(BEN, 1), id(BEN, 2))
    );
    another_devices_forged_update_naming_a_forgotten_edit_is_judged_alike(
        update(id(CLEO, 3), 6, 5, id(BEN, 1), id(BEN, 2))
    );
    another_devices_forged_delete_naming_a_forgotten_edit_is_judged_alike(
        delete(id(CLEO, 3), 6, 5, id(BEN, 1), id(BEN, 2))
    );
    a_forged_update_naming_a_forgotten_edit_for_another_column_is_judged_alike(
        naming_the_column("a", update(id(CLEO, 3), 6, 5, id(BEN, 1), id(BEN, 2)))
    );
}

/// With Ben's device alone in the store, a change that stopped being current
/// goes once his own last landed write has read the slot where it stopped, and
/// not in that slot: until then he could still land a write that names it.
#[tokio::test]
async fn a_device_alone_forgets_what_its_own_landed_write_read_past() {
    let (_store, db) = store().await;
    let edited =
        |number, setter| update(id(BEN, number), number, number - 1, id(BEN, 1), id(BEN, setter));
    land(&db, 1, insert(id(BEN, 1), 1, 0, 1), &[BEN]).await;
    land(&db, 2, edited(2, 1), &[BEN]).await;
    land(&db, 3, edited(3, 2), &[BEN]).await;
    assert_eq!(past(&db, id(BEN, 2)), 1);
    land(&db, 4, edited(4, 3), &[BEN]).await;
    assert_eq!((past(&db, id(BEN, 2)), past(&db, id(BEN, 3))), (0, 1));
    land(&db, 5, edited(5, 4), &[BEN]).await;
    assert_eq!((past(&db, id(BEN, 3)), past(&db, id(BEN, 4))), (0, 1));
}

/// Whether this device keeps `write`'s applied-write entry, and its
/// plaintext header.
fn entry(db: &StoreDatabase, write: WriteId) -> (bool, bool) {
    db.inspect_writer(|c, _| {
        (
            coven_database_base::write_metadata::stored_write(c, write).unwrap().is_some(),
            coven_database_base::write_headers::read(c, write).unwrap().is_some(),
        )
    })
}

/// The writes section 0 of a snapshot of the store names.
async fn snapshot_writes(db: &StoreDatabase) -> Vec<WriteId> {
    let snapshot = coven_database::test_support::snapshots::capture(
        db,
        coven_database::test_support::snapshots::id(Audience::Store),
    )
    .await;
    coven_database::test_support::snapshots::decode(&snapshot)
        .1
        .into_iter()
        .filter_map(|record| match record {
            coven_format::snapshot::SnapshotRecord::Write(write) => Some(write.id),
            _ => None,
        })
        .collect()
}

/// Once its change is forgotten, nothing names Ben's write 2 by its entry:
/// no merge row, lost value or kept counted state. Ben's write 3 is his last
/// landed write, and Cleo's write 1 in slot 3 is the latest stamped one at or
/// below the slot both have read past. So Ben's write 2's applied-write entry
/// and plaintext header go, and a snapshot no longer names it. The writes
/// still named stay, and every writes slot still counts toward a snapshot
/// request.
#[tokio::test]
async fn an_applied_write_nothing_names_is_forgotten() {
    check_the_entry_of_bens_edit(StillWriting::BenAndCleo, false).await;
}

/// Dan's idle phone could still land a write that names Ben's write 2, so its
/// applied-write entry and plaintext header stay, and a snapshot names it.
#[tokio::test]
async fn an_idle_writer_holds_back_an_applied_write_nothing_names() {
    check_the_entry_of_bens_edit(StillWriting::WithIdleDan, true).await;
}

/// Check that a store `written_past` with `writers` has the entry of Ben's
/// write 2 only when it `stays`, and has the entries of the writes still named.
async fn check_the_entry_of_bens_edit(writers: StillWriting, stays: bool) {
    let (_store, db) = written_past(writers).await;
    assert_eq!(entry(&db, id(BEN, 2)), (stays, stays));
    assert_eq!(snapshot_writes(&db).await.contains(&id(BEN, 2)), stays);
    for write in [id(BEN, 1), id(CLEO, 1), id(BEN, 3), id(CLEO, 2)] {
        assert_eq!(entry(&db, write), (true, true), "{write:?}");
    }
    assert_eq!(db.snapshot_slot_bytes(Audience::Store, 0).await.unwrap(), 5);
    db.close().await.unwrap();
}

/// Ben's forged write 4 names his write 2's edit once this device forgot
/// write 2's entry. The forged change's verdict names write 2, which section
/// 0 no longer holds: a loader finds it landed from Ben's later writes there,
/// and the snapshot loads. Write 2 landing again in a later slot is still
/// refused as a repeated write.
#[tokio::test]
async fn a_forgotten_write_is_still_known_by_number() {
    let (_store, db) = written_past(StillWriting::BenAndCleo).await;
    let forged = update(id(BEN, 4), 6, 5, id(BEN, 1), id(BEN, 2));
    land(&db, 6, forged.clone(), &[BEN, CLEO]).await;
    assert_eq!(entry(&db, id(BEN, 2)), (false, false));
    let named = verdict(&db, &forged);
    assert!(
        matches!(&named, ChangeVerdict::Dependent(sources) if sources.iter().any(|source| source.write == id(BEN, 2))),
        "{named:?}"
    );
    let snapshot = coven_database::test_support::snapshots::capture(
        &db,
        coven_database::test_support::snapshots::id(Audience::Store),
    )
    .await;
    let (_target_store, target) = store().await;
    let (expected, prefix, plaintext) = snapshot.input();
    load_one(&target, expected, prefix, plaintext).await.unwrap();
    target.close().await.unwrap();

    let repeated = try_land(&db, 7, update(id(BEN, 2), 2, 1, id(BEN, 1), id(BEN, 1)), &[BEN, CLEO])
        .await
        .unwrap_err();
    assert!(
        matches!(
            repeated,
            DbError::InvalidWrite { error: coven_merge::MergeError::DuplicateWrite(write), .. }
                if write == id(BEN, 2)
        ),
        "{repeated:?}"
    );
    db.close().await.unwrap();
}

/// Ben's edit, write 2, stops being current in slot 5, when only slot 3 has
/// been read past by every writer: its change's entry stays, and names write
/// 2 by its own applied-write entry, so that stays too. A snapshot carries
/// both, and loads.
#[tokio::test]
async fn a_past_change_keeps_its_writes_entry() {
    let (_store, db) = store().await;
    let writers = &[BEN, CLEO];
    land(&db, 1, insert(id(BEN, 1), 1, 0, 1), writers).await;
    land(&db, 2, update(id(BEN, 2), 2, 1, id(BEN, 1), id(BEN, 1)), writers).await;
    land(&db, 3, insert(id(CLEO, 1), 3, 2, 2), writers).await;
    land(&db, 4, insert(id(BEN, 3), 4, 3, 3), writers).await;
    land(&db, 5, update(id(CLEO, 2), 5, 4, id(BEN, 1), id(BEN, 2)), writers).await;
    assert!(entry(&db, id(BEN, 2)).0);
    assert_eq!(past(&db, id(BEN, 2)), 1);
    assert!(snapshot_writes(&db).await.contains(&id(BEN, 2)));
    let snapshot = coven_database::test_support::snapshots::capture(
        &db,
        coven_database::test_support::snapshots::id(Audience::Store),
    )
    .await;
    let (_target_store, target) = store().await;
    let (expected, prefix, plaintext) = snapshot.input();
    load_one(&target, expected, prefix, plaintext).await.unwrap();
    assert_eq!(entries(&target), entries(&db));
    target.close().await.unwrap();
    db.close().await.unwrap();
}

/// Ben makes row 1, edits it and deletes it, and Ben and Cleo both write past
/// the delete.
async fn created_and_deleted(db: &StoreDatabase) {
    let writers = &[BEN, CLEO];
    let created = id(BEN, 1);
    land(db, 1, insert(created, 1, 0, 1), writers).await;
    land(db, 2, update(id(BEN, 2), 2, 1, created, created), writers).await;
    land(db, 3, delete(id(BEN, 3), 3, 2, created, id(BEN, 2)), writers).await;
    land(db, 4, insert(id(BEN, 4), 4, 3, 2), writers).await;
    land(db, 5, insert(id(CLEO, 1), 5, 4, 3), writers).await;
}

/// In a table with no owners no snapshot proves who made a row, so what the
/// write of a deleted row's creation did is forgotten with the rest (§16.7).
#[tokio::test]
async fn a_deleted_rows_creation_is_forgotten_in_a_table_without_owners() {
    let (_store, db) = store().await;
    created_and_deleted(&db).await;
    assert_eq!((past(&db, id(BEN, 1)), proof(&db, id(BEN, 1))), (0, [0; 3]));
    db.close().await.unwrap();
}

/// This device is Ben's member's too. Ben's device makes row 1 in an owner
/// table, edits it and deletes it, and both writers write past the delete. No
/// cell of the first insert is current any more, but its creation's leaf
/// proves who made the row, so it stays, and the next snapshot this device
/// writes shows the creation (format D7.5).
#[tokio::test]
async fn an_own_creation_keeps_its_leaf_after_its_cells_are_gone() {
    let store = TestStore::new();
    let owned = || vec![SyncedTable::new("rows", RowIdentity::SharedKey).owner_only()];
    let db = store.schema(owned(), SCHEMA).await.unwrap();
    register(&db);
    TestStore::register(&db, store.device(), 2);
    let created = id(BEN, 1);
    created_and_deleted(&db).await;
    assert_eq!((past(&db, id(BEN, 2)), proof(&db, id(BEN, 2))), (0, [0; 3]));
    assert_eq!((past(&db, created), proof(&db, created)), (0, [1; 3]));
    // Ben's delete has no leaf that a snapshot can need.
    assert_eq!(proof(&db, id(BEN, 3)), [0; 3]);
    let snapshot = coven_database::test_support::snapshots::capture(
        &db,
        coven_database::test_support::snapshots::id(Audience::Store),
    )
    .await;
    let proven =
        coven_database::test_support::snapshots::decode(&snapshot).1.into_iter().any(|record| {
            match record {
                SnapshotRecord::Evidence(Evidence::Write(evidence))
                    if evidence.write == created =>
                {
                    evidence
                        .proof
                        .opened()
                        .unwrap()
                        .iter()
                        .any(|leaf| matches!(leaf, Leaf::Creation { .. }))
                }
                _ => false,
            }
        });
    assert!(proven);
    let target_store = TestStore::new();
    let target = target_store.schema(owned(), SCHEMA).await.unwrap();
    register(&target);
    let (expected, prefix, plaintext) = snapshot.input();
    load_one(&target, expected, prefix, plaintext).await.unwrap();
    for db in [db, target] {
        db.close().await.unwrap();
    }
}

/// Cleo's forged edit of Ben's row in an owner table is refused. This device
/// keeps nothing that would prove it to a snapshot's loader, and no entry.
#[tokio::test]
async fn a_refused_edit_of_an_owned_row_leaves_nothing() {
    let store = TestStore::new();
    let owned = vec![SyncedTable::new("rows", RowIdentity::SharedKey).owner_only()];
    let db = store.schema(owned, SCHEMA).await.unwrap();
    register(&db);
    let writers = &[BEN, CLEO];
    land(&db, 1, insert(id(BEN, 1), 1, 0, 1), writers).await;
    let forged = update(id(CLEO, 1), 2, 1, id(BEN, 1), id(BEN, 1));
    land(&db, 2, forged.clone(), writers).await;
    assert!(matches!(verdict(&db, &forged), ChangeVerdict::NotAuthorized(_)));
    assert_eq!((past(&db, id(CLEO, 1)), proof(&db, id(CLEO, 1))), (0, [0; 3]));
    // The insert's creation and its three cells still show.
    assert_eq!(proof(&db, id(BEN, 1)), [4, 1, 1]);
    db.close().await.unwrap();
}

/// `first` with the change of `second` in the same part.
fn with_change_of(mut first: WriteRecord, second: WriteRecord) -> WriteRecord {
    first.parts[0].rows.extend(second.parts.into_iter().next().unwrap().rows);
    first
}

/// Ben makes rows 1 and 2, edits both in write 2 and replaces that edit of row
/// 1. A device that received write 2 whole keeps the leaf of its edit of row 2,
/// with the hashes that open it. A device that loaded write 2 from a snapshot
/// keeps the snapshot's opening of that leaf. Once the first device loads the
/// second's snapshot, it keeps that opening alone, and its own next snapshot
/// proves row 2.
#[tokio::test]
async fn a_load_that_opens_one_leaf_of_a_part_replaces_the_parts_hashes() {
    let owned = || vec![SyncedTable::new("rows", RowIdentity::SharedKey).owner_only()];
    let stores: Vec<_> = (0..3).map(|_| TestStore::new()).collect();
    let mut devices = Vec::new();
    for store in &stores {
        let db = store.schema(owned(), SCHEMA).await.unwrap();
        register(&db);
        devices.push(db);
    }
    let [whole, loaded, joined] = &devices[..] else { unreachable!() };
    let (created, edited) = (id(BEN, 1), id(BEN, 2));
    let edit = |key| update_row(key, edited, 2, 1, created, created);
    land(whole, 1, with_change_of(insert(created, 1, 0, 1), insert(created, 1, 0, 2)), &[BEN])
        .await;
    land(whole, 2, with_change_of(edit(1), edit(2)), &[BEN]).await;
    load(loaded, &frames(whole, Audience::Store).await).await;
    for db in [whole, loaded] {
        land(db, 3, update(id(BEN, 3), 3, 2, created, edited), &[BEN]).await;
        land(db, 4, insert(id(BEN, 4), 4, 3, 3), &[BEN]).await;
    }
    assert_eq!(proof(whole, edited), [1, 1, 1]);
    assert_eq!(proof(loaded, edited), [1, 0, 1]);

    load(whole, &frames(loaded, Audience::Store).await).await;
    assert_eq!(proof(whole, edited), [1, 0, 1]);
    load(joined, &frames(whole, Audience::Store).await).await;
    for db in devices {
        db.close().await.unwrap();
    }
}

async fn load(db: &StoreDatabase, snapshot: &SnapshotFrames) {
    let (expected, prefix, plaintext) = snapshot.input();
    load_one(db, expected, prefix, plaintext).await.unwrap();
}

/// Ben's and Cleo's writes, each with the slot it lands in: Cleo replaces
/// Ben's edit, write 2, and then both land a write past it.
fn history() -> Vec<(u64, WriteRecord)> {
    vec![
        (1, insert(id(BEN, 1), 1, 0, 1)),
        (2, update(id(BEN, 2), 2, 1, id(BEN, 1), id(BEN, 1))),
        (3, update(id(CLEO, 1), 3, 2, id(BEN, 1), id(BEN, 2))),
        (4, insert(id(BEN, 3), 4, 3, 2)),
        (5, insert(id(CLEO, 2), 5, 4, 3)),
    ]
}

/// A reload that starts the store empty and stages `history` again.
async fn reload_from_empty(db: &StoreDatabase, history: Vec<(u64, WriteRecord)>) {
    let target = history.last().unwrap().0;
    let slots = history
        .into_iter()
        .map(|(slot, write)| {
            let device = write.header.position.device;
            IncomingSlot {
                slot: coven_merge::slot(slot),
                header: SlotHeader {
                    device,
                    claim: slot,
                    author: coven_database::test_support::member(if device == BEN { 2 } else { 3 }),
                    after: slot - 1,
                },
                digest: [slot as u8; 32],
                content: SlotContent::Writes {
                    size: 1,
                    writes: vec![coven_database::test_support::stream(write.into())],
                },
            }
        })
        .collect();
    let reload = SnapshotReload::<SnapshotStaging, _> {
        snapshots: vec![SnapshotSource::Empty(Audience::Store, 0)],
        slots,
        target,
        state: db.store_state().await.unwrap(),
        reads: Default::default(),
        not_left: Default::default(),
        provider_access: Vec::new(),
        roles: Vec::new(),
        cutoffs: vec![],
        boundaries: vec![],
        operation: None,
        rebuilds: Vec::new(),
        member: coven_database::test_support::member(1),
        authorship: std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
    };
    db.load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .unwrap();
}

/// Once Ben's write 2's entry is forgotten, a reload that starts the store
/// empty stages its slot again. Ben's write 3 landed after it, in a later
/// slot, so the reload's write 2 is no repeat: it lands again, with its
/// entry and plaintext header, and leaves the rows as they were. The next
/// slot forgets them again.
#[tokio::test]
async fn a_reload_stages_a_write_whose_entry_was_forgotten_again() {
    let (_store, db) = store().await;
    let writers = &[BEN, CLEO];
    for (slot, write) in history() {
        land(&db, slot, write, writers).await;
    }
    assert_eq!(entry(&db, id(BEN, 2)), (false, false));
    let rows = coven_database::test_support::data(&db, Audience::Store);

    reload_from_empty(&db, history()).await;
    assert_eq!(entry(&db, id(BEN, 2)), (true, true));
    assert_eq!(coven_database::test_support::data(&db, Audience::Store), rows);
    // The replay makes the edit's entry once, where a device that starts here
    // would: at the slot whose write replaced it.
    let [ended] = &entries(&db)[..] else { panic!("one edit was replaced") };
    assert_eq!((ended.change.write, ended.ended), (id(BEN, 2), Stop::At(coven_merge::slot(3))));

    land(&db, 6, insert(id(BEN, 4), 6, 5, 4), writers).await;
    assert_eq!(entry(&db, id(BEN, 2)), (false, false));
    db.close().await.unwrap();
}
