use super::*;
use crate::test_support::{MadeStores, TestStore};
use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
use coven_foundation::id_source::SequentialIds;
use coven_merge::slot;

pub(crate) use crate::test_support::retention::{files_table, stored, write, FILES};

/// Coven's file records are the same in every app version, so a write of a
/// version newer than the app's names its files as any write does.
#[tokio::test]
async fn written_and_deleted_coordinates_protect_their_stored_files() {
    let store = TestStore::new();
    let db = store.schema(vec![files_table()], FILES).await.unwrap();
    let file = ObjectId(uuid::Uuid::from_u128(7));
    let coordinates = Value::Text(format!("file 1 {file} {}", "ab".repeat(32)));
    for operation in [
        Operation::Update(BTreeMap::from([
            ("coordinates".into(), coven_format::test_utils::column(coordinates.clone())),
            ("hash".into(), coven_format::test_utils::column(Value::Blob(vec![3; 32]))),
        ])),
        Operation::Delete,
    ] {
        let mut write = coven_format::test_utils::write();
        write.header.schema_version = 7;
        let change = &mut write.parts[0].rows[0];
        change.row.table = "coven_files".into();
        let delete = matches!(operation, Operation::Delete);
        change.change.operation = operation;
        // An update names the coordinates it writes; a delete, those it
        // removes.
        change.old = match delete {
            true => BTreeMap::from([("coordinates".into(), coordinates.clone())]),
            false => BTreeMap::new(),
        };
        change.sources.setters.clear();
        let encoder = coven_format::write_stream::WriteEncoder::new(&write).unwrap();
        let header =
            coven_format::write_stream::WriteHeaderFrame::decode(encoder.header_frame()).unwrap();
        let bytes: Vec<u8> = encoder.part_chunks(0).unwrap().flat_map(Result::unwrap).collect();
        let references = db
            .write_file_references(
                DownloadedWriteStream {
                    signer: crate::test_utils::signer(),
                    header,
                    parts: vec![DownloadedPartStream::Opened(std::io::Cursor::new(bytes))],
                    authorship: crate::test_utils::TestAuthorship::write(&write),
                },
                BTreeSet::new(),
            )
            .await
            .unwrap();
        assert_eq!(references, FileEvidence::Complete(BTreeSet::from([(DeviceId(1), file)])));
    }
    // A skipped part proves nothing and is named by the caller with its key,
    // so the same bytes wait for that key; the stream's skipped parts must
    // agree with the ones named.
    let write = coven_format::test_utils::write();
    let encoder = coven_format::write_stream::WriteEncoder::new(&write).unwrap();
    let header =
        coven_format::write_stream::WriteHeaderFrame::decode(encoder.header_frame()).unwrap();
    let part = (
        write.parts[0].audience.clone(),
        coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(3)),
    );
    for named in [BTreeSet::new(), BTreeSet::from([part.clone()])] {
        let skipped = db
            .write_file_references(
                DownloadedWriteStream::<std::io::Cursor<Vec<u8>>> {
                    signer: crate::test_utils::signer(),
                    header: header.clone(),
                    parts: vec![DownloadedPartStream::Skipped],
                    authorship: crate::test_utils::TestAuthorship::write(&write),
                },
                named.clone(),
            )
            .await;
        if named.is_empty() {
            assert!(matches!(
                skipped,
                Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(_)))
            ));
        } else {
            assert_eq!(skipped.unwrap(), FileEvidence::Unproven(named));
        }
    }
}

/// Device 2 and device 3 each, unaware of the other, record `RECORD` over
/// bytes of their own: the record shows device 3's, and device 2's
/// coordinates are lost. Returns device 2's object.
async fn file_loss_fixture() -> (TestStore, StoreDatabase, ObjectId) {
    static MADE: MadeStores<1> = MadeStores::new();
    let file = ObjectId(uuid::Uuid::from_u128(7));
    let ([store], ()) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let db = store.schema(vec![files_table()], FILES).await.unwrap();
            for record in [
                write(2, 1, stored(2, file, "ab")),
                write(3, 2, stored(3, ObjectId(uuid::Uuid::from_u128(8)), "cd")),
            ] {
                assert_eq!(
                    db.receive(record.into()).await.unwrap(),
                    coven_database_base::ApplyOutcome::Applied
                );
            }
            assert!(!db.lost_values().await.unwrap().is_empty());
            ([db], ())
        })
        .await;
    let db = store.schema(vec![files_table()], FILES).await.unwrap();
    (store, db, file)
}

/// Nothing restores coven's records, so a record's lost coordinates keep
/// nothing: the bytes they name become a candidate at once.
#[tokio::test]
async fn a_records_lost_coordinates_protect_nothing() {
    let (_store, db, file) = file_loss_fixture().await;
    let references = db.retained_files().await.unwrap().references;
    assert!(!references.contains(&(DeviceId(2), file)));
    assert!(references.contains(&(DeviceId(3), ObjectId(uuid::Uuid::from_u128(8)))));
    assert_eq!(
        db.file_candidates(candidates_of(DeviceId(2))).await.unwrap(),
        vec![FileCandidate { device: DeviceId(2), object: file, protected: false, since: slot(2) }]
    );
}

/// A candidate counts from the applied slot at which its path last lost its
/// protection: slot 2, where device 3's record replaced device 2's bytes,
/// and slot 4 once device 4 named those bytes again and device 5 replaced
/// them again, though nothing settled the candidate in between. A reload
/// skips the slots it replaces, so it counts every candidate from its
/// target (§17.10).
#[tokio::test]
async fn a_candidate_counts_from_the_slot_its_path_last_lost_its_protection() {
    let (_store, db, file) = file_loss_fixture().await;
    let candidate = |db: &StoreDatabase| {
        let db = db.clone();
        async move {
            db.file_candidates(candidates_of(DeviceId(2)))
                .await
                .unwrap()
                .into_iter()
                .map(|candidate| (candidate.protected, candidate.since))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(candidate(&db).await, [(false, slot(2))]);
    let later = [
        write(4, 3, stored(2, file, "ab")),
        write(5, 4, stored(5, ObjectId(uuid::Uuid::from_u128(9)), "ef")),
        write(6, 5, stored(6, ObjectId(uuid::Uuid::from_u128(10)), "01")),
    ];
    db.receive(later[0].clone().into()).await.unwrap();
    assert_eq!(candidate(&db).await, [(true, slot(2))]);
    db.receive(later[1].clone().into()).await.unwrap();
    assert_eq!(candidate(&db).await, [(false, slot(4))]);

    let source_store = TestStore::new();
    let source = source_store.schema(vec![files_table()], FILES).await.unwrap();
    for record in [
        write(2, 1, stored(2, file, "ab")),
        write(3, 2, stored(3, ObjectId(uuid::Uuid::from_u128(8)), "cd")),
    ]
    .into_iter()
    .chain(later)
    {
        source.receive(record.into()).await.unwrap();
    }
    let snapshot =
        crate::test_support::snapshots::frames(&source, coven_merge::Audience::Store).await;
    crate::test_support::snapshots::load_one(
        &db,
        crate::test_support::snapshots::id(coven_merge::Audience::Store),
        snapshot.prefix.clone(),
        std::io::Cursor::new(snapshot.concat()),
    )
    .await
    .unwrap();
    assert_eq!(candidate(&db).await, [(false, slot(5))]);
}

/// A write a raised schema excludes leaves its record as a frozen loss,
/// which keeps the path its coordinates name, without a displayed change.
async fn frozen_loss(
    store: &TestStore,
    db: StoreDatabase,
    tables: Vec<SyncedTable>,
    change: &'static str,
) -> (StoreDatabase, ObjectId) {
    let db = migrate(store, db, tables, change).await;
    let file = ObjectId(uuid::Uuid::from_u128(9));
    db.receive(write(4, 3, stored(4, file, "ef")).into()).await.unwrap();
    (db, file)
}

#[tokio::test]
async fn a_schema_loss_protects_its_file_without_a_displayed_row_change() {
    let (store, db, _) = file_loss_fixture().await;
    let (db, file) =
        frozen_loss(&store, db, vec![files_table()], "CREATE INDEX t_file ON t(file)").await;
    assert!(db.retained_files().await.unwrap().references.contains(&(DeviceId(4), file)));
}

/// A snapshot names the coordinates of its file records and what its frozen
/// lost values name. A record's coordinates that lost to another's, which
/// aren't frozen, name nothing.
#[tokio::test]
async fn a_snapshot_names_its_records_and_frozen_losses() {
    let (store, db, lost) = file_loss_fixture().await;
    let shown = (DeviceId(3), ObjectId(uuid::Uuid::from_u128(8)));
    let snapshot = crate::test_support::snapshots::frames(&db, coven_merge::Audience::Store).await;
    assert_eq!(snapshot.file_names().unwrap(), BTreeSet::from([shown]));
    let (db, frozen) =
        frozen_loss(&store, db, vec![files_table()], "CREATE INDEX t_file ON t(file)").await;
    let snapshot = crate::test_support::snapshots::frames(&db, coven_merge::Audience::Store).await;
    let names = snapshot.file_names().unwrap();
    assert!(names.contains(&(DeviceId(4), frozen)), "{names:?}");
    assert!(names.contains(&shown), "{names:?}");
    assert!(!names.contains(&(DeviceId(2), lost)), "{names:?}");
}

/// A present file record without its coordinates is damage. Passing over it
/// would lose the name of its bytes, so the read refuses the snapshot.
#[tokio::test]
async fn a_snapshot_with_a_file_record_without_coordinates_names_nothing() {
    let (_store, db, _) = file_loss_fixture().await;
    let snapshot = crate::test_support::snapshots::frames(&db, coven_merge::Audience::Store).await;
    let (header, mut records) = crate::test_support::snapshots::decode(&snapshot);
    crate::test_support::snapshots::edit_cells(
        &mut records,
        |row| row.table == "coven_files",
        |cells| {
            cells.remove("coordinates").unwrap();
        },
    );
    let (mut encoder, mut body) = coven_format::snapshot::SnapshotEncoder::start(header).unwrap();
    for record in records {
        body.extend(encoder.record(record).unwrap());
    }
    body.extend(encoder.finish().unwrap());
    let damaged = crate::test_support::snapshots::SnapshotFrames {
        prefix: snapshot.prefix,
        frames: vec![body],
    };
    let names = damaged.file_names();
    assert!(
        matches!(
            names,
            Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(_)))
        ),
        "{names:?}"
    );
}

#[tokio::test]
async fn frozen_losses_keep_file_paths_after_the_apps_declaration_is_removed() {
    let (store, db, _) = file_loss_fixture().await;
    let (db, file) = frozen_loss(&store, db, Vec::new(), "DROP TABLE t").await;
    assert!(db.retained_files().await.unwrap().references.contains(&(DeviceId(4), file)));
    let snapshot = crate::test_support::snapshots::frames(&db, coven_merge::Audience::Store).await;
    assert!(snapshot.file_names().unwrap().contains(&(DeviceId(4), file)));
    // The published loss remains until the dismissal acquires a slot.
    db.dismiss_lost_values(&db.lost_values().await.unwrap()).await.unwrap();
    let row_references: i64 = db.inspect_writer(|db, _| {
        db.query_row(
            "SELECT count(*) FROM _coven_row_file_refs WHERE device=?1 AND object=?2",
            (DeviceId(4), file),
            |r| r.get(0),
        )
        .unwrap()
    });
    assert_eq!(row_references, 0);
    assert!(db.retained_files().await.unwrap().references.contains(&(DeviceId(4), file)));
}

/// Deleting the last row referencing the record deletes the record in the
/// same write; until that write publishes, its record of the deleted
/// coordinates keeps the path, whatever the app's schema does next.
#[tokio::test]
async fn a_queued_record_delete_keeps_its_path_after_the_apps_declaration_is_removed() {
    let (store, db, _) = file_loss_fixture().await;
    db.write(|sql| {
        sql.execute("DELETE FROM t", [])?;
        Ok(())
    })
    .await
    .unwrap();
    let expected = (DeviceId(3), ObjectId(uuid::Uuid::from_u128(8)));
    let rows: i64 = db.inspect_writer(|db, _| {
        db.query_row("SELECT count(*) FROM coven_files", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(rows, 0);
    assert!(db.retained_files().await.unwrap().references.contains(&expected));
    db.close().await.unwrap();
    let db = store
        .builder(
            vec![],
            vec![
                coven_database_transactions::Migration::addition(1, "schema", FILES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "remove files",
                    "DROP TABLE t",
                    coven_database_base::OldWrites::Drop,
                    vec![files_table()],
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    assert!(db.retained_files().await.unwrap().references.contains(&expected));
}

/// Reopen after the app runs breaking version 2, `change`, with an explicit
/// drop choice, under a kept raise to 2 covering what was consumed: a later
/// version-1 write is excluded (§18.6).
async fn migrate(
    store: &TestStore,
    db: StoreDatabase,
    tables: Vec<SyncedTable>,
    change: &'static str,
) -> StoreDatabase {
    db.close().await.unwrap();
    let db = store
        .builder(
            tables,
            vec![
                coven_database_transactions::Migration::addition(1, "schema", FILES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "change",
                    change,
                    coven_database_base::OldWrites::Drop,
                    vec![files_table()],
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    db.exclude_later_writes(2).await;
    db
}

fn candidates_of(device: DeviceId) -> BTreeSet<DeviceId> {
    BTreeSet::from([device])
}

/// §17.10: a frozen loss keeps its file path protected. Dismissing it leaves
/// the counted base's protection until the dismissal is applied. Applying it
/// releases the last local reference and makes the path a candidate in the same
/// transaction, without any listing of storage.
#[tokio::test]
async fn a_frozen_loss_protects_its_file_until_its_last_local_reference_goes() {
    let (store, db, _) = file_loss_fixture().await;
    let (db, file) =
        frozen_loss(&store, db, vec![files_table()], "CREATE INDEX t_file ON t(file)").await;
    let device = DeviceId(4);
    let frozen: i64 = db.inspect_writer(|db, _| {
        db.query_row("SELECT count(*) FROM _coven_lost WHERE frozen=1", [], |r| r.get(0)).unwrap()
    });
    // The excluded write's two row changes, each kept whole: the record and
    // its row. The record's earlier merge losses stay live, as the migration
    // left the record as it was.
    assert_eq!(frozen, 2);
    assert!(db.file_candidates(candidates_of(device)).await.unwrap().is_empty());
    db.dismiss_lost_values(&db.lost_values().await.unwrap()).await.unwrap();
    assert!(db.file_candidates(candidates_of(device)).await.unwrap().is_empty());
    // The candidate counts from the slot that the dismissal is published in.
    crate::test_support::publish(&db).await.unwrap();
    let published = slot(db.applied_slot().await.unwrap());
    assert_eq!(
        db.file_candidates(candidates_of(device)).await.unwrap(),
        vec![FileCandidate { device, object: file, protected: false, since: published }]
    );
}

/// A protected candidate is settled only while local data still protects it,
/// so a release racing the settlement keeps the candidate; a deleted one goes.
#[tokio::test]
async fn protected_candidates_settle_only_while_still_protected() {
    let (_store, db, _) = file_loss_fixture().await;
    let named = (DeviceId(3), ObjectId(uuid::Uuid::from_u128(8)));
    let orphan = (DeviceId(3), ObjectId(uuid::Uuid::from_u128(80)));
    db.add_file_candidates(BTreeSet::from([named, orphan])).await.unwrap();
    assert_eq!(
        db.file_candidates(candidates_of(DeviceId(3))).await.unwrap(),
        vec![
            FileCandidate { device: named.0, object: named.1, protected: true, since: slot(2) },
            FileCandidate { device: orphan.0, object: orphan.1, protected: false, since: slot(2) },
        ]
    );
    // Other uploaders' candidates are not read.
    assert!(db.file_candidates(candidates_of(DeviceId(5))).await.unwrap().is_empty());
    db.settle_file_candidates(vec![named, orphan], Vec::new()).await.unwrap();
    let left = db.file_candidates(candidates_of(DeviceId(3))).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!((left[0].device, left[0].object), orphan);
    db.settle_file_candidates(Vec::new(), vec![orphan]).await.unwrap();
    assert!(db.file_candidates(candidates_of(DeviceId(3))).await.unwrap().is_empty());
}

/// A listing is recorded only against a counted removal of its device; its
/// record and candidates survive reopening, and a later listing adds what
/// the device uploaded since.
#[tokio::test]
async fn a_scan_needs_a_counted_removal_and_survives_reopening() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let uploader = DeviceId(5);
    TestStore::register(&db, uploader, 1);
    let removal = crate::test_support::remove_device(&db, uploader).await;
    let found = ObjectId(uuid::Uuid::from_u128(11));
    let later = ObjectId(uuid::Uuid::from_u128(12));
    assert!(!db
        .complete_file_scan(uploader, coven_merge::slot(removal.get() + 1), [found].into())
        .await
        .unwrap());
    assert_eq!(db.file_scan(uploader).await.unwrap(), None);
    assert!(db.file_candidates(candidates_of(uploader)).await.unwrap().is_empty());
    assert!(db.complete_file_scan(uploader, removal, [found].into()).await.unwrap());
    assert_eq!(db.file_scan(uploader).await.unwrap(), Some(removal));
    db.close().await.unwrap();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    assert_eq!(db.file_scan(uploader).await.unwrap(), Some(removal));
    assert!(db.complete_file_scan(uploader, removal, [found, later].into()).await.unwrap());
    assert_eq!(
        db.file_candidates(candidates_of(uploader))
            .await
            .unwrap()
            .into_iter()
            .map(|candidate| candidate.object)
            .collect::<Vec<_>>(),
        [found, later]
    );
}

/// A replacement of a member's keys is a counted cut-off for that member's
/// devices, so a listing of one of their folders is recorded against it; a
/// replacement of another member's keys is not (§14.1, §17.10).
#[tokio::test]
async fn a_scan_is_recorded_against_a_replacement_of_its_members_keys() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let (uploader, other) = (DeviceId(5), DeviceId(6));
    TestStore::register(&db, uploader, 1);
    TestStore::register(&db, other, 2);
    let member = crate::test_support::member(1);
    let mut state = db.store_state().await.unwrap();
    let expected = state.members[&member].keys;
    let keys = crate::test_support::keys(3);
    state.members.get_mut(&member).unwrap().keys = keys;
    state.bound_keys.insert(keys);
    let replaced = coven_merge::slot(db.applied_slot().await.unwrap() + 1);
    db.admin_fixture(
        coven_format::admin::StoreChange::ReplaceMemberKeys { member, expected, keys },
        state,
        None,
    )
    .await
    .unwrap();
    let found = ObjectId(uuid::Uuid::from_u128(11));
    assert!(!db.complete_file_scan(other, replaced, [found].into()).await.unwrap());
    assert_eq!(db.file_scan(other).await.unwrap(), None);
    assert!(db.complete_file_scan(uploader, replaced, [found].into()).await.unwrap());
    assert_eq!(db.file_scan(uploader).await.unwrap(), Some(replaced));
    db.close().await.unwrap();
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (`internal_schema_scan_reasons_tests.rs`).
pub(crate) fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_absent_snapshots SELECT audience,device,n FROM fixture;
         INSERT INTO _coven_file_scans SELECT n,n FROM fixture;
         INSERT INTO _coven_file_candidates SELECT device,substr(key,17,16),n FROM fixture;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
pub(crate) fn scan_reason(
    file: &str,
    template: &str,
    _sql: &str,
    relation: &str,
) -> Option<&'static str> {
    match (file, template, relation) {
("file_candidates.rs", "UPDATE _coven_file_candidates SET since=?1", "_coven_file_candidates") =>
    Some("a reload skips the slots it replaces, so every candidate counts from its target"),
("database_file_retention.rs", "SELECT device,object FROM _coven_row_file_refs UNION SELECT device,object FROM _coven_published_file_refs UNION SELECT device,object FROM _coven_queued_file_refs UNION SELECT device,object FROM _coven_file_uploads", "_coven_row_file_refs" | "_coven_published_file_refs" | "_coven_queued_file_refs" | "_coven_file_uploads") =>
    Some("retention enumerates every locally protected file"),
        _ => None,
    }
}

/// A device that deleted Gifts still receives a late write of it. The
/// write's record of a stored file arrives taken out, and its lost value
/// goes on protecting the stored bytes: a deleted circle is no permission to
/// delete its files (§15.9).
#[tokio::test]
async fn a_deleted_circles_lost_value_keeps_its_stored_file() {
    use coven_foundation::id_source::CircleId;
    let circle = CircleId(uuid::Uuid::from_u128(10));
    let audience = coven_merge::Audience::Circle(circle);
    let store = TestStore::new();
    let db = store
        .schema(
            vec![SyncedTable::new("t", RowIdentity::IndependentUuid)
                .audience_column("audience")
                .file_column(FileColumn::new("file"))],
            "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL)",
        )
        .await
        .unwrap();
    crate::test_support::delete_circle(&db, circle).await.unwrap();
    let file = ObjectId(uuid::Uuid::from_u128(7));
    let mut late = write(2, 1, stored(2, file, "ab"));
    let part = &mut late.parts[0];
    part.audience = audience.clone();
    for row in &mut part.rows {
        row.row.audience = audience.clone();
        let Operation::Insert(columns) = &mut row.change.operation else { unreachable!() };
        let text = audience.to_string();
        if row.row.table == "t" {
            let id = "00000000-0000-4000-8000-000000000046";
            row.row.key = crate::test_support::text_key(id);
            columns.insert("id".into(), coven_format::test_utils::column(Value::Text(id.into())));
            columns.insert("audience".into(), coven_format::test_utils::column(Value::Text(text)));
        } else {
            columns.insert("audience".into(), coven_format::test_utils::column(Value::Text(text)));
        }
    }
    assert_eq!(db.receive(late.into()).await.unwrap(), coven_database_base::ApplyOutcome::Applied);
    assert!(!db.lost_values().await.unwrap().is_empty());
    assert!(db.retained_files().await.unwrap().references.contains(&(DeviceId(2), file)));
    db.add_file_candidates(BTreeSet::from([(DeviceId(2), file)])).await.unwrap();
    let candidates = db.file_candidates(candidates_of(DeviceId(2))).await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(candidates[0].protected, "the lost value protects the bytes");
    db.close().await.unwrap();
}

/// Ben's device migrated after it had read slot 1, and its last write claims
/// to have read every slot before it. The slot through which it had
/// read the store and a circle that nobody raised, once the store is raised at
/// slot 3 if `raised` (§18.5).
async fn read_after_a_migration(raised: bool) -> (u64, u64) {
    let ids = SequentialIds::new();
    let (bens, anas) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    // Ana's migration is the older one, since Ben's had read it.
    let ana = crate::test_support::boundary::version_two(&anas, true).await;
    let ben = crate::test_support::boundary::version_two(&bens, true).await;
    crate::test_support::sql(&ben, "INSERT INTO notes VALUES('n','ben','body')").await.unwrap();
    let circle = coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(10));
    anas.join_circle(&ana, circle);
    let [marker, edit] = crate::test_support::records(&ben).try_into().unwrap();
    for own in crate::test_support::records(&ana) {
        ana.receive(own.into()).await.unwrap();
    }
    let mut marker: coven_format::write::WriteRecord = marker;
    marker.header.read_through = 1;
    ana.receive(marker.into()).await.unwrap();
    if raised {
        ana.exclude_later_writes(2).await;
    }
    let mut edit = edit;
    let claimed = ana.applied_slot().await.unwrap();
    edit.header.read_through = claimed;
    ana.receive(edit.into()).await.unwrap();
    let read = ana.published_reads(BTreeSet::from([bens.device()])).await.unwrap();
    for database in [ben, ana] {
        database.close().await.unwrap();
    }
    let read = &read[&bens.device()];
    assert_eq!(read.read_through, claimed);
    let store = coven_merge::Audience::Store;
    (read.shared[&store], read.shared[&coven_merge::Audience::Circle(circle)])
}

#[tokio::test]
async fn a_migrated_device_has_read_no_further_than_its_migration_before_a_raise() {
    assert_eq!(read_after_a_migration(false).await, (1, 1));
}

#[tokio::test]
async fn a_raise_that_a_migrated_device_read_ends_its_own_state_of_that_audience() {
    assert_eq!(read_after_a_migration(true).await, (3, 1));
}
