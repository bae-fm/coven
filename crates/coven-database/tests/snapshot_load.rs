//! Loading snapshots into a store keeps what the store holds and replays what waits.
use coven_database::test_support;
use coven_database::test_support::files::{complete_uploads, open, owned_paths, stage};
use coven_database::test_support::records;
use coven_database::test_support::snapshots::{frames, id, load_one, stream, SnapshotFrames};
use coven_database::test_support::{contents, TestStore};
use coven_database::test_support::{count, notes, sql, NOTES};
use coven_database::StoreDatabase;
use coven_database_base::DbError;
use coven_database_base::{Provenance, RowIdentity, SyncedTable};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::id_source::{CircleId, SequentialIds};
use coven_merge::Audience;
use std::io::Cursor;

async fn load(db: &StoreDatabase, audience: Audience, frames: SnapshotFrames) {
    load_one(db, id(audience), frames.prefix.clone(), Cursor::new(frames.concat())).await.unwrap();
}

#[tokio::test]
async fn store_at_4_and_circle_at_2_replay_only_the_circles_missing_parts() {
    const SCHEMA: &str="CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,value INTEGER NOT NULL)";
    let tables = || {
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience")]
    };
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(tables(), SCHEMA).await.unwrap();
    let b = b_store.schema(tables(), SCHEMA).await.unwrap();
    a_store.join_circle(&a, CircleId(uuid::Uuid::from_u128(10)));
    b_store.join_circle(&b, CircleId(uuid::Uuid::from_u128(10)));
    for db in [&a, &b] {
        TestStore::register(db, a_store.device(), 1);
        TestStore::register(db, b_store.device(), 1);
        db.inspect_writer(|writer, _| {
            let state = coven_database_domains::store::store_state_tables::read(writer).unwrap();
            writer
                .transaction(|writer| {
                    coven_database_domains::store::store_state_tables::replace(writer, &state)
                })
                .unwrap();
        });
    }
    let circle = Audience::Circle(CircleId(uuid::Uuid::from_u128(10)));
    sql(&a,"INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store',1),('00000000-0000-4000-8000-000000000002','00000000-0000-0000-0000-00000000000a',1)").await.unwrap();
    sql(&a, "UPDATE notes SET value=value+1").await.unwrap();
    let gifts = frames(&a, circle.clone()).await;
    for _ in 3..=4 {
        sql(&a, "UPDATE notes SET value=value+1").await.unwrap();
    }
    let store = frames(&a, Audience::Store).await;
    let snapshots = || {
        vec![
            (id(Audience::Store), store.prefix.clone(), Cursor::new(store.concat())),
            (id(circle.clone()), gifts.prefix.clone(), Cursor::new(gifts.concat())),
        ]
    };
    let original = contents(&b);
    let writes = records(&a);
    for supplied in [vec![], vec![stream(&writes[3])], vec![stream(&writes[2])]] {
        assert!(b
            .load_snapshots::<test_support::pending::Record, _>(
                test_support::reload(
                    &b,
                    snapshots(),
                    supplied,
                    std::sync::Arc::new(coven_database::test_utils::TestAuthorship)
                )
                .await,
                None
            )
            .await
            .is_err());
        assert_eq!(contents(&b), original);
    }
    b.inspect_writer(|db, _|db.batch("CREATE TABLE store_changes(value INTEGER PRIMARY KEY); CREATE TRIGGER store_change AFTER UPDATE ON notes WHEN new.audience='store' BEGIN INSERT INTO store_changes VALUES(new.value); END").unwrap());
    let values = "SELECT value FROM notes ORDER BY audience";
    let mut query: coven_database_base::LiveQuery<_, DbError> =
        b.subscribe(coven_database::test_utils::LiveSql::of(values, |r| r.get::<_, i64>(0)));
    assert!(query.next_inline().await.expect("the live query answers").unwrap().is_empty());
    // Supply the consecutive suffix required by the earlier circle snapshot.
    b.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &b,
            snapshots(),
            writes[2..].iter().map(stream).collect(),
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_eq!(query.next_inline().await.expect("the live query answers").unwrap(), [4, 4]);
    assert!(!query.is_marked_for_rerun());
    assert_eq!(count(&b, "store_changes"), 0);
    assert_eq!(b.applied_slot().await.unwrap(), 4);
    for audience in [Audience::Store, circle.clone()] {
        assert_eq!(frames(&b, audience.clone()).await, frames(&a, audience).await);
    }
    sql(&b, "UPDATE notes SET value=5").await.unwrap();
    let written = records(&b).pop().unwrap();
    assert_eq!(written.header.read_through, 4);
    a.receive(written.into()).await.unwrap();
    for audience in [Audience::Store, circle] {
        assert_eq!(frames(&b, audience.clone()).await, frames(&a, audience).await);
    }
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A load keeps the store, which waits for its rebuild, and reads slots past
/// the applied one for a circle: it reads none of the store's parts (§18.3).
#[tokio::test]
async fn a_load_reads_no_part_of_a_waiting_audience_that_it_keeps() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,value INTEGER NOT NULL)";
    let tables = || {
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience")]
    };
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(tables(), SCHEMA).await.unwrap();
    let b = b_store.schema(tables(), SCHEMA).await.unwrap();
    let garden = CircleId(uuid::Uuid::from_u128(10));
    a_store.join_circle(&a, garden);
    b_store.join_circle(&b, garden);
    for db in [&a, &b] {
        TestStore::register(db, a_store.device(), 1);
        TestStore::register(db, b_store.device(), 1);
    }
    let circle = Audience::Circle(garden);
    sql(&a,"INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store',1),('00000000-0000-4000-8000-000000000002','00000000-0000-0000-0000-00000000000a',1)").await.unwrap();
    sql(&a, "UPDATE notes SET value=value+1").await.unwrap();
    let gifts = frames(&a, circle.clone()).await;
    let store = frames(&a, Audience::Store).await;
    for _ in 3..=4 {
        sql(&a, "UPDATE notes SET value=value+1").await.unwrap();
    }
    let gifts_snapshot = || (id(circle.clone()), gifts.prefix.clone(), Cursor::new(gifts.concat()));
    let both = vec![
        (id(Audience::Store), store.prefix.clone(), Cursor::new(store.concat())),
        gifts_snapshot(),
    ];
    let authorship = || std::sync::Arc::new(coven_database::test_utils::TestAuthorship);
    let writes = records(&a);
    b.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload::<_, std::io::Empty>(&b, both, vec![], authorship()).await,
        None,
    )
    .await
    .unwrap();
    b.inspect_writer(|writer, call| {
        writer.transaction(|writer| {
            coven_database_base::reload_gate::require_rebuild::<test_support::pending::Record>(
                writer,
                call,
                &Audience::Store,
                None,
            )
        })
    })
    .unwrap();
    let mut reload = test_support::reload(
        &b,
        vec![gifts_snapshot()],
        writes[2..].iter().map(stream).collect(),
        authorship(),
    )
    .await;
    reload.snapshots.push(coven_database_transactions::SnapshotSource::Current(Audience::Store));
    b.load_snapshots::<test_support::pending::Record, _>(reload, None).await.unwrap();
    assert_eq!(b.applied_slot().await.unwrap(), 4);
    let values: Vec<i64> = b
        .read(|db| -> Result<_, DbError> {
            Ok(db.query("SELECT value FROM notes ORDER BY id", [], |r| r.get(0))?)
        })
        .await
        .unwrap();
    assert_eq!(values, [2, 4]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn waiting_writes_keep_their_numbers_and_merge_as_late_writes_on_every_load() {
    use coven_foundation::clock::FixedClock;
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store
        .builder(notes(), vec![coven_database_transactions::Migration::addition(1, "notes", NOTES)])
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1))))
        .open()
        .await
        .unwrap();
    let b = b_store
        .builder(notes(), vec![coven_database_transactions::Migration::addition(1, "notes", NOTES)])
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(2))))
        .open()
        .await
        .unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','base','')").await.unwrap();
    b.receive(records(&a).remove(0).into()).await.unwrap();
    test_support::upload::empty_queue(&a);
    sql(&a, "UPDATE notes SET title='offline'").await.unwrap();
    let waiting = records(&a);
    assert_eq!(waiting[0].header.position.number, 2);
    test_support::upload::attempt(&a, 17).await.unwrap();
    let keys = test_support::upload::selected(&a).await;
    sql(&b, "UPDATE notes SET title='later'").await.unwrap();
    let snapshot = frames(&b, Audience::Store).await;
    for _ in 0..2 {
        load(&a, Audience::Store, snapshot.clone()).await;
        assert_eq!(records(&a), waiting);
        assert_eq!(test_support::upload::selected(&a).await, keys);
        assert_eq!(
            a.read(|db| Ok::<_, DbError>(
                db.query_row("SELECT title FROM notes", [], |r| r.get::<_, String>(0))?
            ))
            .await
            .unwrap(),
            "later"
        );
        let losses = a.lost_values().await.unwrap();
        assert_eq!(losses.len(), 1);
        assert!(
            matches!(&losses[0].lost,coven_database_base::Lost::Cell(cell) if cell.value==coven_database_base::types::Value::Text("offline".into()))
        );
    }
    sql(&a, "UPDATE notes SET body='after reload'").await.unwrap();
    assert_eq!(records(&a)[1].header.position.number, 3);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_or_inconsistent_snapshots_roll_back_every_table() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let indexed: &str = format!("{NOTES}; CREATE INDEX notes_title ON notes(title);").leak();
    let a = a_store.schema(notes(), indexed).await.unwrap();
    let b = b_store.schema(notes(), indexed).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('from snapshot','new','')").await.unwrap();
    sql(
        &b,
        "INSERT INTO notes VALUES('waiting','keep',''); INSERT INTO local_rows VALUES('local')",
    )
    .await
    .unwrap();
    // A load makes the indexes of the tables it fills again, so a body that a
    // later step refuses fails a transaction that has changed the schema.
    b.inspect_writer(|db, _| db.test_fill_without_indexes_from(0));
    let schema = || {
        b.inspect_writer(|db, _| {
            db.query("SELECT name,sql FROM main.sqlite_schema ORDER BY rowid", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })
            .unwrap()
        })
    };
    let (original, unchanged) = (contents(&b), schema());
    let frames = frames(&a, Audience::Store).await;
    let bytes = frames.concat();
    let mut damaged =
        vec![bytes[..bytes.len() - 1].to_vec(), bytes[..frames.frames[0].len() + 1].to_vec()];
    let mut trailing = bytes.clone();
    trailing.push(0);
    damaged.push(trailing);
    let (header, mut records) = test_support::snapshots::decode(&frames);
    test_support::snapshots::unstored_title(&mut records);
    let (mut encoder, header) = coven_format::snapshot::SnapshotEncoder::start(header).unwrap();
    let mut inconsistent = header;
    for record in records {
        inconsistent.extend(encoder.record(record).unwrap());
    }
    inconsistent.extend(encoder.finish().unwrap());
    damaged.push(inconsistent);
    for bytes in damaged {
        assert!(load_one(&b, id(Audience::Store), frames.prefix.clone(), Cursor::new(bytes))
            .await
            .is_err());
        assert_eq!(contents(&b), original);
        assert_eq!(schema(), unchanged);
    }
    sql(&b, "INSERT INTO local_rows VALUES('after the failures')").await.unwrap();
    load(&b, Audience::Store, frames).await;
    assert_eq!(count(&b, "notes"), 2);
    assert_eq!(count(&b, "local_rows"), 2);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn loading_twice_leaves_the_snapshots_state_and_queues_nothing() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','snapshot','')").await.unwrap();
    let source = frames(&a, Audience::Store).await;
    for _ in 0..2 {
        load(&b, Audience::Store, source.clone()).await;
        assert_eq!(frames(&b, Audience::Store).await, source);
        assert_eq!(count(&b, "_coven_uploads"), 0);
    }
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_reload_changes_every_row_of_a_table_that_the_snapshot_shows_differently() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('1','first',''),('2','second','')").await.unwrap();
    load(&b, Audience::Store, frames(&a, Audience::Store).await).await;
    sql(&a, "UPDATE notes SET body='newer'").await.unwrap();
    load(&b, Audience::Store, frames(&a, Audience::Store).await).await;
    assert_eq!(count(&b, "notes WHERE body='newer'"), 2);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

async fn loading_a_parent_snapshot_recomputes_a_circles_children(action: &'static str) {
    let tables = || {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::IndependentUuid).audience_column("audience"),
        ]
    };
    let migrations = || {
        vec![coven_database_transactions::Migration::addition_with(1, "references", move |db| {
            db.execute_batch(&format!("CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,parent TEXT REFERENCES parents(id) ON DELETE {action}); CREATE INDEX child_parent ON children(parent)"))?;
            Ok(())
        })]
    };
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let c_store = TestStore::with_ids(&ids);
    let a = a_store.builder(tables(), migrations()).open().await.unwrap();
    let b = b_store.builder(tables(), migrations()).open().await.unwrap();
    let c = c_store.builder(tables(), migrations()).open().await.unwrap();
    sql(&a, "INSERT INTO parents VALUES('parent')").await.unwrap();
    let parent = records(&a)[0].clone();
    for db in [&a, &b, &c] {
        db.receive(parent.clone().into()).await.unwrap();
    }
    let audience = Audience::Circle(CircleId(uuid::Uuid::from_u128(10)));
    b_store.join_circle(&b, CircleId(uuid::Uuid::from_u128(10)));
    sql(&b,"INSERT INTO children VALUES('00000000-0000-4000-8000-000000000001','00000000-0000-0000-0000-00000000000a','parent')").await.unwrap();
    a.receive(records(&b)[0].clone().into()).await.unwrap();
    let circle = frames(&b, audience).await;
    let history = |db: &StoreDatabase| {
        db.inspect_writer(|db, _|db.query("SELECT generation,write_id FROM _coven_rows WHERE table_name='children' ORDER BY generation",[],|r|Ok((r.get::<_,Vec<u8>>(0)?,r.get::<_,i64>(1)?))).unwrap())
    };
    let child_history = history(&b);
    sql(&c, "DELETE FROM parents WHERE id='parent'").await.unwrap();
    let deletion = records(&c)[0].clone();
    a.receive(deletion.clone().into()).await.unwrap();
    b.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &b,
            vec![frames(&a, Audience::Store).await.input(), circle.input()],
            vec![stream(&deletion)],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_eq!(history(&b), child_history);
    let visible = b
        .read(|db| {
            Ok::<_, DbError>(
                db.query("SELECT parent FROM children", [], |r| r.get::<_, Option<String>>(0))?,
            )
        })
        .await
        .unwrap();
    assert_eq!(visible, if action == "CASCADE" { vec![] } else { vec![None] });
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    loading_a_parent_snapshot_recomputes_a_circles_children;
    loading_a_parent_snapshot_cascades_to_a_circles_children_without_rewriting_their_history(
        "CASCADE"
    );
    loading_a_parent_snapshot_nulls_a_circles_references_without_rewriting_their_history(
        "SET NULL"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_and_live_queries_observe_only_the_committed_reload() {
    struct GatedRead {
        bytes: Cursor<Vec<u8>>,
        started: Option<tokio::sync::oneshot::Sender<()>>,
        wait: std::sync::mpsc::Receiver<()>,
    }
    impl std::io::Read for GatedRead {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if let Some(started) = self.started.take() {
                started.send(()).unwrap();
                self.wait.recv_timeout(HANG_GUARD).unwrap();
            }
            let size = buffer.len().min(17);
            std::io::Read::read(&mut self.bytes, &mut buffer[..size])
        }
    }
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','after','')").await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    let snapshot_prefix = snapshot.prefix.clone();
    let snapshot = snapshot.concat();
    let titles = "SELECT title FROM notes ORDER BY id";
    let mut query: coven_database_base::LiveQuery<_, DbError> =
        b.subscribe(coven_database::test_utils::LiveSql::of(titles, |r| r.get::<_, String>(0)));
    assert!(query.next_inline().await.expect("the live query answers").unwrap().is_empty());
    let (started, notice) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let target = b.clone();
    let task = tokio::spawn(async move {
        load_one(
            &target,
            id(Audience::Store),
            snapshot_prefix,
            GatedRead { bytes: Cursor::new(snapshot), started: Some(started), wait },
        )
        .await
    });
    tokio::time::timeout(HANG_GUARD, notice).await.unwrap().unwrap();
    assert_eq!(
        b.read(|db| Ok::<_, DbError>(
            db.query_row("SELECT count(*) FROM notes", [], |r| r.get::<_, i64>(0))?
        ))
        .await
        .unwrap(),
        0
    );
    assert!(!query.is_marked_for_rerun());
    release.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(query.next_inline().await.expect("the live query answers").unwrap(), ["after"]);
    assert_eq!(query.runs().runs(), 2);
    assert!(!query.is_marked_for_rerun());
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn older_snapshots_cross_additions_but_not_breaking_schema_changes() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','old schema','')").await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    let b = b_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "notes", NOTES),
                coven_database_transactions::Migration::addition(
                    2,
                    "color",
                    "ALTER TABLE notes ADD COLUMN color TEXT DEFAULT 'blue'",
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    load(&b, Audience::Store, snapshot.clone()).await;
    assert_eq!(
        b.read(|db| Ok::<_, DbError>(db.query_row(
            "SELECT title,color FROM notes",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        )?))
        .await
        .unwrap(),
        ("old schema".into(), "blue".into())
    );
    b.close().await.unwrap();
    let b = b_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "notes", NOTES),
                coven_database_transactions::Migration::addition(
                    2,
                    "color",
                    "ALTER TABLE notes ADD COLUMN color TEXT DEFAULT 'blue'",
                ),
                coven_database_transactions::Migration::breaking(
                    3,
                    "rename",
                    "ALTER TABLE notes RENAME COLUMN title TO name",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    let before = contents(&b);
    assert!(matches!(
        load_one(&b, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
            .await,
        Err(coven_database_base::DbError::Snapshot(
            coven_database_base::SnapshotError::Schema { .. }
        ))
    ));
    assert_eq!(contents(&b), before);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn input_errors_and_panics_release_the_loading_transaction() {
    struct Refuse;
    impl std::io::Read for Refuse {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("read failed"))
        }
    }
    struct Panic;
    impl std::io::Read for Panic {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("reader panic")
        }
    }
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','keep','')").await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let before = contents(&db);
    assert!(matches!(
        load_one(&db, id(Audience::Store), snapshot.prefix, Refuse).await,
        Err(coven_database_base::DbError::Snapshot(coven_database_base::SnapshotError::Read(_)))
    ));
    assert_eq!(contents(&db), before);
    let clone = db.clone();
    assert!(tokio::spawn(async move {
        load_one(&clone, id(Audience::Store), frames(&clone, Audience::Store).await.prefix, Panic)
            .await
    })
    .await
    .unwrap_err()
    .is_panic());
    assert_eq!(contents(&db), before);
    sql(&db, "UPDATE notes SET title='still writable'").await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn an_empty_loaded_audience_still_limits_later_snapshot_reloads() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,value INTEGER NOT NULL)";
    let tables = || {
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience")]
    };
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(tables(), SCHEMA).await.unwrap();
    let b = b_store.schema(tables(), SCHEMA).await.unwrap();
    a_store.join_circle(&a, CircleId(uuid::Uuid::from_u128(10)));
    let circle = Audience::Circle(CircleId(uuid::Uuid::from_u128(10)));
    sql(&a, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store',1)")
        .await
        .unwrap();
    for audience in [Audience::Store, circle.clone()] {
        load(&b, audience.clone(), frames(&a, audience).await).await;
    }
    b.receive(records(&a)[0].clone().into()).await.unwrap();
    sql(&a, "UPDATE notes SET value=2").await.unwrap();
    b.receive(records(&a).remove(1).into()).await.unwrap();
    b.close().await.unwrap();
    let b = b_store.schema(tables(), SCHEMA).await.unwrap();
    let circle_prefix = frames(&b, circle.clone()).await;
    sql(&a,"UPDATE notes SET value=3; INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000002','00000000-0000-0000-0000-00000000000a',3)").await.unwrap();
    b.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &b,
            vec![frames(&a, Audience::Store).await.input(), circle_prefix.input()],
            vec![stream(&records(&a)[2])],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_eq!(b.applied_slot().await.unwrap(), 3);
    assert_eq!(frames(&b, circle.clone()).await, frames(&a, circle).await);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn reloading_keeps_uploaded_own_history_before_authoring_another() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','first','')").await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    sql(&db, "UPDATE notes SET title='second'").await.unwrap();
    let uploaded = records(&db);
    test_support::upload::empty_queue(&db);
    db.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &db,
            vec![(id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))],
            vec![stream(&uploaded[1])],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    sql(&db, "UPDATE notes SET title='third'").await.unwrap();
    assert_eq!(records(&db)[0].header.position.number, 3);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_for_a_snapshot_reader_keeps_the_writer_available() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','before','')").await.unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let snapshot_prefix = snapshot.prefix.clone();
    let snapshot = snapshot.concat();
    let mut readers = Vec::new();
    let mut releases = Vec::new();
    for _ in 0..4 {
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        releases.push(release);
        let reader = db.clone();
        readers.push(tokio::spawn(async move {
            let mut started = Some(started);
            reader
                .write_snapshot(
                    id(Audience::Store),
                    None,
                    |_| Ok(()),
                    move |_| {
                        if let Some(started) = started.take() {
                            started.send(()).unwrap();
                            wait.recv_timeout(HANG_GUARD).unwrap();
                        }
                        Ok::<_, std::convert::Infallible>(())
                    },
                )
                .await
                .unwrap();
        }));
        ready.await.unwrap();
    }
    let waiting = db.observe_next_reader_wait();
    let target = db.clone();
    let loading = tokio::spawn(async move {
        load_one(&target, id(Audience::Store), snapshot_prefix.clone(), Cursor::new(snapshot)).await
    });
    tokio::time::timeout(HANG_GUARD, waiting).await.unwrap().unwrap();
    let committed = tokio::time::timeout(
        HANG_GUARD,
        sql(&db, "UPDATE notes SET title='while readers are occupied'"),
    )
    .await;
    for release in releases {
        release.send(()).unwrap();
    }
    for reader in readers {
        reader.await.unwrap();
    }
    loading.await.unwrap().unwrap();
    db.close().await.unwrap();
    committed.expect("waiting for a reader must not hold the writer lock").unwrap();
}

#[tokio::test]
async fn replaying_waiting_files_keeps_every_queued_copy() {
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    test_support::apply_entry(&db).await;
    let empty = frames(&db, Audience::Store).await;
    let empty_prefix = empty.prefix.clone();
    let empty = empty.concat();
    stage(&db, b"first".to_vec(), true).await.unwrap();
    db.staged_write::<_, _, _, _, coven_database_base::DbError>(
        |batch| Ok(batch.put_file("files", b"second".to_vec(), coven_database_base::Place::Cloud)),
        |sql, file| {
            sql.execute("INSERT INTO files(id,file) VALUES('8',?1)", [file])?;
            Ok(())
        },
    )
    .await
    .unwrap();
    // Both files wait to upload, each from its own copy.
    let paths = owned_paths(&store);
    assert_eq!(paths.len(), 2);
    let mut bytes: Vec<_> = paths.iter().map(|path| std::fs::read(path).unwrap()).collect();
    bytes.sort();
    assert_eq!(bytes, [b"first".to_vec(), b"second".to_vec()]);
    let original = contents(&db);
    for _ in 0..2 {
        load_one(&db, id(Audience::Store), empty_prefix.clone(), Cursor::new(empty.clone()))
            .await
            .unwrap();
        assert_eq!(count(&db, "_coven_device_files"), 2);
        assert_eq!(owned_paths(&store), paths);
        assert_eq!(contents(&db)["_coven_uploads"], original["_coven_uploads"]);
    }
    db.close().await.unwrap();
}

/// A load replaces synced state only: this device's pending records,
/// journaled operations and cached files stay as they were (§16.1).
#[tokio::test]
async fn a_load_keeps_the_devices_pending_records_journals_and_cached_files() {
    use coven_database::FileDatabase;
    use coven_database_base::PendingValue;
    use coven_database_domains::NewOperation;
    use coven_foundation::files::FileName;
    let store = TestStore::new();
    let db = open(&store, Provenance::AppProvided).await;
    let file = stage(&db, vec![5; 3], true).await.unwrap();
    complete_uploads(&db).await;
    let file = db.file_ref(file).await.unwrap();
    FileDatabase::new(db.clone())
        .cache_range(&file, 0, 1, FileName::new("cached").unwrap(), vec![9; 20])
        .await
        .unwrap();
    db.record_pending(test_support::pending::Record::reload(Audience::Store)).await.unwrap();
    db.start_operation(NewOperation {
        kind: "journaled".into(),
        data: vec![1, 2, 3],
        started_by: "test".into(),
        pauses_writes: false,
    })
    .await
    .unwrap();
    let snapshot = frames(&db, Audience::Store).await;
    let kept = || {
        let all = contents(&db);
        ["_coven_pending", "_coven_operations", "_coven_cache", "_coven_cache_budgets"]
            .map(|table| all[table].clone())
    };
    let before = kept();
    for table in &before[..3] {
        assert_eq!(table.len(), 1);
    }
    load(&db, Audience::Store, snapshot).await;
    assert_eq!(kept(), before);
    db.close().await.unwrap();
}

/// A snapshot holds a deleted row's generations, so an edit of the old
/// generation that arrives after the load is taken out, not applied to the
/// row's new generation (§16.1).
#[tokio::test]
async fn a_late_edit_after_a_snapshot_load_revives_no_deleted_generation() {
    let ids = SequentialIds::new();
    let (a_store, c_store, b_store) =
        (TestStore::with_ids(&ids), TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let c = c_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','first','')").await.unwrap();
    c.receive(records(&a)[0].clone().into()).await.unwrap();
    sql(&c, "UPDATE notes SET title='late edit of the first generation'").await.unwrap();
    let late = records(&c).pop().unwrap();
    sql(&a, "DELETE FROM notes").await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','second generation','')").await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    load(&b, Audience::Store, snapshot).await;
    b.receive(late.into()).await.unwrap();
    let title = |db: &StoreDatabase| {
        db.inspect_writer(|sql, _| {
            sql.query("SELECT title FROM notes", [], |r| r.get::<_, String>(0)).unwrap()
        })
    };
    assert_eq!(title(&b), ["second generation"]);
    assert_eq!(title(&b), title(&a));
    assert_eq!(b.lost_values().await.unwrap().len(), 1);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_snapshot_removing_a_queued_files_row_keeps_its_upload_source() {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let other = TestStore::with_ids(&ids);
    let source = open(&other, Provenance::AppProvided).await;
    let db = open(&store, Provenance::AppProvided).await;
    stage(&db, b"keep until commit".to_vec(), true).await.unwrap();
    source.receive(records(&db)[0].clone().into()).await.unwrap();
    sql(&source, "DELETE FROM files").await.unwrap();
    let empty = frames(&source, Audience::Store).await;
    let empty_prefix = empty.prefix.clone();
    let empty = empty.concat();
    test_support::upload::empty_queue(&db);
    let paths = owned_paths(&store);
    let before = contents(&db);
    let truncated = empty[..empty.len() - 1].to_vec();
    assert!(load_one(&db, id(Audience::Store), empty_prefix.clone(), Cursor::new(truncated))
        .await
        .is_err());
    assert_eq!(contents(&db), before);
    assert_eq!(std::fs::read(&paths[0]).unwrap(), b"keep until commit");
    load_one(&db, id(Audience::Store), empty_prefix.clone(), Cursor::new(empty)).await.unwrap();
    assert_eq!(count(&db, "files"), 0);
    assert_eq!(count(&db, "_coven_file_uploads"), 1);
    assert_eq!(owned_paths(&store), paths);
    complete_uploads(&db).await;
    db.test_past_every_reset().await;
    assert_eq!(count(&db, "_coven_device_files"), 0);
    assert_eq!(count(&db, "_coven_file_removals"), 0);
    assert!(owned_paths(&store).is_empty());
    db.close().await.unwrap();
    source.close().await.unwrap();
}

async fn a_waiting_change_replays_after_its_missing_own_predecessor(
    uploaded_sql: &'static str,
    waiting_sql: &'static str,
) {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','first','')").await.unwrap();
    let old = frames(&db, Audience::Store).await;
    let old_prefix = old.prefix.clone();
    let old = old.concat();
    sql(&db, uploaded_sql).await.unwrap();
    let missing = records(&db).pop().unwrap();
    let ready = frames(&db, Audience::Store).await;
    let ready_prefix = ready.prefix.clone();
    let ready = ready.concat();
    test_support::upload::empty_queue(&db);
    sql(&db, waiting_sql).await.unwrap();
    let waiting = records(&db);
    let expected = test_support::data(&db, Audience::Store);
    for _ in 0..2 {
        db.load_snapshots::<test_support::pending::Record, _>(
            test_support::reload(
                &db,
                vec![(id(Audience::Store), old_prefix.clone(), Cursor::new(old.clone()))],
                vec![stream(&missing)],
                std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
            )
            .await,
            None,
        )
        .await
        .unwrap();
        assert_eq!(records(&db), waiting);
    }
    assert_eq!(test_support::data(&db, Audience::Store), expected);
    load_one(&db, id(Audience::Store), ready_prefix.clone(), Cursor::new(ready)).await.unwrap();
    assert_eq!(test_support::data(&db, Audience::Store), expected);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_waiting_change_replays_after_its_missing_own_predecessor;
    a_waiting_update_replays_after_its_missing_own_update(
        "UPDATE notes SET title='second'",
        "UPDATE notes SET title='waiting'"
    );
    a_waiting_insert_replays_after_its_missing_own_delete(
        "DELETE FROM notes",
        "INSERT INTO notes VALUES('n','waiting','')"
    );
}

#[tokio::test]
async fn an_edit_after_reload_reads_the_generation_from_the_newer_snapshot() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    let circle = Audience::Circle(CircleId(uuid::Uuid::from_u128(10)));
    test_support::apply_entry(&a).await;
    let empty = frames(&a, circle.clone()).await;
    let empty_prefix = empty.prefix.clone();
    let empty = empty.concat();
    sql(&a, "INSERT INTO notes VALUES('n','born after circle snapshot','')").await.unwrap();
    b.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &b,
            vec![
                (id(circle), empty_prefix.clone(), Cursor::new(empty)),
                frames(&a, Audience::Store).await.input(),
            ],
            vec![stream(&records(&a)[0])],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    sql(&b, "UPDATE notes SET title='edited after reload'").await.unwrap();
    let edited = records(&b).pop().unwrap();
    assert_eq!(edited.header.read_through, 2);
    a.receive(edited.into()).await.unwrap();
    assert_eq!(frames(&b, Audience::Store).await, frames(&a, Audience::Store).await);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}
