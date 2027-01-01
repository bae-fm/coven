//! Loads of an empty library, which read their snapshots in the file that
//! staging writes (§16.2).

use super::AttachRefusal;
use crate::database::input_database::staging::LoadStagings;
use crate::test_support::library::{assert_rules_settled, publish, recorded, Held};
use crate::test_support::snapshots::{
    decode, edit_cells, encode, file_after, frames, load_source, stage_files, SnapshotFrames,
};
use crate::test_support::{
    assert_no_staging, count, data, sql, staging_files, MadeStores, TestStore,
};
use crate::test_utils::TestAuthorship;
use crate::{DatabaseBuilder, SnapshotStaging, StagedDamage, StoreDatabase};
use coven_database_base::snapshot_error::{SnapshotError, StagedDigest};
use coven_database_base::{DbError, Fill, RowIdentity, SyncedTable};
use coven_database_domains::sql::sql_functions::{Determinism, SqlFunctions};
use coven_database_transactions::{Migration, SnapshotSource};
use coven_format::value::Value;
use coven_foundation::clock::{FixedClock, HANG_GUARD};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::sync::{mpsc, Arc};
use std::time::{Duration, UNIX_EPOCH};

/// People, with what a load works out of a row's cells: a CHECK and a
/// generated column that call the app's functions, a column with the app's
/// collation, and a default. A trigger counts the names of each first letter,
/// and [`INITIALS`] stands in for it. A team is part of another one.
const SCHEMA: &str = "
CREATE TABLE people(id TEXT NOT NULL PRIMARY KEY,
  name TEXT NOT NULL COLLATE reversed,
  age INTEGER NOT NULL CHECK(grown(age)),
  shout TEXT GENERATED ALWAYS AS (loud(name)) STORED,
  stars INTEGER NOT NULL DEFAULT 3);
CREATE TABLE teams(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL,
  part_of TEXT REFERENCES teams(id) ON DELETE CASCADE, UNIQUE(part_of,name));
CREATE INDEX people_name ON people(name);
CREATE TABLE initials(letter TEXT NOT NULL PRIMARY KEY, people INTEGER NOT NULL) WITHOUT ROWID;
CREATE TRIGGER people_initials AFTER INSERT ON people BEGIN
  INSERT INTO initials VALUES(substr(new.name,1,1),1)
    ON CONFLICT(letter) DO UPDATE SET people=people+1;
END;";

const INITIALS: Fill = Fill {
    name: "initials",
    triggers: &["people_initials"],
    tables: &["initials"],
    sql: "DELETE FROM initials;
          INSERT INTO initials SELECT substr(name,1,1) AS letter,count(*) FROM people GROUP BY letter COLLATE BINARY",
};

fn functions() -> SqlFunctions {
    let version = Determinism::Deterministic { version: 1 };
    SqlFunctions::default()
        .scalar("grown", 1, version, |arguments| Ok(i64::from(arguments.get::<i64>(0)? >= 18)))
        .scalar("loud", 1, version, |arguments| Ok(arguments.get::<String>(0)?.to_uppercase()))
        .collation("reversed", 1, |left: &str, right: &str| right.cmp(left))
}

fn builder(store: &TestStore) -> DatabaseBuilder {
    let tables = ["people", "teams"].map(|table| SyncedTable::new(table, RowIdentity::SharedKey));
    store
        .builder(tables.to_vec(), vec![Migration::addition(1, "people", SCHEMA)])
        .sql_functions(functions())
        .fill(INITIALS)
}

/// Open `store`'s library. Its writes have one time, and its loads fill their
/// tables without indexes and with the fill, however few rows they bring.
async fn open(store: &TestStore) -> StoreDatabase {
    let db = builder(store)
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1_700_000_000))))
        .id_source(Arc::new(SequentialIds::new()))
        .open()
        .await
        .unwrap();
    db.inspect_writer(|db, _| db.test_fill_without_indexes_from(1));
    db
}

/// An empty library, and the two files of another device's snapshot: the
/// whole one, and one of an edit, a deletion and a new row after it. A cell of
/// the first person is missing, whose column takes its default.
async fn fixture() -> (TestStore, StoreDatabase, Vec<SnapshotFrames>) {
    static MADE: MadeStores<1, Vec<SnapshotFrames>> = MadeStores::new();
    let ids = SequentialIds::new();
    let ([store], files) = MADE
        .copy(&ids, async |[empty]| {
            let store = TestStore::with_ids(&ids);
            let source = open(&store).await;
            sql(
                &source,
                "INSERT INTO people(id,name,age) VALUES('a','ann',50),('b','bo',40),
                   ('c','cy',30),('d','dee',20);
                 INSERT INTO teams VALUES('1','all',NULL),('2','red','1'),('3','old','2'),('4','new','3')",
            )
            .await
            .unwrap();
            publish(&source, &[&source]).await;
            let whole = file_after(&source, 0, 1).await;
            sql(
                &source,
                "UPDATE people SET name='abe' WHERE id='b'; DELETE FROM people WHERE id='d';
                 INSERT INTO people(id,name,age,stars) VALUES('e','eve',18,5);
                 DELETE FROM teams WHERE id='3'; INSERT INTO teams VALUES('5','blue','2')",
            )
            .await
            .unwrap();
            publish(&source, &[&source]).await;
            let next = file_after(&source, whole.prefix.through, 2).await;
            source.close().await.unwrap();
            let (header, mut records) = decode(&whole);
            edit_cells(
                &mut records,
                |row| row.key == crate::test_support::text_key("a"),
                |cells| drop(cells.remove("stars").unwrap()),
            );
            ([open(empty).await], vec![encode(header, records), next])
        })
        .await;
    let db = open(&store).await;
    (store, db, files)
}

/// Begin a load that stages in temporary tables, as one of a library with rows
/// does.
fn in_temporary_tables(db: &StoreDatabase) -> LoadStagings {
    LoadStagings { database: db.clone(), load: None }
}

async fn load(
    db: &StoreDatabase,
    source: SnapshotSource<SnapshotStaging>,
    files: &[SnapshotFrames],
) -> Result<(), DbError> {
    let through = files.iter().map(|file| file.prefix.through).max().unwrap();
    load_source(db, source, through, Arc::new(TestAuthorship)).await
}

/// How a load gets the staged rows.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// The writer reads them in the file.
    File,
    /// The writer's copies come from the file, which the locked device
    /// refuses to open again.
    Locked,
    /// The writer's copies come from temporary tables.
    Temporary,
}

/// A load of `count` files gives one library wherever it reads the staged
/// rows. Of one file, the app's tables and coven's are the same. Rows of several
/// have local ids in another order, and are the same rows.
async fn each_form_gives_one_library(count: usize) {
    let mut libraries = Vec::new();
    for form in [Form::File, Form::Locked, Form::Temporary] {
        let (store, db, files) = fixture().await;
        let files = &files[..count];
        let begun = match form {
            Form::File | Form::Locked => db.begin_load().await.unwrap(),
            Form::Temporary => in_temporary_tables(&db),
        };
        let source = stage_files(&begun, files).await.unwrap();
        let staged_in_files = usize::from(!matches!(form, Form::Temporary));
        assert_eq!(staging_files(&store.directory()).len(), staged_in_files, "{form:?}");
        if matches!(form, Form::Locked) {
            db.refuse_next_attach(AttachRefusal::DeviceLocked).await.unwrap();
        }
        load(&db, source, files).await.unwrap();
        assert_no_staging(&db).await;
        assert_rules_settled(&db);
        let shown: Vec<(String, String, i64)> = db.inspect_writer(|db, _| {
            db.query("SELECT id,shout,stars FROM people ORDER BY id", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap()
        });
        let shown: Vec<_> =
            shown.iter().map(|(id, shout, stars)| (&**id, &**shout, *stars)).collect();
        let expected: &[_] = match count {
            1 => &[("a", "ANN", 3), ("b", "BO", 3), ("c", "CY", 3), ("d", "DEE", 3)],
            _ => &[("a", "ANN", 3), ("b", "ABE", 3), ("c", "CY", 3), ("e", "EVE", 5)],
        };
        assert_eq!(shown, expected, "{form:?}");
        let written = frames(&db, Audience::Store).await;
        libraries.push((Held::of(&db), recorded(&db), data(&db, Audience::Store), written));
        db.close().await.unwrap();
    }
    let (held, recorded, data, written) = &libraries[0];
    for other in &libraries[1..] {
        match count {
            1 => held.assert_same(&other.0),
            _ => {
                let tables = ["people", "teams", "initials"];
                assert_eq!(held.rows(&tables), other.0.rows(&tables));
            }
        }
        assert_eq!((recorded, data, written), (&other.1, &other.2, &other.3));
    }
}

coven_foundation::test_cases! {
    tokio::test;
    each_form_gives_one_library;
    each_form_of_a_load_gives_one_library_of_one_file(1);
    each_form_of_a_load_gives_one_library_of_several_files(2);
}

/// The app writes a row once a load of its empty library has staged. The load
/// then gives what one gives whose library had the row before it staged.
#[tokio::test]
async fn a_row_written_after_staging_loads_as_one_written_before_it() {
    const ROW: &str = "INSERT INTO people(id,name,age) VALUES('mine','zoe',60)";
    let mut libraries = Vec::new();
    for before in [true, false] {
        let (store, db, files) = fixture().await;
        if before {
            sql(&db, ROW).await.unwrap();
        }
        let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
        assert_eq!(staging_files(&store.directory()).is_empty(), before);
        if !before {
            sql(&db, ROW).await.unwrap();
        }
        load(&db, source, &files).await.unwrap();
        assert_no_staging(&db).await;
        assert_eq!(count(&db, "people"), 5);
        libraries.push(Held::of(&db));
        db.close().await.unwrap();
    }
    assert_eq!(libraries[0], libraries[1]);
}

/// The app's write waits for no batch of a staging: here the staging's
/// connection is in a batch's transaction until the write has committed.
#[tokio::test]
async fn a_write_waits_for_no_batch_of_a_staging() {
    let (_store, db, files) = fixture().await;
    let staged = stage_files(&db.begin_load().await.unwrap(), &files[..1]).await.unwrap();
    let (began, begun) = mpsc::channel();
    let (written, end) = mpsc::channel::<()>();
    let staging = db.clone();
    let batch = tokio::spawn(async move {
        staging
            .call(move |inner| {
                let load = *inner.inputs.files.loads.lock().unwrap().keys().next().unwrap();
                inner.inputs.on_staging(Some(load), |db| {
                    db.execute("UPDATE _coven_staged_records SET position=position", [])?;
                    began.send(()).unwrap();
                    end.recv_timeout(HANG_GUARD).expect("the write commits in the batch");
                    Ok(())
                })
            })
            .await
    });
    tokio::task::spawn_blocking(move || begun.recv_timeout(HANG_GUARD)).await.unwrap().unwrap();
    sql(&db, "INSERT INTO people(id,name,age) VALUES('mine','zoe',60)").await.unwrap();
    written.send(()).unwrap();
    batch.await.unwrap().unwrap();
    load(&db, staged, &files[..1]).await.unwrap();
    assert_eq!(count(&db, "people"), 5);
    db.close().await.unwrap();
}

/// A load that reads the records through the connection that staged them has
/// committed by the time that connection's transaction ends. That end fails here,
/// and the load succeeds.
#[tokio::test]
async fn a_load_that_committed_succeeds_though_its_staging_transaction_cant_end() {
    let (_store, db, files) = fixture().await;
    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    sql(&db, "INSERT INTO people(id,name,age) VALUES('mine','zoe',60)").await.unwrap();
    db.call(|inner| {
        let load = *inner.inputs.files.loads.lock().unwrap().keys().next().unwrap();
        inner.inputs.files.with(load, |file| {
            file.with(|db| {
                db.refuse_transaction_end(true);
                Ok(())
            })
        })
    })
    .await
    .unwrap();
    load(&db, source, &files).await.unwrap();
    assert_eq!(count(&db, "people"), 5);
    assert_no_staging(&db).await;
    db.close().await.unwrap();
}

/// A file that the writer can't attach, on a device that isn't locked, fails
/// the load. The next load works.
#[tokio::test]
async fn an_attach_that_fails_fails_the_load() {
    let (_store, db, files) = fixture().await;
    let before = Held::of(&db);
    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    db.refuse_next_attach(AttachRefusal::Other).await.unwrap();
    let error = load(&db, source, &files).await.unwrap_err();
    assert!(matches!(error, DbError::Sqlite(_)), "{error:?}");
    assert_no_staging(&db).await;
    assert_eq!(Held::of(&db), before);
    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    load(&db, source, &files).await.unwrap();
    assert_eq!(count(&db, "people"), 4);
    db.close().await.unwrap();
}

/// A refused file has one digest in a staging file and in temporary tables,
/// beside another file or alone, so either staging confirms what the other
/// refused (§19.1). Here the older file has a name that SQLite stores as
/// another value, and the newer one replaces a row of it.
#[tokio::test]
async fn a_refused_file_has_one_digest_in_both_forms() {
    let (_store, db, mut files) = fixture().await;
    let (header, mut records) = decode(&files[0]);
    edit_cells(
        &mut records,
        |row| row.key == crate::test_support::text_key("a"),
        |cells| cells.get_mut("name").unwrap().value.value = Value::Integer(1),
    );
    files[0] = encode(header.clone(), records);
    let mut digests: Vec<StagedDigest> = Vec::new();
    for begun in [db.begin_load().await.unwrap(), in_temporary_tables(&db)] {
        let SnapshotSource::Stored { files: alone, .. } =
            stage_files(&begun, &files[..1]).await.unwrap()
        else {
            unreachable!("the files are staged")
        };
        for file in alone {
            digests.push(file.input.digest().await.unwrap());
            file.input.discard().await.unwrap();
        }
        let source = stage_files(&begun, &files).await.unwrap();
        match load(&db, source, &files).await {
            Err(DbError::Snapshot(SnapshotError::Body { snapshot, staged, .. })) => {
                assert_eq!(snapshot, header.id);
                digests.push(staged.expect("a refused load has its file's digest"));
            }
            other => panic!("the load refuses the older file, and gave {other:?}"),
        }
        assert_no_staging(&db).await;
    }
    assert!(digests.iter().all(|digest| *digest == digests[0]), "{digests:?}");
    db.close().await.unwrap();
}

/// A verdict that changed on this device's disk since staging worked it out is
/// no record of the snapshot: the load reports the disk, not the snapshot.
#[tokio::test]
async fn a_changed_verdict_is_damage_to_this_device() {
    let (_store, db, files) = fixture().await;
    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    db.damage_next_staged_read(StagedDamage::Verdict).await.unwrap();
    let error = load(&db, source, &files).await.unwrap_err();
    assert!(matches!(error, DbError::DamagedDatabase), "{error:?}");
    assert_eq!(count(&db, "people"), 0);
    assert_no_staging(&db).await;
    db.close().await.unwrap();
}

/// A load's file goes with the last of its stagings that no load took, and the
/// writer never has it.
#[tokio::test]
async fn the_last_staging_that_no_load_took_deletes_the_file() {
    let (store, db, files) = fixture().await;
    let begun = db.begin_load().await.unwrap();
    assert_eq!(staging_files(&store.directory()), [""; 0]);
    let SnapshotSource::Stored { files: staged, .. } = stage_files(&begun, &files).await.unwrap()
    else {
        unreachable!("the files are staged")
    };
    let [first, second]: [_; 2] = staged.try_into().ok().unwrap();
    assert_eq!(staging_files(&store.directory()).len(), 1);
    first.input.discard().await.unwrap();
    assert_eq!(staging_files(&store.directory()).len(), 1);
    drop(second);
    tokio::time::timeout(HANG_GUARD, db.abandoned_stagings_removed()).await.unwrap();
    assert_no_staging(&db).await;
    db.close().await.unwrap();
}

/// Closing the store deletes the files of its stagings: one that its caller
/// dropped at once before, one that is still there, and one whose batch had a
/// caller that stopped waiting.
#[tokio::test]
async fn closing_the_store_deletes_its_staging_files() {
    let (store, db, files) = fixture().await;
    let kept = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    let dropped = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    let (id, prefix, _) = files[0].input();
    let load = db.begin_load().await.unwrap();
    let mut cancelled = load.stage_snapshot(id, prefix).await.unwrap();
    {
        let mut batch = Box::pin(cancelled.stage(files[0].concat()));
        tokio::select! {
            biased;
            _ = batch.as_mut() => {}
            () = std::future::ready(()) => {}
        }
    }
    assert_eq!(staging_files(&store.directory()).len(), 3);
    drop((dropped, cancelled));
    db.close().await.unwrap();
    assert_eq!(staging_files(&store.directory()), [""; 0]);
    drop(kept);
}

/// A staging file that could not be deleted fails no load that committed, and
/// is beside the failure of one that didn't. It stops no later load of the open
/// store. An open that only reads leaves it, and one that writes deletes it.
#[tokio::test]
async fn a_staging_file_that_stays_goes_with_the_next_open_that_writes() {
    let (store, db, files) = fixture().await;
    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    db.damage_next_staged_read(StagedDamage::Row).await.unwrap();
    db.fail_next_staging_removal().await.unwrap();
    let error = load(&db, source, &files).await.unwrap_err();
    let DbError::StagingCleanup { operation, .. } = error else {
        panic!("the load reports the file that stayed, and gave {error:?}")
    };
    assert!(matches!(*operation, DbError::DamagedDatabase), "{operation:?}");
    assert_eq!(staging_files(&store.directory()).len(), 1);

    let source = stage_files(&db.begin_load().await.unwrap(), &files).await.unwrap();
    assert_eq!(staging_files(&store.directory()).len(), 2);
    db.fail_next_staging_removal().await.unwrap();
    load(&db, source, &files).await.unwrap();
    assert_eq!(count(&db, "people"), 4);
    db.close().await.unwrap();

    let left = staging_files(&store.directory());
    assert_eq!(left.len(), 2);
    let reading = builder(&store).open_read_only().await.unwrap();
    assert_eq!(staging_files(&store.directory()), left);
    reading.close().await.unwrap();
    let db = open(&store).await;
    assert_no_staging(&db).await;
    assert_eq!(count(&db, "people"), 4);
    db.close().await.unwrap();
}

/// One load reads the stagings that were begun for it, whose file the writer
/// attaches.
#[tokio::test]
async fn stagings_of_two_loads_do_not_load_together() {
    let (_store, db, files) = fixture().await;
    let mut staged = Vec::new();
    for file in &files {
        let begun = db.begin_load().await.unwrap();
        let SnapshotSource::Stored { files, .. } =
            stage_files(&begun, std::slice::from_ref(file)).await.unwrap()
        else {
            unreachable!("the file is staged")
        };
        staged.extend(files);
    }
    let source = SnapshotSource::Stored { audience: Audience::Store, files: staged };
    let error = load(&db, source, &files).await.unwrap_err();
    assert!(matches!(error, DbError::Invariant { .. }), "{error:?}");
    assert_no_staging(&db).await;
    db.close().await.unwrap();
}
