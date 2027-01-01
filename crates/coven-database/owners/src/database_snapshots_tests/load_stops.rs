//! A process that stops in a load leaves the store with the rows it had
//! before the load or the rows of the whole load, and the next load works
//! (§16.5). A child process loads into the store a test made and ends itself
//! with `abort` at a point, with no unwinding; the test opens the store again
//! and compares everything it holds.

use crate::test_support::library::{self, Held};
use crate::test_support::snapshots::{frames, prefix, SnapshotFrames};
use crate::test_support::{assert_no_staging, staging_files, MadeStores, TestStore};
use crate::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::{SnapshotReload, SnapshotSource};
use coven_foundation::files::{StoreDir, StoreDirectories};
use coven_foundation::id_source::{CircleId, SequentialIds};
use coven_merge::Audience;
use sqlive::CommitPoint;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Where the child process ends itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    /// With half of the last snapshot's body staged.
    MidStaging,
    /// With every snapshot staged and nothing installed.
    Staged,
    /// Inside the load, at the named point the writer passes whose name
    /// starts with this.
    At(&'static str),
    /// Just before the store's COMMIT.
    BeforeCommit,
    /// Between the store's COMMIT and the input connection's.
    BetweenCommits,
    /// After the load returned.
    Loaded,
}

impl Stop {
    /// Whether the load had committed when the process stopped.
    pub(crate) fn landed(self) -> bool {
        matches!(self, Self::BetweenCommits | Self::Loaded)
    }
}

/// The directory a test and its child process share, and the child's part in
/// it.
pub(crate) struct Report(PathBuf);

/// The environment names of the directory and of what the child does.
const DIRECTORY: &str = "COVEN_LOAD_STOP_DIRECTORY";
const CHILD: &str = "COVEN_LOAD_STOP_CHILD";

impl Report {
    /// The report of the child process running now, and what it is to do;
    /// `None` in an ordinary run of the tests.
    pub(crate) fn of_child() -> Option<(Self, String)> {
        let directory = std::env::var_os(DIRECTORY)?;
        Some((Self(directory.into()), std::env::var(CHILD).unwrap()))
    }

    /// Run the test `test` of this program in a child process, which is to do
    /// `what`, and check that it ended itself where it was to stop.
    pub(crate) fn run_child(directory: &Path, test: &str, what: &str) -> Self {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(DIRECTORY, directory)
            .env(CHILD, what)
            // The child drops nothing, so its temporary folders go where its
            // parent's removal takes them.
            .env("TMPDIR", directory)
            .env("TMP", directory)
            .env("TEMP", directory)
            .output()
            .unwrap();
        let report = Self(directory.into());
        assert!(
            !output.status.success() && report.0.join("reached").exists(),
            "{what}: the child didn't end at its point: {}\n{}{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        report
    }

    pub(crate) fn write(&self, name: &str, contents: impl AsRef<[u8]>) {
        std::fs::write(self.0.join(name), contents).unwrap();
    }

    pub(crate) fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.0.join(name)).unwrap()
    }

    /// End this process here, as a crash does.
    fn end(&self) -> ! {
        self.write("reached", "");
        std::process::abort()
    }

    /// End this process where `stop` is, a point of `db`'s writer. Stops that
    /// are the caller's own steps are `at`'s.
    pub(crate) fn stop_in(&self, db: &StoreDatabase, stop: Stop) {
        let report = Self(self.0.clone());
        db.inspect_writer(|writer, _| {
            // Few rows, so every table goes without its indexes.
            writer.test_fill_without_indexes_from(1);
            match stop {
                Stop::At(point) => writer.on_test_point(move |_, name| {
                    if name.starts_with(point) {
                        report.end()
                    }
                }),
                Stop::BeforeCommit | Stop::BetweenCommits => {
                    writer.on_commit_point(move |passed| {
                        let stops = match stop {
                            Stop::BeforeCommit => CommitPoint::Judged,
                            _ => CommitPoint::Committed,
                        };
                        if passed == stops {
                            report.end()
                        }
                    })
                }
                Stop::MidStaging | Stop::Staged | Stop::Loaded => {}
            }
        });
    }

    /// End this process if `stop` is the step `here` of the caller's.
    pub(crate) fn at(&self, stop: Stop, here: Stop) {
        if stop == here {
            self.end()
        }
    }
}

const GARDEN: CircleId = CircleId(uuid::Uuid::from_u128(10));

const NOTES: &str =
    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT NOT NULL);
CREATE INDEX notes_title ON notes(title);
CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, name TEXT NOT NULL);
CREATE INDEX tags_name ON tags(name);";

/// The load under test.
#[derive(Clone, Copy, Debug)]
enum Case {
    /// A new device's first load.
    First,
    /// A reload over a store that has rows and queued writes, which advances
    /// the operation that asked for it.
    Reload,
    /// A load of two audiences.
    TwoAudiences,
}

impl Case {
    const ALL: [Self; 3] = [Self::First, Self::Reload, Self::TwoAudiences];

    /// The tables of the app.
    fn tables(self) -> &'static [&'static str] {
        match self {
            Self::First | Self::Reload => &library::TABLES,
            Self::TwoAudiences => &["notes", "tags"],
        }
    }

    fn builder(self, directory: StoreDir) -> crate::DatabaseBuilder {
        let (tables, schema) = match self {
            Self::First | Self::Reload => (library::library(), library::LIBRARY),
            Self::TwoAudiences => (
                ["notes", "tags"]
                    .map(|table| {
                        SyncedTable::new(table, RowIdentity::IndependentUuid)
                            .audience_column("audience")
                    })
                    .to_vec(),
                NOTES,
            ),
        };
        crate::DatabaseBuilder::new(directory, crate::test_utils::BUILD)
            .synced_tables(tables)
            .migrations(vec![coven_database_transactions::Migration::addition(1, "schema", schema)])
    }

    async fn open(self, directory: StoreDir) -> StoreDatabase {
        self.builder(directory).open().await.unwrap()
    }
}

/// Run `statements` as one of the app's writes.
async fn sql(db: &StoreDatabase, statements: impl Into<String>) {
    let statements = statements.into();
    db.write(move |context| {
        context.execute_batch(&statements)?;
        Ok::<_, coven_database_base::DbError>(())
    })
    .await
    .unwrap();
}

/// The release with id `release` and its track, as `case`'s library names
/// them.
fn release(release: u32) -> String {
    format!(
        "INSERT INTO releases VALUES('r{release}','title {release}',1,2);
         INSERT INTO tracks(id,release_id,position,title,cover)
         VALUES('t{release}','r{release}',1,'song {release}','r{release}');
         INSERT INTO files VALUES('f{release}','t{release}','path {release}',{release})"
    )
}

/// A note and a tag of `audience`.
fn note(number: u32, audience: &Audience) -> String {
    let id = format!("00000000-0000-4000-8000-0000000000{number:02}");
    format!(
        "INSERT INTO notes VALUES('{id}','{audience}','note {number}');
         INSERT INTO tags VALUES('{id}','{audience}','tag {number}')"
    )
}

/// The snapshots `case` loads into `target`, which holds what it holds before
/// that load.
async fn prepare(case: Case, ids: &SequentialIds, target: &TestStore) -> Vec<SnapshotFrames> {
    let source_store = TestStore::with_ids(ids);
    let source = case.open(source_store.directory()).await;
    let db = case.open(target.directory()).await;
    for store in [&source, &db] {
        TestStore::register(store, source_store.device(), 1);
        TestStore::register(store, target.device(), 1);
    }
    let snapshots = match case {
        Case::First => {
            for n in 1..=3 {
                sql(&source, release(n)).await;
            }
            vec![frames(&source, Audience::Store).await]
        }
        Case::Reload => {
            sql(&source, release(1)).await;
            let early = frames(&source, Audience::Store).await;
            load(&db, std::slice::from_ref(&early), None).await;
            // The device's own writes, which wait to be sent.
            sql(&db, release(9)).await;
            sql(&db, "UPDATE releases SET title='mine' WHERE id='r1'").await;
            for n in 2..=4 {
                sql(&source, release(n)).await;
            }
            sql(&source, "UPDATE tracks SET title='theirs' WHERE id='t1'").await;
            db.start_operation(coven_database_domains::NewOperation {
                kind: "test".into(),
                data: b"selected".to_vec(),
                started_by: "test".into(),
                pauses_writes: false,
            })
            .await
            .unwrap();
            vec![frames(&source, Audience::Store).await]
        }
        Case::TwoAudiences => {
            let garden = Audience::Circle(GARDEN);
            source_store.join_circle(&source, GARDEN);
            target.join_circle(&db, GARDEN);
            for n in 1..=2 {
                sql(&source, note(n, &Audience::Store)).await;
                sql(&source, note(n + 10, &garden)).await;
            }
            vec![frames(&source, Audience::Store).await, frames(&source, garden).await]
        }
    };
    source.close().await.unwrap();
    db.close().await.unwrap();
    snapshots
}

/// Stage `snapshots` and load them into `db`. With `stop`, end the process
/// where it says.
async fn load(db: &StoreDatabase, snapshots: &[SnapshotFrames], stop: Option<(&Report, Stop)>) {
    let load = db.begin_load().await.unwrap();
    let mut sources = Vec::new();
    for (index, snapshot) in snapshots.iter().enumerate() {
        let (id, prefix, _) = snapshot.input();
        let mut staging = load.stage_snapshot(id.clone(), prefix).await.unwrap();
        let body = snapshot.concat();
        let (first, rest) = body.split_at(body.len() / 2);
        staging.stage(first.to_vec()).await.unwrap();
        if let Some((report, stop)) = stop {
            if index + 1 == snapshots.len() {
                report.at(stop, Stop::MidStaging);
            }
        }
        staging.stage(rest.to_vec()).await.unwrap();
        staging.finish().await.unwrap();
        sources.push(SnapshotSource::file(id, staging));
    }
    if let Some((report, stop)) = stop {
        report.at(stop, Stop::Staged);
        report.stop_in(db, stop);
    }
    // The operation that asked for the load, where one did.
    let operation = db.first_operation("test").await.unwrap().map(|record| {
        coven_database_domains::OperationUpdate {
            id: record.id,
            previous: record.last_step,
            last_step: record.last_step + 1,
            data: b"installed".to_vec(),
        }
    });
    let state = db.store_state().await.unwrap();
    let member = crate::test_support::member(1);
    db.load_snapshots::<crate::test_support::pending::Record, std::io::Empty>(
        SnapshotReload {
            target: snapshots.iter().map(|snapshot| snapshot.prefix.through).max().unwrap(),
            snapshots: sources,
            slots: vec![],
            reads: state.readable_circles(&member),
            not_left: state.readable_circles(&member),
            state,
            roles: Vec::new(),
            cutoffs: vec![],
            provider_access: Vec::new(),
            boundaries: vec![],
            operation,
            rebuilds: Vec::new(),
            member,
            authorship: std::sync::Arc::new(crate::test_utils::TestAuthorship),
        },
        None,
    )
    .await
    .unwrap();
    if let Some((report, stop)) = stop {
        report.at(stop, Stop::Loaded);
    }
}

/// Write `snapshot` for the child process: its last slot, its audience and its
/// frames.
fn hand_over(report: &Report, index: usize, snapshot: &SnapshotFrames) {
    let mut bytes = snapshot.prefix.through.to_be_bytes().to_vec();
    bytes.push(u8::from(snapshot.prefix.audience != Audience::Store));
    for frame in &snapshot.frames {
        bytes.extend((frame.len() as u64).to_be_bytes());
        bytes.extend(frame);
    }
    report.write(&format!("snapshot-{index}"), bytes);
}

/// The snapshots that `hand_over` wrote.
fn handed_over(report: &Report) -> Vec<SnapshotFrames> {
    let mut snapshots = Vec::new();
    while let Ok(bytes) = std::fs::read(report.0.join(format!("snapshot-{}", snapshots.len()))) {
        let number = |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap());
        let audience = match bytes[8] {
            0 => Audience::Store,
            _ => Audience::Circle(GARDEN),
        };
        let through = number(0);
        let mut frames = Vec::new();
        let mut at = 9;
        while at < bytes.len() {
            let length = number(at) as usize;
            frames.push(bytes[at + 8..at + 8 + length].to_vec());
            at += 8 + length;
        }
        let header = coven_format::snapshot::SnapshotDecoder::start(
            &frames[0],
            &unchecked(through, audience),
        )
        .unwrap()
        .header()
        .clone();
        snapshots.push(SnapshotFrames { prefix: prefix(&header), frames });
    }
    snapshots
}

/// The prefix of a test's ordinary snapshot, a whole file.
fn unchecked(
    through: u64,
    audience: Audience,
) -> coven_format::sealed_snapshot::SnapshotObjectPrefix {
    coven_format::sealed_snapshot::SnapshotObjectPrefix {
        audience,
        key: coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(1)),
        after: 0,
        through,
        purpose: coven_format::sequence::Purpose::Ordinary,
    }
}

/// The store whose database is at `database`.
pub(crate) fn directory_at(database: &Path) -> StoreDir {
    let layout = database.parent().unwrap().parent().unwrap().parent().unwrap();
    StoreDirectories::new(layout.to_owned(), coven_foundation::task::HeardBugs::shared())
        .store_dir(&crate::test_support::store_id())
}

/// The child process: the load into the store its parent made.
#[tokio::test]
async fn child() {
    let Some((report, what)) = Report::of_child() else {
        return;
    };
    let mut words = what.split_whitespace();
    let case = Case::ALL[words.next().unwrap().parse::<usize>().unwrap()];
    let stop = STOPS[words.next().unwrap().parse::<usize>().unwrap()];
    let database = PathBuf::from(report.read("database"));
    let db = case.open(directory_at(&database)).await;
    load(&db, &handed_over(&report), Some((&report, stop(case)))).await;
}

/// Each stop of a load, by the case's own tables.
const STOPS: [fn(Case) -> Stop; 8] = [
    |_| Stop::MidStaging,
    |_| Stop::Staged,
    |case| {
        Stop::At(of_first_table(case, "indexes dropped from tracks", "indexes dropped from notes"))
    },
    |case| Stop::At(of_first_table(case, "inserted releases", "inserted notes")),
    |case| Stop::At(of_first_table(case, "indexes made on tracks", "indexes made on notes")),
    |_| Stop::BeforeCommit,
    |_| Stop::BetweenCommits,
    |_| Stop::Loaded,
];

fn of_first_table(case: Case, library: &'static str, notes: &'static str) -> &'static str {
    match case {
        Case::First | Case::Reload => library,
        Case::TwoAudiences => notes,
    }
}

/// What each case's tests share: the snapshots it loads, and what its store
/// has before the load and after the whole of it.
#[derive(Clone)]
struct Prepared {
    snapshots: Arc<Vec<SnapshotFrames>>,
    before: Arc<Held>,
    after: Arc<Held>,
}

/// A copy of `case`'s store as it is before the load, made once.
async fn prepared(case: usize) -> (TestStore, Prepared) {
    static MADE: [MadeStores<1, Prepared>; 3] =
        [MadeStores::new(), MadeStores::new(), MadeStores::new()];
    let ids = SequentialIds::new();
    let case_of = Case::ALL[case];
    let ([target], prepared) = MADE[case]
        .copy(&ids, async |[target]| {
            let snapshots = prepare(case_of, &ids, target).await;
            // A copy of the store runs the whole load.
            let reference = TestStore::copy_of(target);
            let db = case_of.open(reference.directory()).await;
            db.inspect_writer(|writer, _| writer.test_fill_without_indexes_from(1));
            load(&db, &snapshots, None).await;
            db.close().await.unwrap();
            let db = case_of.open(reference.directory()).await;
            let after = Arc::new(Held::of(&db));
            db.close().await.unwrap();
            let db = case_of.open(target.directory()).await;
            let before = Arc::new(Held::of(&db));
            assert_ne!(before.rows(case_of.tables()), after.rows(case_of.tables()));
            ([db], Prepared { snapshots: Arc::new(snapshots), before, after })
        })
        .await;
    (target, prepared)
}

async fn a_load_that_a_process_stops_in_leaves_the_store_whole(case: usize, stop: usize) {
    let case_of = Case::ALL[case];
    let (target, Prepared { snapshots, before, after }) = prepared(case).await;

    let shared = tempfile::tempdir().unwrap();
    let report = Report(shared.path().into());
    report.write("database", target.database_path().to_str().unwrap());
    for (index, snapshot) in snapshots.iter().enumerate() {
        hand_over(&report, index, snapshot);
    }
    let what = format!("{case} {stop}");
    Report::run_child(shared.path(), "database::snapshots::tests::load_stops::child", &what);

    let stopped = STOPS[stop](case_of);
    // The file that a load of an empty library staged in is there until an open
    // that writes.
    let left = staging_files(&target.directory());
    let filed = !matches!(case_of, Case::Reload) && stopped != Stop::Loaded;
    assert_eq!(left.len(), usize::from(filed), "{stopped:?}: {left:?}");
    case_of.builder(target.directory()).open_read_only().await.unwrap().close().await.unwrap();
    assert_eq!(staging_files(&target.directory()), left);
    let db = case_of.open(target.directory()).await;
    assert_no_staging(&db).await;
    let left = Held::of(&db);
    let expected = if stopped.landed() { &after } else { &before };
    assert_eq!(&left, expected.as_ref(), "{stopped:?}");
    let queued_before: Vec<_> = left.queued().into_iter().map(<[_]>::to_vec).collect();
    // The next load works.
    db.inspect_writer(|writer, _| writer.test_fill_without_indexes_from(1));
    load(&db, &snapshots, None).await;
    let again = Held::of(&db);
    if stopped.landed() {
        assert_eq!(again.rows(case_of.tables()), after.rows(case_of.tables()));
        assert_eq!(again.queued(), queued_before);
    } else {
        assert_eq!(again, *after);
    }
    assert_no_staging(&db).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_that_a_process_stops_in_leaves_the_store_whole;
    a_first_load_stopped_in_staging(0, 0);
    a_first_load_stopped_before_its_install(0, 1);
    a_first_load_stopped_without_its_indexes(0, 2);
    a_first_load_stopped_in_its_app_rows(0, 3);
    a_first_load_stopped_with_its_indexes_back(0, 4);
    a_first_load_stopped_before_its_commit(0, 5);
    a_first_load_stopped_between_its_commits(0, 6);
    a_first_load_stopped_once_it_returned(0, 7);
    a_reload_stopped_in_staging(1, 0);
    a_reload_stopped_before_its_install(1, 1);
    a_reload_stopped_without_its_indexes(1, 2);
    a_reload_stopped_in_its_app_rows(1, 3);
    a_reload_stopped_with_its_indexes_back(1, 4);
    a_reload_stopped_before_its_commit(1, 5);
    a_reload_stopped_between_its_commits(1, 6);
    a_reload_stopped_once_it_returned(1, 7);
    a_load_of_two_audiences_stopped_in_staging(2, 0);
    a_load_of_two_audiences_stopped_before_its_install(2, 1);
    a_load_of_two_audiences_stopped_without_its_indexes(2, 2);
    a_load_of_two_audiences_stopped_in_its_app_rows(2, 3);
    a_load_of_two_audiences_stopped_with_its_indexes_back(2, 4);
    a_load_of_two_audiences_stopped_before_its_commit(2, 5);
    a_load_of_two_audiences_stopped_between_its_commits(2, 6);
    a_load_of_two_audiences_stopped_once_it_returned(2, 7);
}
