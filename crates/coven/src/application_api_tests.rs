//! The application surface cannot bypass store owners or their journals.
//! Each example names one item, so a failure cannot hide another leak.
//!
//! The operations of `StoreDirAccess` are crate-to-crate, and the trait is
//! not part of the app's API.
//! ```compile_fail
//! use coven::StoreDirAccess;
//! ```
//!
//! The operation of `StoreLockProbe` is crate-to-crate, and the trait is not
//! part of the app's API.
//! ```compile_fail
//! use coven::StoreLockProbe;
//! ```
//!
//! `verify_lock` is a crate-to-crate operation.
//! ```compile_fail
//! use coven::verify_lock;
//! ```
//!
//! `StoreDirectories`, which begins a bootstrap, is crate-to-crate.
//! ```compile_fail
//! use coven::StoreDirectories;
//! ```
//!
//! The operations of `OAuthTokenRefresh` are crate-to-crate, and the trait
//! is not part of the app's API.
//! ```compile_fail
//! use coven::OAuthTokenRefresh;
//! ```
//!
//! The operations of `FileLocationKey` are crate-to-crate, and the trait is
//! not part of the app's API.
//! ```compile_fail
//! use coven::FileLocationKey;
//! ```
//!
//! `FileReference`, which encodes a file's key, is crate-to-crate.
//! ```compile_fail
//! use coven::FileReference;
//! ```
//!
//! `MigrationChange` belongs to the internal protocol.
//! ```compile_fail
//! use coven::MigrationChange;
//! ```
//!
//! `MigrationOutcome` belongs to the internal protocol.
//! ```compile_fail
//! use coven::MigrationOutcome;
//! ```
//!
//! `CovenReadHandle` cannot write.
//! ```compile_fail
//! async fn no_writes(handle: &coven::CovenReadHandle) {
//!     handle.write(|_| Ok::<_, coven::CovenError>(())).await;
//! }
//! ```
//!
//! `CovenReadHandle` has no live query.
//! ```compile_fail
//! fn no_live_query(handle: &coven::CovenReadHandle) {
//!     handle.subscribe::<_, coven::CovenError>(coven::SyncStatus::live());
//! }
//! ```
//!
//! `CovenReadHandle` runs every compiled read, as the other handle does.
//! ```
//! fn read(sql: coven::SqlReadContext<'_>, statement: coven::CompiledStatement) {
//!     let _ = sql.query_compiled(statement, [], |row| row.get::<_, i64>(0));
//! }
//! async fn on_a_read_only_handle(handle: &coven::CovenReadHandle) {
//!     let _ = handle.read(|_: coven::SqlReadContext<'_>| {
//!         Ok::<_, coven::CovenError>(())
//!     }).await;
//! }
//! ```

//!
//! SQL callback types are available without another application dependency.
//! ```
//! use coven::{SqliteError as Error, SqliteResult as Result, Params, Row, ToSql, types::Value};
//! fn map(row: &Row<'_>) -> Result<Value> { row.get(0) }
//! fn query<P: Params>(sql: coven::SqlReadContext<'_>, params: P) -> Result<Value> {
//!     sql.query_row("SELECT ?1", params, map)
//! }
//! fn bind(value: &dyn ToSql) { let _ = value.to_sql(); }
//! let missing: Result<()> = Err(Error::QueryReturnedNoRows);
//! assert!(matches!(missing, Err(Error::QueryReturnedNoRows)));
//! ```
//!
//! Raw connections are outside coven's SQL surface.
//! ```compile_fail
//! use coven::Connection;
//! ```
//!
//! Helpers absent from coven's signatures are not added to its surface.
//! ```compile_fail
//! use coven::OptionalExtension;
//! ```

#[test]
fn app_file_replacement_preserves_open_readers() {
    use crate::{write_atomic, CHUNK_SIZE};
    use std::io::Read;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("settings");
    write_atomic(&path, b"old").unwrap();
    let mut reader = std::fs::File::open(&path).unwrap();
    let bytes = vec![7; CHUNK_SIZE + 3];
    write_atomic(&path, &bytes).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    let mut old = Vec::new();
    reader.read_to_end(&mut old).unwrap();
    assert_eq!(old, b"old");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);

    let occupied = directory.path().join("occupied");
    std::fs::create_dir(&occupied).unwrap();
    let error: crate::FileError =
        write_atomic(&occupied, b"cannot replace a directory").unwrap_err();
    assert!(!error.installed_new_bytes());
    assert!(occupied.is_dir());
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
}

#[cfg(feature = "test-utils")]
#[test]
fn app_tests_can_find_open_files_and_assert_they_are_released() {
    use crate::{assert_no_open_files_under, open_files_under, write_atomic};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("settings");
    write_atomic(&path, b"settings").unwrap();
    let path = path.canonicalize().unwrap();
    assert_no_open_files_under(directory.path());
    let file = std::fs::File::open(&path).unwrap();
    assert_eq!(open_files_under(directory.path()), vec![path]);
    assert!(std::panic::catch_unwind(|| assert_no_open_files_under(directory.path())).is_err());
    drop(file);
    assert_no_open_files_under(directory.path());
}

/// What an app awaits from a call that bootstraps a device or runs one of
/// coven's operations stays small: the work under it reaches tens of KiB, and
/// each such call holds that on the heap. An app's own future embeds these
/// calls' futures, and a runtime polls them on 2 MiB worker threads. The bound
/// is 8 KiB, over twice the largest of them (`open_read_only`, 3 KiB) and under
/// half of any unboxed operation (16–25 KiB).
#[test]
fn bootstrap_and_operation_futures_stay_small() {
    use crate::{
        BootstrapStatus, CovenBuilder, CovenHandle, InviteAccess, InviteId, InviteLifetime,
        JoinControl, JoinRequest, MemberId, MemberPublicKeys, MemberRole, OperationId,
        S3Credentials, SavedRestoreCode, StoreId,
    };
    use std::future::Future;
    use tokio::sync::watch::Receiver;

    /// The size of the future `_call` returns, without calling it.
    fn size<A, F: Future>(_call: impl FnOnce(A) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    type Status = fn(BootstrapStatus);
    type Prepare = fn(crate::BulkSqlContext<'_>) -> crate::CovenResult<()>;
    let sizes = [
        (
            "restore_from_code",
            size(
                |(b, c, s, d, o, x): (
                    CovenBuilder,
                    &'static str,
                    Option<S3Credentials>,
                    &'static str,
                    Status,
                    &'static Receiver<bool>,
                )| crate::restore_from_code(b, c, s, d, o, x),
            ),
        ),
        (
            "restore_from_saved_code",
            size(
                |(b, c, s, d, o, x): (
                    CovenBuilder,
                    &'static SavedRestoreCode,
                    Option<S3Credentials>,
                    &'static str,
                    Status,
                    &'static Receiver<bool>,
                )| crate::restore_from_saved_code(b, c, s, d, o, x),
            ),
        ),
        (
            "join_with_invite",
            size(
                |(b, c, j, d, o, x): (
                    CovenBuilder,
                    &'static str,
                    Option<String>,
                    &'static str,
                    Status,
                    &'static JoinControl,
                )| crate::join_with_invite(b, c, j, crate::tests::CIRCLE, d, o, x),
            ),
        ),
        (
            "join_with_pairing",
            size(
                |(b, c, s, d, o, x): (
                    CovenBuilder,
                    &'static str,
                    Option<S3Credentials>,
                    &'static str,
                    Status,
                    &'static JoinControl,
                )| crate::join_with_pairing(b, c, s, d, o, x),
            ),
        ),
        (
            "resume_join",
            size(|(b, s, o, x): (CovenBuilder, StoreId, Status, &'static JoinControl)| {
                b.resume_join(s, o, x)
            }),
        ),
        (
            "resume_restore",
            size(|(b, s, o, x): (CovenBuilder, StoreId, Status, &'static Receiver<bool>)| {
                b.resume_restore(s, o, x)
            }),
        ),
        (
            "create_store",
            size(|(b, n): (CovenBuilder, &'static str)| {
                b.create_store(n, "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
            }),
        ),
        ("open", size(|(b, s): (CovenBuilder, StoreId)| b.open(s, |_| ()))),
        ("open_read_only", size(|(b, s): (CovenBuilder, StoreId)| b.open_read_only(s))),
        (
            "reset_device",
            size(|(b, s, d): (CovenBuilder, StoreId, &'static str)| b.reset_device(s, d, |_| ())),
        ),
        (
            "restore_device",
            size(
                |(b, s, c, k, d, p, o, x): (
                    CovenBuilder,
                    StoreId,
                    &'static str,
                    Option<S3Credentials>,
                    &'static str,
                    Prepare,
                    Status,
                    &'static Receiver<bool>,
                )| b.restore_device(s, c, k, d, p, o, x),
            ),
        ),
        (
            "create_invite",
            size(
                |(h, t, a, d, i): (
                    &'static CovenHandle,
                    MemberRole,
                    InviteAccess,
                    InviteLifetime,
                    String,
                )| h.create_invite(t, a, d, i),
            ),
        ),
        (
            "add_device_for",
            size(
                |(h, m, a, d, i): (
                    &'static CovenHandle,
                    MemberId,
                    InviteAccess,
                    InviteLifetime,
                    String,
                )| h.add_device_for(m, a, d, i),
            ),
        ),
        (
            "approve_join_request",
            size(|(h, r): (&'static CovenHandle, &'static JoinRequest)| h.approve_join_request(r)),
        ),
        (
            "decline_join_request",
            size(|(h, r): (&'static CovenHandle, &'static JoinRequest)| h.decline_join_request(r)),
        ),
        (
            "cancel_invite",
            size(|(h, i): (&'static CovenHandle, &'static InviteId)| h.cancel_invite(i)),
        ),
        (
            "retry_pending_operation",
            size(|(h, o): (&'static CovenHandle, OperationId)| h.retry_pending_operation(o)),
        ),
        ("reload_from_snapshot", size(|h: &'static CovenHandle| h.reload_from_snapshot())),
        ("reset_store", size(|h: &'static CovenHandle| h.reset_store())),
        ("replace_member_keys", size(|h: &'static CovenHandle| h.replace_member_keys())),
        (
            "replace_member_keys_for",
            size(|(h, m, k): (&'static CovenHandle, &'static MemberId, MemberPublicKeys)| {
                h.replace_member_keys_for(m, k)
            }),
        ),
    ];
    let large: Vec<_> = sizes.into_iter().filter(|(_, size)| *size > 8 * 1024).collect();
    assert!(large.is_empty(), "futures over 8 KiB: {large:?}");
}

/// An app's test measures a read's cost through its handle: a lookup by key
/// runs as many steps over 1,000 notes as over 10, and counting the notes
/// with a title, which reads every note, runs more.
#[tokio::test]
async fn app_tests_count_the_steps_a_read_runs() {
    use crate::{types, Coven, Migration, RowIdentity, SyncedTable, WorkCounter};
    let root = tempfile::tempdir().unwrap();
    let handle = Coven::in_memory(root.path().into())
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
        )])
        .create_store("Steps", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let counter = WorkCounter::new();
    handle.test_track_work(counter.clone()).await.unwrap();
    let cost = |sql: &'static str| {
        let (handle, counter) = (handle.clone(), counter.clone());
        async move {
            counter.take();
            handle
                .read(move |db| {
                    Ok::<_, crate::CovenError>(
                        db.query_row(sql, [], |r| r.get::<_, types::Value>(0))?,
                    )
                })
                .await
                .unwrap();
            counter.take().app_read_steps
        }
    };
    let mut costs = Vec::new();
    for (from, to) in [(0, 10), (10, 1_000)] {
        handle
            .write(move |sql| {
                sql.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(?1 + 1) UNION ALL SELECT i + 1 FROM n WHERE i < ?2)
                     INSERT INTO notes SELECT i, 'note ' || i FROM n",
                    [from, to],
                )?;
                Ok::<_, crate::CovenError>(())
            })
            .await
            .unwrap();
        costs.push((
            cost("SELECT title FROM notes WHERE id = '5'").await,
            cost("SELECT count(*) FROM notes WHERE title = 'note 5'").await,
        ));
    }
    assert!(costs[0].0 > 0);
    assert_eq!(costs[1].0, costs[0].0);
    assert!(costs[1].1 > 10 * costs[0].1, "{costs:?}");
    handle.close().await.unwrap();
}

/// The growth check stops a read that joins each of 1,000 notes with each other
/// note, which runs millions of steps, and says so in its entry. The read
/// after it on the same reader runs to its end.
#[tokio::test]
async fn the_growth_check_stops_a_read_past_its_steps() {
    use crate::growth::{DeclaredRead, DeclaredStatement, StatementName};
    use crate::{Coven, Migration, RowIdentity, SyncedTable};
    let root = tempfile::tempdir().unwrap();
    let handle = Coven::in_memory(root.path().into())
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
        )])
        .create_store(
            "Steps",
            "Test device",
            "Ana",
            |_| "Private".into(),
            &[],
            |sql, _| {
                sql.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
                 INSERT INTO notes SELECT i, 'note ' || i FROM n",
                [],
            )?;
                Ok(())
            },
        )
        .await
        .unwrap();
    let read = |path: &str, sql: &str| DeclaredRead {
        path: path.into(),
        parameters: vec![],
        statements: vec![DeclaredStatement { variant: None, sql: sql.into() }],
    };
    let reads = [
        read("pairs", "SELECT count(*) FROM notes AS a JOIN notes AS b ON a.title > b.title"),
        read("titles", "SELECT title FROM notes"),
    ];
    for _ in 0..2 {
        let ran = crate::run_reads(&handle, &reads, 50_000, |_, _| None).await.unwrap();
        let of = |path: &str| ran[&StatementName { path: path.into(), variant: None }].clone();
        let stopped = of("pairs").unwrap_err();
        assert!(stopped.starts_with("stopped after 5"), "{stopped}");
        assert_eq!(of("titles").unwrap().rows, 1_000);
    }
    let pairs = reads[0].statements[0].sql.clone();
    let after = handle
        .read(move |sql| {
            Ok::<_, crate::CovenError>(sql.query_row(&pairs, [], |row| row.get::<_, i64>(0))?)
        })
        .await;
    assert_eq!(after.unwrap(), 499_500);
}

/// An app's test states how many statements a read ran: each `query` and
/// `query_row` counts one, whatever rows it returns.
#[tokio::test]
async fn app_tests_count_each_read_statement_once() {
    use crate::{Coven, Migration, RowIdentity, SyncedTable, WorkCounter};
    let root = tempfile::tempdir().unwrap();
    let handle = Coven::in_memory(root.path().into())
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
        )])
        .create_store("Statements", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let counter = WorkCounter::new();
    handle.test_track_work(counter.clone()).await.unwrap();
    handle
        .read(|db| {
            db.query("SELECT id FROM notes", [], |r| r.get::<_, String>(0))?;
            db.query("SELECT title FROM notes", [], |r| r.get::<_, String>(0))?;
            db.query_row("SELECT count(*) FROM notes", [], |r| r.get::<_, i64>(0))?;
            Ok::<_, crate::CovenError>(())
        })
        .await
        .unwrap();
    assert_eq!(counter.take().app_read_statements, 3);
    handle.close().await.unwrap();
}

/// An app's test measures each of its writes: the ones that its saves ran, with
/// the steps they took and the rows they changed over all their runs, one that
/// returns rows included. A write that no save ran has no run.
#[tokio::test]
async fn app_tests_count_the_steps_and_rows_of_each_write() {
    use crate::growth::DeclaredWrite;
    use crate::{Coven, Migration, RowIdentity, SyncedTable};
    let root = tempfile::tempdir().unwrap();
    let handle = Coven::in_memory(root.path().into())
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
        )])
        .create_store("Writes", "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
        .unwrap();
    let write = |path: &str, sql: &str| DeclaredWrite { path: path.into(), sql: sql.into() };
    let writes = [
        write("app::Add", "INSERT INTO notes VALUES(?1, 'title')"),
        write("app::Rename", "UPDATE notes SET title = 'new' WHERE id <> ?1 RETURNING id"),
        write("app::Clear", "DELETE FROM notes"),
    ];
    let [add, rename, _] = writes.clone().map(|write| write.sql);
    let saves = async {
        let save = handle.write(move |sql| {
            for id in ["a", "b", "c"] {
                sql.execute(&add, [id])?;
            }
            sql.query(&rename, ["a"], |row| row.get::<_, String>(0))?;
            sql.query("SELECT id FROM notes", [], |row| row.get::<_, String>(0))?;
            Ok::<_, crate::CovenError>(())
        });
        save.await.unwrap();
    };
    let ran = crate::run_writes(&handle, &writes, saves).await.unwrap();
    let rows: Vec<_> =
        ran.iter().map(|(name, ran)| (name.path.as_str(), ran.as_ref().unwrap().rows)).collect();
    assert_eq!(rows, [("app::Add", 3), ("app::Rename", 2)]);
    assert!(ran.values().all(|ran| ran.as_ref().unwrap().steps > 0), "{ran:?}");
    let again = crate::run_writes(&handle, &writes, async {}).await.unwrap();
    assert!(again.is_empty(), "each call counts its own saves: {again:?}");
    handle.close().await.unwrap();
}

/// An app's test measures a write's cost through its handle: an INSERT run
/// with `execute` counts steps as writes, not reads, and a trigger on the
/// table doing more work makes the same INSERT count more. The count of that
/// write alone has the trigger's steps, and not the rows the trigger changed.
#[tokio::test]
async fn app_tests_count_the_steps_a_write_runs() {
    use crate::{Coven, Migration, RowIdentity, SyncedTable, WorkCounter, WorkCounts, WriteWork};
    let insert_into_store = |name: &'static str, with_trigger: bool| async move {
        let root = tempfile::tempdir().unwrap();
        let mut migrations = vec![
            Migration::addition(1, "anchors", "CREATE TABLE anchors(id TEXT NOT NULL PRIMARY KEY)"),
            Migration::addition(
                2,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL)",
            ),
            Migration::addition(
                3,
                "note_log",
                "CREATE TABLE note_log(id INTEGER PRIMARY KEY,note_id TEXT NOT NULL)",
            ),
        ];
        if with_trigger {
            migrations.push(Migration::addition(
                4,
                "log_note",
                "CREATE TRIGGER log_note AFTER INSERT ON notes
                 BEGIN INSERT INTO note_log(note_id) VALUES(new.id), (new.title); END",
            ));
        }
        let handle = Coven::in_memory(root.path().into())
            .builder()
            .synced_tables(vec![SyncedTable::new("anchors", RowIdentity::SharedKey)])
            .migrations(migrations)
            .create_store(name, "Test device", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
            .await
            .unwrap();
        let counter = WorkCounter::new();
        handle.test_track_work(counter.clone()).await.unwrap();
        handle
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('a', 'title')", [])?;
                Ok::<_, crate::CovenError>(())
            })
            .await
            .unwrap();
        let work: WorkCounts = counter.take();
        let written: Vec<WriteWork> = counter.take_writes().into_values().collect();
        assert!(counter.take_writes().is_empty(), "the count of the writes starts again");
        handle.close().await.unwrap();
        let [insert] = written[..] else { panic!("one write ran: {written:?}") };
        (work, insert)
    };
    let (plain, plain_insert) = insert_into_store("Plain", false).await;
    let (triggered, triggered_insert) = insert_into_store("Triggered", true).await;
    assert_eq!([plain_insert.rows, triggered_insert.rows], [1, 1]);
    assert!(triggered_insert.steps > plain_insert.steps, "{plain_insert:?} {triggered_insert:?}");
    assert!(plain.app_write_steps > 0, "{plain:?}");
    assert_eq!(plain.app_read_steps, 0);
    assert!(triggered.app_write_steps > plain.app_write_steps, "{plain:?} then {triggered:?}");
    assert_eq!(triggered.app_read_steps, 0);
}
