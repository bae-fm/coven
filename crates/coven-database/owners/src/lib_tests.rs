use crate::DatabaseBuilder;
use coven_database_base::{DbError, OpenError, SyncedTable};
use coven_database_domains::Migration;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::{StoreDirAccess, StoreLockProbe};
use coven_foundation::{
    files::{StoreDir, StoreDirectories},
    id_source::{IdSource, SequentialIds, StoreId},
};

/// A lease of a budget of its own, for a read with no budget to watch.
pub(crate) async fn lease() -> coven_foundation::files::FileLease {
    coven_foundation::files::FileLease::for_test().await
}

pub(crate) struct TestStore {
    directory: StoreDir,
    _temporary: tempfile::TempDir,
}

/// The store name chosen by fixture creation entries.
pub(crate) const STORE_NAME: &str = "database tests";

/// The id of [`TestStore::new`]'s store, which fixture creation entries name.
pub(crate) fn store_id() -> StoreId {
    StoreId(SequentialIds::new().new_id())
}

pub(crate) fn keys(seed: u8) -> coven_format::admin::MemberPublicKeys {
    coven_format::test_utils::keys_from_seed(seed).public_keys()
}
pub(crate) fn member(seed: u8) -> coven_foundation::id_source::MemberId {
    coven_foundation::id_source::MemberId(uuid::Uuid::from_bytes([seed; 16]))
}
/// What member `seed`'s admission recorded: a name, and a private circle
/// whose id is `seed` repeated.
pub(crate) fn joined(seed: u8) -> coven_database_base::Joined {
    coven_database_base::Joined {
        person: Some(format!("Person {seed}")),
        circle: coven_foundation::id_source::CircleId(uuid::Uuid::from_bytes([seed; 16])),
    }
}

impl TestStore {
    pub(crate) fn new() -> Self {
        Self::with_ids(&SequentialIds::new())
    }

    pub(crate) fn with_ids(ids: &dyn IdSource) -> Self {
        Self::made(ids, coven_foundation::task::HeardBugs::shared())
    }

    /// A store whose bugs in work nobody waits for go to `bugs`.
    pub(crate) fn reporting_to(bugs: coven_foundation::task::BugSinkRef) -> Self {
        Self::made(&SequentialIds::new(), bugs)
    }

    fn made(ids: &dyn IdSource, bugs: coven_foundation::task::BugSinkRef) -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let layout = StoreDirectories::new(temporary.path().to_owned(), bugs);
        // Every test store is a device of the one fixture store that fixture
        // creation entries name. Drawing an id first keeps device ids unchanged.
        ids.new_id();
        let directory = layout.create_store_dir(store_id(), ids).unwrap();
        Self { directory, _temporary: temporary }
    }

    pub(crate) fn id(&self) -> StoreId {
        self.directory.id()
    }

    pub(crate) fn directory(&self) -> StoreDir {
        self.directory.clone()
    }

    /// Told once an open of this store finds an instance of it closing and
    /// waits for that instance to release the store.
    pub(crate) fn when_open_waits(&self) -> tokio::sync::oneshot::Receiver<()> {
        coven_foundation::files::when_reached(&coven_foundation::files::writer_lock(
            self.directory.database_path().parent().unwrap(),
            self.id(),
        ))
    }

    pub(crate) fn database_path(&self) -> std::path::PathBuf {
        self.directory.database_path()
    }

    /// This store's device.
    pub(crate) fn device(&self) -> coven_foundation::id_source::DeviceId {
        self.directory.settings().unwrap().device_id
    }

    /// Record `device` as member `seed`'s, as an applied registration would,
    /// without replaying a log.
    pub(crate) fn register(
        database: &crate::StoreDatabase,
        device: coven_foundation::id_source::DeviceId,
        seed: u8,
    ) {
        let member = crate::tests::member(seed);
        database.inspect_writer(|db, _| {
            db.transaction(|db| {
                let mut state = coven_database_domains::store_state_tables::read(db)?;
                state.members.entry(member).or_insert(
                    coven_database_base::store_state::StoreMember {
                        keys: crate::tests::keys(seed),
                        keys_by: coven_foundation::id_source::DeviceId(1),
                        access: Some(coven_format::MemberAccess::S3AccessKey {
                            access_key_id: format!("fixture-key-{seed}"),
                        }),
                        role: coven_format::admin::MemberRole::Member,
                        removed: false,
                        joined: crate::tests::joined(seed),
                    },
                );
                state.devices.entry(device).or_insert(
                    coven_database_base::store_state::StoreDevice {
                        member,
                        name: "Device".into(),
                        state: coven_database_base::store_state::DeviceState::Active,
                    },
                );
                coven_database_domains::store_state_tables::replace(db, &state)
            })
            .unwrap();
        });
    }

    /// Supply committed membership for tests of local writes, without replaying a log.
    pub(crate) fn join_circle(
        &self,
        database: &crate::StoreDatabase,
        circle: coven_foundation::id_source::CircleId,
    ) {
        let device = self.directory.settings().unwrap().device_id;
        let member = crate::tests::member(1);
        database.inspect_writer(|db, _| {
            db.transaction(|db| {
                let mut state = coven_database_domains::store_state_tables::read(db)?;
                state.members.entry(member).or_insert(
                    coven_database_base::store_state::StoreMember {
                        keys: crate::tests::keys(1),
                        keys_by: coven_foundation::id_source::DeviceId(1),
                        access: Some(coven_format::MemberAccess::S3AccessKey {
                            access_key_id: "fixture-access-key".into(),
                        }),
                        role: coven_format::admin::MemberRole::Admin,
                        removed: false,
                        joined: crate::tests::joined(1),
                    },
                );
                let device = state.devices.entry(device).or_insert(
                    coven_database_base::store_state::StoreDevice {
                        member,
                        name: "Local device".into(),
                        state: coven_database_base::store_state::DeviceState::Active,
                    },
                );
                let member = device.member;
                state
                    .circles
                    .entry(circle)
                    .or_insert(coven_database_base::store_state::StoreCircle {
                        name: "Circle".into(),
                        members: std::collections::BTreeSet::new(),
                        base: 0,
                    })
                    .members
                    .insert(member);
                coven_database_domains::store_state_tables::replace(db, &state)
            })
            .unwrap();
        });
    }

    pub(crate) fn assert_writer_locked(&self) {
        assert!(matches!(
            self.directory.lock_exclusive(),
            Err(coven_foundation::files::StoreLockError::AlreadyOpen(_))
        ));
    }

    pub(crate) fn assert_writer_unlocked(&self) {
        drop(self.directory.lock_exclusive().unwrap());
    }

    pub(crate) fn builder(
        &self,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
    ) -> DatabaseBuilder {
        DatabaseBuilder::new(self.directory.clone(), crate::test_utils::BUILD)
            .synced_tables(tables)
            .migrations(migrations)
    }

    pub(crate) async fn schema(
        &self,
        tables: Vec<SyncedTable>,
        sql: &'static str,
    ) -> Result<crate::StoreDatabase, OpenError> {
        self.builder(tables, vec![Migration::addition(1, "schema", sql)]).open().await
    }

    /// `builder`, with sync's computations, whose functions coven's setup
    /// lists, and with the fingerprint of coven's setup and `sql`, which the
    /// open checks the store's schema against.
    pub(crate) fn checked_builder(
        &self,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
        sql: &[&str],
    ) -> DatabaseBuilder {
        self.builder(tables, migrations)
            .sync_functions(crate::test_utils::readable_objects::tests::sync_functions())
            .compiled_schema(&[fingerprint(sql)])
    }

    /// `schema`, opened by `checked_builder` with `sql` as the whole of the
    /// app's setup.
    pub(crate) async fn checked_schema(
        &self,
        tables: Vec<SyncedTable>,
        sql: &'static str,
    ) -> Result<crate::StoreDatabase, OpenError> {
        self.checked_builder(tables, vec![Migration::addition(1, "schema", sql)], &[sql])
            .open()
            .await
    }
}

/// The schema fingerprint an app's build writes for its setup: coven's own,
/// then `sql`.
pub(crate) fn fingerprint(sql: &[&str]) -> &'static str {
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.extend(sql.iter().map(|text| (*text).to_owned()));
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    Box::leak(probe.fingerprint().encode().into_boxed_str())
}

/// A row key as coven encodes a single text primary key (format.md D3).
pub(crate) fn text_key(id: &str) -> Vec<u8> {
    coven_format::key::encode_key(&[coven_format::value::Value::Text(id.into())]).unwrap()
}

/// The store audience's row of `table` whose single text key is `id`.
pub(crate) fn store_row(table: &str, id: &str) -> coven_merge::RowId {
    coven_merge::RowId {
        table: table.into(),
        key: text_key(id),
        audience: coven_merge::Audience::Store,
    }
}

/// A live query's next result, failing a test it doesn't answer within five
/// seconds or after it closes.
pub(crate) async fn next_result<T, E>(
    query: &mut coven_database_base::LiveQuery<T, E>,
) -> Result<T, E>
where
    T: Clone + PartialEq + Send + 'static,
    E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
{
    tokio::time::timeout(HANG_GUARD, query.next_inline())
        .await
        .expect("the live query answers in time")
        .expect("the live query is open")
}

/// A live query's next value, failing a test it doesn't answer or answers
/// with an error.
pub(crate) async fn next<T, E>(query: &mut coven_database_base::LiveQuery<T, E>) -> T
where
    T: Clone + PartialEq + Send + 'static,
    E: From<DbError> + coven_foundation::task::CarriesBug + std::fmt::Debug + Send + 'static,
{
    next_result(query).await.unwrap()
}

/// A place where a test's live query stops as it reads a row, until the test
/// lets it go on. The test and the query's row reader share it.
pub(crate) struct Gate(std::sync::Mutex<Option<Stop>>);

/// The channels of one stop at a `Gate`: the query says it stopped on the
/// first, and goes on when the second answers.
type Stop = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

impl Gate {
    pub(crate) fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self(std::sync::Mutex::new(None)))
    }

    /// Make the next row read stop at the gate. The query stops once and
    /// says so on the receiver, and goes on when the sender sends.
    pub(crate) fn close(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *self.0.lock().unwrap() = Some((entered, released));
        (entry, release)
    }

    /// Stop here if the gate is closed, and open it.
    pub(crate) fn pass(&self) {
        let stop = self.0.lock().unwrap().take();
        if let Some((entered, released)) = stop {
            entered.send(()).unwrap();
            released.recv_timeout(HANG_GUARD).unwrap();
        }
    }
}

pub(crate) fn database_error(error: OpenError) -> DbError {
    match error {
        OpenError::Database(error) => error,
        OpenError::Migration(coven_database_base::MigrationError::Failed { source, .. }) => *source,
        error => panic!("expected database error, received {error:?}"),
    }
}

#[tokio::test]
async fn required_builder_choices_are_typed() {
    let store = TestStore::new();
    for (builder, expected) in [
        (DatabaseBuilder::new(store.directory.clone(), crate::test_utils::BUILD), "synced_tables"),
        (
            DatabaseBuilder::new(store.directory.clone(), crate::test_utils::BUILD)
                .synced_tables(vec![]),
            "migrations",
        ),
    ] {
        assert!(
            matches!(builder.open().await.err().unwrap(), OpenError::MissingConfiguration { field } if field == expected)
        );
    }
}

/// Deliver an authenticated remote edit through the database's write boundary.
/// The local queue supplies the row identity and reference metadata the peer read.
pub(crate) async fn remote_update(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) {
    assert_eq!(
        try_remote_update(database, table, id, changes).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// [`remote_update`], returning what applying it did.
pub(crate) async fn try_remote_update(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    try_remote_update_at(database, table, id, changes, None).await
}

/// [`try_remote_update`] authored at `schema_version`, or at this database's
/// version when none is given.
pub(crate) async fn try_remote_update_at(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
    schema_version: Option<u32>,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    let row = remote_change(database, table, id, changes);
    try_remote_write(database, row, schema_version, true).await
}

/// Deliver another device's edit as the next slot while this device's
/// writes still wait in its queue: the slot comes before any of them, and
/// coven folds the queue over it again (§6.2).
pub(crate) async fn remote_update_beside_queue(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) {
    let row = remote_change(database, table, id, changes);
    assert_eq!(
        try_remote_write(database, row, None, false).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Another device's update of `table` row `id`, read from what this device
/// wrote of the row.
fn remote_change(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) -> coven_format::write::RowChange {
    change_from(&crate::write::tests::records(database), table, id, changes)
}

/// Another device's update of `table` row `id`, read from what `records`,
/// this device's writes, wrote of the row.
fn change_from(
    records: &[coven_format::write::WriteRecord],
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) -> coven_format::write::RowChange {
    use coven_merge::Operation;
    let key = crate::tests::text_key(id);
    let rows: Vec<_> = records
        .iter()
        .flat_map(|r| &r.parts)
        .flat_map(|p| &p.rows)
        .filter(|r| r.row.table == table && r.row.key == key)
        .collect();
    let latest = rows.last().expect("locally authored row");
    let mut row = (*latest).clone();
    row.change.generation += u64::from(matches!(row.change.operation, Operation::Insert(_)));
    let mut columns = std::collections::BTreeMap::new();
    row.old.clear();
    for (name, value) in changes {
        let previous = rows
            .iter()
            .rev()
            .find_map(|r| match &r.change.operation {
                Operation::Insert(columns) | Operation::Update(columns) => columns.get(*name),
                Operation::Delete => None,
            })
            .expect("authored column");
        let mut column = previous.clone();
        column.value = value.clone();
        columns.insert((*name).into(), column);
    }
    row.change.operation = Operation::Update(columns);
    row
}

pub(crate) async fn remote_write(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
) {
    assert_eq!(
        try_remote_write(database, row, None, true).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver `row` as another device's write in the next slot, stamped a
/// millisecond before the newest write this device authored and having read
/// nothing, so its timestamp order disagrees with its slot order, after counting this device's queue.
pub(crate) async fn remote_write_stamped_earlier(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
) {
    let row = database.inspect_writer_schema(|db, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let store = coven_database_domains::merge_store::MergeStore::new(db, call, &app);
        coven_database_domains::write_sources::authored(db, call, &store, row.row, row.change)
            .unwrap()
    });
    assert_eq!(
        deliver_stamped(database, row, None, true, true).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver `row` as another device's write in the next slot while this
/// device's writes still wait in its queue (§6.2).
pub(crate) async fn remote_write_beside_queue(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
) {
    assert_eq!(
        try_remote_write(database, row, None, false).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver `row` as another device's write in the next slot, after first
/// counting every write this device has made when `count_queue` is set.
async fn try_remote_write(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
    schema_version: Option<u32>,
    count_queue: bool,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    let row = database.inspect_writer_schema(|db, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let store = coven_database_domains::merge_store::MergeStore::new(db, call, &app);
        coven_database_domains::write_sources::authored(db, call, &store, row.row, row.change)
            .unwrap()
    });
    deliver(database, row, schema_version, count_queue).await
}

/// Deliver another device's edit of `table` row `id` as the next slot, made
/// without seeing this device's queued writes: it replaces the counted
/// setters, so it is concurrent with a queued write to the same cell (§8).
pub(crate) async fn remote_update_concurrent_with_queue(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) {
    let counted: Vec<_> = crate::write::tests::records(database)
        .into_iter()
        .filter(|record| {
            database.inspect_writer(|db, _| {
                coven_database_base::sequence::write_slot(db, record.header.position)
                    .unwrap()
                    .is_some()
            })
        })
        .collect();
    let row = change_from(&counted, table, id, changes);
    let row = database.inspect_writer_schema(|db, call, schema| {
        let state = match coven_database_domains::published::kept_state(db, &row.row).unwrap() {
            Some(state) => state,
            None => {
                let app = coven_database_base::write_rows::AppView::after(db, schema);
                coven_database_domains::merge_store::MergeStore::new(db, call, &app)
                    .row(&row.row)
                    .unwrap()
                    .state
            }
        };
        coven_database_domains::write_sources::authored_over(db, call, state, row.change).unwrap()
    });
    assert_eq!(
        deliver(database, row, None, false).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver the authored `row` as another device's write in the next slot,
/// after first counting every write this device has made when
/// `count_queue` is set.
async fn deliver(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
    schema_version: Option<u32>,
    count_queue: bool,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    deliver_stamped(database, row, schema_version, count_queue, false).await
}

/// `deliver`, stamping the write before this device's newest when `earlier`.
async fn deliver_stamped(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
    schema_version: Option<u32>,
    count_queue: bool,
    earlier: bool,
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    use coven_format::write::{WriteHeader, WritePart, WriteRecord};
    let previous = crate::write::tests::records(database).pop().expect("local seed write").header;
    if count_queue {
        for original in crate::write::tests::records(database) {
            database.receive(original.into()).await?;
        }
    }
    let applied = database.applied_slot().await?;
    let device = coven_foundation::id_source::DeviceId(10_000 + applied);
    let milliseconds = if earlier {
        previous.timestamp.milliseconds() - 1
    } else {
        previous.timestamp.milliseconds() + applied + 1
    };
    let timestamp = coven_merge::Timestamp::new(milliseconds, 0, device).unwrap();
    let record = WriteRecord {
        header: WriteHeader {
            position: coven_merge::WriteId { device, number: 1 },
            timestamp,
            // An earlier-stamped write read nothing: a write that had read a slot
            // is stamped after it (§7.2).
            read_through: if earlier { 0 } else { applied },
            schema_version: schema_version.unwrap_or(database.schema_version().await?),
            disposition: coven_format::write::WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            audience: row.row.audience.clone(),
            rows: vec![row],
            executions: vec![],
            dismissals: vec![],
        }],
    };
    database.receive(record.into()).await
}

/// All app and coven tables, for whole-transaction rollback assertions.
pub(crate) fn contents(
    database: &crate::StoreDatabase,
) -> std::collections::BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>> {
    database.inspect_writer(|db, _| {
        let tables = db
            .query(
                // SQLite's statistics follow each open and close, not a write.
                "SELECT name FROM main.sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_stat*' ORDER BY name",
                [],
                |r| r.get::<_, String>(0),
            )
            .unwrap();
        tables
            .into_iter()
            .map(|table| {
                // The database files' sizes follow each open and checkpoint,
                // not a write (§17.8); the other parts follow writes.
                let rows = match table.as_str() {
                    "coven_library_bytes" => " WHERE part NOT IN ('database','inputs')",
                    _ => "",
                };
                let values = db
                    .query(
                        &format!(
                            "SELECT * FROM main.{}{rows} ORDER BY 1",
                            sqlive::sql::identifier(&table)
                        ),
                        [],
                        |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect(),
                    )
                    .unwrap();
                (table, values)
            })
            .collect()
    })
}

/// Seed counted metadata for merge-unit fixtures.
pub(crate) fn applied(database: &crate::StoreDatabase, stamp: coven_merge::Timestamp, number: u64) {
    database.inspect_writer(|db, _| {
        let slot = coven_database_base::sequence::applied(db).unwrap() + 1;
        coven_database_domains::write_commit::record_write(
            db,
            &coven_format::merge_fields::encode_timestamp(&stamp).unwrap(),
            number,
            0,
            Some(slot),
        );
        coven_database_base::sequence::set_applied(db, slot).unwrap();
    });
}

pub(crate) fn lean_model(runner: &std::ffi::OsStr, input: serde_json::Value) -> serde_json::Value {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut child = Command::new(runner)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(crate) use crate::database::tests::sync::sequence::*;

/// Run `opening` until `waits` tells that it waits for a closing instance of
/// its store, failing if it finishes first.
pub(crate) async fn until_waiting<F: std::future::Future>(
    opening: &mut std::pin::Pin<Box<F>>,
    waits: tokio::sync::oneshot::Receiver<()>,
) {
    tokio::select! {
        biased;
        waited = coven_foundation::clock::within(waits) => {
            waited.expect("the open waits").unwrap();
        }
        _ = opening.as_mut() => panic!("the open finished without waiting"),
    }
}
