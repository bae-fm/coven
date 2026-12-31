//! Another device's writes reaching a store, and the store's contents.

use crate::StoreDatabase;
use coven_database_base::DbError;

/// The queue's original records, exactly as they upload.
pub fn records(database: &StoreDatabase) -> Vec<coven_format::write::WriteRecord> {
    database
        .inspect_writer(|db, _| {
            db.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .unwrap()
        })
        .into_iter()
        .map(|bytes| coven_format::write_stream::decode_plaintext(&bytes).unwrap())
        .collect()
}

/// Deliver an authenticated remote edit through the database's write boundary.
/// The local queue supplies the row identity and reference metadata the peer read.
pub async fn remote_update(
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
pub async fn try_remote_update(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) -> Result<coven_database_base::ApplyOutcome, DbError> {
    try_remote_update_at(database, table, id, changes, None).await
}

/// [`try_remote_update`] authored at `schema_version`, or at this database's
/// version when none is given.
pub async fn try_remote_update_at(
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
pub async fn remote_update_beside_queue(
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
    change_from(&crate::test_support::records(database), table, id, changes)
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
    let key = crate::test_support::text_key(id);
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

pub async fn remote_write(database: &crate::StoreDatabase, row: coven_format::write::RowChange) {
    assert_eq!(
        try_remote_write(database, row, None, true).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver `row` as another device's write in the next slot, stamped a
/// millisecond before the newest write this device authored and having read
/// nothing, so its timestamp order disagrees with its slot order, after counting this device's queue.
pub async fn remote_write_stamped_earlier(
    database: &crate::StoreDatabase,
    row: coven_format::write::RowChange,
) {
    let row = database.inspect_writer_schema(|db, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let store = coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
        coven_database_domains::history::write_sources::authored(
            db, call, &store, row.row, row.change,
        )
        .unwrap()
    });
    assert_eq!(
        deliver_stamped(database, row, None, true, true).await.unwrap(),
        coven_database_base::ApplyOutcome::Applied
    );
}

/// Deliver `row` as another device's write in the next slot while this
/// device's writes still wait in its queue (§6.2).
pub async fn remote_write_beside_queue(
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
        let store = coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
        coven_database_domains::history::write_sources::authored(
            db, call, &store, row.row, row.change,
        )
        .unwrap()
    });
    deliver(database, row, schema_version, count_queue).await
}

/// Deliver another device's edit of `table` row `id` as the next slot, made
/// without seeing this device's queued writes: it replaces the counted
/// setters, so it is concurrent with a queued write to the same cell (§8).
pub async fn remote_update_concurrent_with_queue(
    database: &crate::StoreDatabase,
    table: &str,
    id: &str,
    changes: &[(&str, coven_format::value::Value)],
) {
    let counted: Vec<_> = crate::test_support::records(database)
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
        let state =
            match coven_database_domains::history::published::kept_state(db, &row.row).unwrap() {
                Some(state) => state,
                None => {
                    let app = coven_database_base::write_rows::AppView::after(db, schema);
                    coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app)
                        .row(&row.row)
                        .unwrap()
                        .state
                }
            };
        coven_database_domains::history::write_sources::authored_over(db, call, state, row.change)
            .unwrap()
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
    let previous = crate::test_support::records(database).pop().expect("local seed write").header;
    if count_queue {
        for original in crate::test_support::records(database) {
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
pub fn contents(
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
                // and the storage folder's follows its own changes, not a
                // write (§17.8); the other parts follow writes.
                let rows = match table.as_str() {
                    "coven_library_bytes" => " WHERE part NOT IN ('database','inputs','storage')",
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
pub fn applied(database: &crate::StoreDatabase, stamp: coven_merge::Timestamp, number: u64) {
    database.inspect_writer(|db, _| {
        let slot = coven_database_base::sequence::applied(db).unwrap() + 1;
        coven_database_domains::merge::write_commit::record_write(
            db,
            &coven_format::merge_fields::encode_timestamp(&stamp).unwrap(),
            number,
            0,
            Some(slot),
        );
        coven_database_base::sequence::set_applied(db, slot).unwrap();
    });
}
