use super::*;
use crate::snapshots::snapshot_install::{create_tables, drop_tables};
use crate::snapshots::snapshot_preparation::StagedIn;
use crate::test_support::AppStore;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_domains::staging::snapshot_layout::SnapshotLayout;

const SCHEMA: &str = "
CREATE TABLE c(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL,
  low INTEGER NOT NULL, high INTEGER NOT NULL, title TEXT NOT NULL,
  slug TEXT AS (lower(title)) STORED, CONSTRAINT ordered CHECK(low < high));";

/// [`SCHEMA`]'s generated column.
const GENERATED: &str = "slug TEXT AS (lower(title)) STORED,";

const CIRCLE: &str = "00000000-0000-0000-0000-00000000000a";

/// The columns of `c` whose cells sync, in the table's order.
const COLUMNS: usize = 5;

/// Add a present row of `audience` under `key` to the install table, as
/// `copy_rows` adds one whose cells set each column.
fn add(db: &StoreSql, table: &TableLayout, key: u8, audience: &str, low: i64, title: &str) {
    let mut columns = vec![table.column("key"), table.column("audience"), table.column("present")];
    let mut values =
        vec![Value::Blob(vec![key]), Value::Text(audience.to_owned()), Value::Integer(1)];
    let cells: [Value; COLUMNS] = [
        Value::Text(key.to_string()),
        Value::Text(audience.to_owned()),
        Value::Integer(low),
        Value::Integer(3),
        Value::Text(title.to_owned()),
    ];
    for (j, value) in cells.into_iter().enumerate() {
        columns.extend([table.value(j), table.setter_device(j)]);
        values.extend([value, Value::Blob(vec![1])]);
    }
    db.execute(
        &format!(
            "INSERT INTO {}({}) VALUES({})",
            table.installed(),
            columns.join(","),
            vec!["?"; columns.len()].join(",")
        ),
        params_from_iter(values),
    )
    .unwrap();
}

/// A reload judges each audience's snapshot as it copies it into the one
/// install table. A key in the store and in a circle is two rows, and each
/// keeps its own verdict and generated value. Each row here is judged as it is
/// added, so a row that passes is a batch SQLite takes, whose generated value
/// one statement fills while the other audience's row is in the table.
#[test]
fn a_key_of_two_audiences_takes_each_rows_own_verdict() {
    let declared = SyncedTable::new("c", RowIdentity::IndependentUuid).audience_column("audience");
    let store = AppStore::open(vec![declared], SCHEMA);
    store.on_writer(|db, _| {
        let layout = SnapshotLayout::new(&store.schema);
        create_tables(db, &store.schema, &layout, StagedIn::Temporary).unwrap();
        let table = layout.table("c");
        // `low` is below `high`, 3, in a row that passes.
        for (key, audience, low, title) in [
            (1, "store", 1, "Store One"),
            (1, CIRCLE, 5, "Circle One"),
            (2, "store", 5, "Store Two"),
            (2, CIRCLE, 1, "Circle Two"),
            (3, "store", 1, "Store Three"),
            (3, CIRCLE, 1, "Circle Three"),
        ] {
            add(db, table, key, audience, low, title);
            judge(db, &store.schema, Unjudged::installed(table)).unwrap();
        }
        let judged = db
            .query(
                &format!(
                    "SELECT {key}, {audience} = 'store', {passes}, slug FROM {installed}
                     ORDER BY 1, 2 DESC",
                    key = table.column("key"),
                    audience = table.column("audience"),
                    passes = table.passes(),
                    installed = table.installed(),
                ),
                [],
                |r| {
                    Ok((
                        r.get::<_, Vec<u8>>(0)?,
                        r.get::<_, bool>(1)?,
                        r.get::<_, bool>(2)?,
                        r.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .unwrap();
        let slug = |title: &str| Some(title.to_owned());
        assert_eq!(
            judged,
            [
                (vec![1], true, true, slug("store one")),
                (vec![1], false, false, None),
                (vec![2], true, false, None),
                (vec![2], false, true, slug("circle two")),
                (vec![3], true, true, slug("store three")),
                (vec![3], false, true, slug("circle three")),
            ]
        );
        drop_tables(db, &layout, StagedIn::Temporary, &[]).unwrap();
    });
}

/// A table with no generated column marks a batch SQLite takes as passing with
/// one statement, and keeps the verdict of a row judged before it.
#[test]
fn a_batch_without_generated_columns_passes_and_keeps_earlier_verdicts() {
    let declared = SyncedTable::new("c", RowIdentity::IndependentUuid).audience_column("audience");
    let store = AppStore::open(vec![declared], &SCHEMA.replace(GENERATED, ""));
    store.on_writer(|db, _| {
        let layout = SnapshotLayout::new(&store.schema);
        create_tables(db, &store.schema, &layout, StagedIn::Temporary).unwrap();
        let table = layout.table("c");
        for (key, low) in [(1, 5), (2, 1)] {
            add(db, table, key, "store", low, "Title");
            judge(db, &store.schema, Unjudged::installed(table)).unwrap();
        }
        let verdicts = db
            .query(
                &format!(
                    "SELECT {} FROM {} ORDER BY {}",
                    table.passes(),
                    table.installed(),
                    table.column("key")
                ),
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap();
        assert_eq!(verdicts, [false, true]);
        drop_tables(db, &layout, StagedIn::Temporary, &[]).unwrap();
    });
}
