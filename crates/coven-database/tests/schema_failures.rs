//! Rows that two devices' writes make fail their table's schema (§9.3): each
//! write passed on the device that made it, and the merged row is one SQLite
//! refuses. Each device takes it out, records the same loss, and goes on.

use coven_database::test_support::judging::deliver;
use coven_database::test_support::library::{assert_rules_settled, edited};
use coven_database::test_support::removal::{losses, table};
use coven_database::test_support::snapshots::{frames, id, load_one, SnapshotFrames};
use coven_database::test_support::{count, sql, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::types::Value;
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_database_domains::sql::sql_functions::{Determinism, SqlFunctions};
use coven_database_transactions::snapshots::snapshot_install::JUDGED_AT_ONCE;
use coven_database_transactions::Migration;
use coven_format::snapshot::SnapshotRecord;
use coven_foundation::id_source::SequentialIds;
use coven_merge::{Audience, ForeignKey, Rule};
use sqlive::rusqlite::{ffi, Error};
use std::collections::BTreeSet;
use std::io::Cursor;

fn tables(names: &[&str]) -> Vec<SyncedTable> {
    names.iter().map(|name| table(name)).collect()
}

fn migrations(schema: &'static str) -> Vec<Migration> {
    vec![Migration::addition(1, "schema", schema)]
}

/// Ana's and Ben's stores, each with `functions` and knowing both members.
async fn devices(
    ids: &SequentialIds,
    names: &[&str],
    schema: &'static str,
    functions: SqlFunctions,
) -> ([TestStore; 2], StoreDatabase, StoreDatabase) {
    devices_of(ids, tables(names), schema, functions).await
}

/// [`devices`] of the synced tables `declared`.
async fn devices_of(
    ids: &SequentialIds,
    declared: Vec<SyncedTable>,
    schema: &'static str,
    functions: SqlFunctions,
) -> ([TestStore; 2], StoreDatabase, StoreDatabase) {
    let stores = [TestStore::with_ids(ids), TestStore::with_ids(ids)];
    let mut opened = Vec::new();
    for store in &stores {
        let builder = store.builder(declared.clone(), migrations(schema));
        opened.push(builder.sql_functions(functions.clone()).open().await.unwrap());
    }
    let [ana, ben] = <[StoreDatabase; 2]>::try_from(opened).ok().expect("two stores");
    for db in [&ana, &ben] {
        TestStore::register(db, stores[0].device(), 1);
        TestStore::register(db, stores[1].device(), 2);
    }
    (stores, ana, ben)
}

/// Ana writes `seed` and Ben applies it. Then each writes without the
/// other's write, and each applies the other's: Ana's takes the earlier slot,
/// so Ben applies it over his own write, and Ana applies Ben's over hers.
async fn concurrently(
    ana: &StoreDatabase,
    ben: &StoreDatabase,
    seed: &'static str,
    anas: &'static str,
    bens: &'static str,
) {
    sql(ana, seed).await.unwrap();
    deliver(ana, ben).await;
    sql(ana, anas).await.unwrap();
    sql(ben, bens).await.unwrap();
    deliver(ana, ben).await;
    deliver(ben, ana).await;
}

/// The rows of `query` on `db`, each row's values joined by a space.
fn lines(db: &StoreDatabase, query: &str) -> Vec<String> {
    let text = |value: Value| match value {
        Value::Null => "-".to_owned(),
        Value::Integer(value) => value.to_string(),
        Value::Text(value) => value,
        value => format!("{value:?}"),
    };
    db.inspect_writer(|db, _| {
        db.query(query, [], |row| {
            (0..row.as_ref().column_count())
                .map(|column| row.get(column))
                .collect::<Result<Vec<Value>, _>>()
        })
        .unwrap()
    })
    .into_iter()
    .map(|row| row.into_iter().map(text).collect::<Vec<_>>().join(" "))
    .collect()
}

/// Both devices took out the one row of `name`, for `rules` alone, and
/// recorded the same loss.
fn assert_taken_out(ana: &StoreDatabase, ben: &StoreDatabase, name: &str, rules: &[Rule]) {
    let expected: BTreeSet<Rule> = rules.iter().cloned().collect();
    for db in [ana, ben] {
        assert_eq!(count(db, name), 0);
        let lost = losses(db);
        assert_eq!(lost.len(), 1, "{lost:?}");
        assert_eq!(lost[0].0, name);
        assert_eq!(lost[0].2, expected);
    }
    assert_eq!(losses(ana), losses(ben));
    assert_rules_settled(ana);
    assert_rules_settled(ben);
}

/// Ben writes `again`, which makes the taken-out row pass, and both devices
/// show `shown` with nothing lost.
async fn comes_back(ana: &StoreDatabase, ben: &StoreDatabase, again: &'static str, shown: &[&str]) {
    sql(ben, again).await.unwrap();
    deliver(ben, ana).await;
    for db in [ana, ben] {
        assert_eq!(lines(db, "SELECT * FROM t"), shown);
        assert!(losses(db).is_empty());
    }
}

async fn close(databases: impl IntoIterator<Item = StoreDatabase>) {
    for db in databases {
        db.close().await.unwrap();
    }
}

const COALESCED: &str = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, a TEXT, b TEXT,
    g TEXT AS (coalesce(a, b)) NOT NULL)";

#[tokio::test]
async fn a_generated_not_null_column_takes_out_the_merged_row() {
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], COALESCED, SqlFunctions::default()).await;
    concurrently(
        &ana,
        &ben,
        "INSERT INTO t(id,a,b) VALUES('1','x','y')",
        "UPDATE t SET a=NULL",
        "UPDATE t SET b=NULL",
    )
    .await;
    assert_taken_out(&ana, &ben, "t", &[Rule::GeneratedColumn("g".into())]);
    // A write of a device's own is refused as its statement runs.
    let refused = sql(&ben, "INSERT INTO t(id,a,b) VALUES('2',NULL,NULL)").await.unwrap_err();
    assert!(refused.to_string().contains("NOT NULL constraint failed"), "{refused}");
    comes_back(&ana, &ben, "INSERT INTO t(id,a,b) VALUES('1','z',NULL)", &["1 z - z"]).await;
    close([ana, ben]).await;
}

#[tokio::test]
async fn a_typed_generated_column_of_a_strict_table_takes_out_the_merged_row() {
    let schema = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL,
        data TEXT NOT NULL, g INTEGER AS (iif(kind='number', data, 0))) STRICT";
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], schema, SqlFunctions::default()).await;
    concurrently(
        &ana,
        &ben,
        "INSERT INTO t(id,kind,data) VALUES('1','text','5')",
        "UPDATE t SET kind='number'",
        "UPDATE t SET data='five'",
    )
    .await;
    assert_taken_out(&ana, &ben, "t", &[Rule::GeneratedColumn("g".into())]);
    comes_back(
        &ana,
        &ben,
        "INSERT INTO t(id,kind,data) VALUES('1','number','7')",
        &["1 number 7 7"],
    )
    .await;
    close([ana, ben]).await;
}

/// The writes of the two issues' JSON case on `schema`: Ana makes the row's
/// data read as JSON while Ben makes it plain text. The row is taken out for
/// `rule`, and comes back with data that is JSON.
async fn a_json_reading_of_plain_text(schema: &'static str, rule: Rule) {
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], schema, SqlFunctions::default()).await;
    concurrently(
        &ana,
        &ben,
        r#"INSERT INTO t(id,kind,data) VALUES('1','plain','{"a":1}')"#,
        "UPDATE t SET kind='json'",
        "UPDATE t SET data='not json'",
    )
    .await;
    assert_taken_out(&ana, &ben, "t", &[rule]);
    sql(&ben, r#"INSERT INTO t(id,kind,data) VALUES('1','json','{"a":1}')"#).await.unwrap();
    deliver(&ben, &ana).await;
    for db in [&ana, &ben] {
        assert_eq!(lines(db, "SELECT id,kind,data FROM t"), [r#"1 json {"a":1}"#]);
        assert!(losses(db).is_empty());
    }
    close([ana, ben]).await;
}

#[tokio::test]
async fn a_check_that_raises_takes_out_the_merged_row() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
         CHECK(CASE t.kind WHEN 'json' THEN json_extract(data,'$.a')=1 ELSE 1 END))",
        Rule::Check("CASE t.kind WHEN 'json' THEN json_extract(data,'$.a')=1 ELSE 1 END".into()),
    )
    .await;
}

/// The CHECK's `OR` skips `json_extract` as SQLite checks a row, so the plain
/// row passes and only the merged one raises.
#[tokio::test]
async fn a_check_that_skips_its_error_takes_no_passing_row_out() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
         CONSTRAINT readable CHECK(kind <> 'json' OR json_extract(data,'$.a') = 1))",
        Rule::Check("readable".into()),
    )
    .await;
}

#[tokio::test]
async fn a_generated_column_that_raises_takes_out_the_merged_row() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
         g AS (iif(kind='json', json_extract(data,'$.a'), NULL)))",
        Rule::GeneratedColumn("g".into()),
    )
    .await;
}

#[tokio::test]
async fn a_plain_indexs_term_that_raises_takes_out_the_merged_row() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);
         CREATE INDEX t_a ON t(iif(kind='json', json_extract(data,'$.a'), 0))",
        Rule::Index("t_a".into()),
    )
    .await;
}

#[tokio::test]
async fn a_partial_indexs_condition_that_raises_takes_out_the_merged_row() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);
         CREATE INDEX t_a ON t(id) WHERE t.kind='json' AND json_extract(data,'$.a')",
        Rule::Index("t_a".into()),
    )
    .await;
}

#[tokio::test]
async fn a_unique_indexs_term_that_raises_takes_out_the_merged_row() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL);
         CREATE UNIQUE INDEX t_a ON t(iif(kind='json', json_extract(data,'$.a'), id))",
        Rule::Index("t_a".into()),
    )
    .await;
}

/// SQLite refuses `date('now')` where it judges a row, though a query takes it.
#[tokio::test]
async fn a_check_that_reads_the_clock_on_merged_values_takes_the_row_out() {
    let schema = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL,
        data TEXT NOT NULL, CONSTRAINT dated CHECK(kind <> 'date' OR date(data) IS NOT NULL))";
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], schema, SqlFunctions::default()).await;
    concurrently(
        &ana,
        &ben,
        "INSERT INTO t VALUES('1','plain','2026-01-01')",
        "UPDATE t SET kind='date'",
        "UPDATE t SET data='now'",
    )
    .await;
    assert_taken_out(&ana, &ben, "t", &[Rule::Check("dated".into())]);
    close([ana, ben]).await;
}

/// `strict(kind, data)`, which refuses the data `refused` of the `strict` kind
/// with `refusal`.
fn strict(refused: &'static str, refusal: fn() -> Error) -> SqlFunctions {
    SqlFunctions::default().scalar(
        "strict",
        2,
        Determinism::Deterministic { version: 1 },
        move |arguments| {
            let kind = arguments.get::<String>(0)?;
            let data = arguments.get::<String>(1)?;
            if kind == "strict" && data == refused {
                return Err(refusal());
            }
            Ok(1)
        },
    )
}

fn bad_data() -> Error {
    Error::UserFunctionError("bad data".into())
}

const STRICT_KIND: &str = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL,
    data TEXT NOT NULL, CONSTRAINT accepted CHECK(strict(kind, data)))";

const STRICT_SEED: &str = "INSERT INTO t VALUES('1','loose','good')";

#[tokio::test]
async fn a_function_that_refuses_a_merged_rows_values_takes_the_row_out() {
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], STRICT_KIND, strict("bad", bad_data)).await;
    concurrently(&ana, &ben, STRICT_SEED, "UPDATE t SET kind='strict'", "UPDATE t SET data='bad'")
        .await;
    assert_taken_out(&ana, &ben, "t", &[Rule::Check("accepted".into())]);
    comes_back(&ana, &ben, "INSERT INTO t VALUES('1','strict','good')", &["1 strict good"]).await;
    close([ana, ben]).await;
}

/// Ana's delete would set Ben's link to NULL, which the link's generated
/// column or index can't take: the link is taken out under its foreign key.
async fn set_null_takes_the_child_out(schema: &'static str) {
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["notes", "links"], schema, SqlFunctions::default()).await;
    sql(&ana, "INSERT INTO notes VALUES('43'),('44')").await.unwrap();
    deliver(&ana, &ben).await;
    sql(&ana, "DELETE FROM notes WHERE id='43'").await.unwrap();
    sql(&ben, "INSERT INTO links(id,note_id,label) VALUES('6','43','x')").await.unwrap();
    deliver(&ana, &ben).await;
    deliver(&ben, &ana).await;
    let key = ForeignKey::new(["note_id"], "notes", ["id"]);
    assert_taken_out(&ana, &ben, "links", &[Rule::ForeignKey(key)]);
    close([ana, ben]).await;
}

#[tokio::test]
async fn a_set_null_that_makes_a_generated_not_null_column_null_takes_the_child_out() {
    let schema = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY);
        CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,
          note_id TEXT REFERENCES notes(id) ON DELETE SET NULL, label TEXT,
          shown TEXT AS (nullif(coalesce(note_id, label), 'x')) NOT NULL)";
    set_null_takes_the_child_out(schema).await;
}

#[tokio::test]
async fn a_set_null_that_makes_an_index_raise_takes_the_child_out() {
    let schema = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY);
        CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,
          note_id TEXT REFERENCES notes(id) ON DELETE SET NULL, label TEXT);
        CREATE INDEX unlinked ON links(iif(note_id IS NULL, json_extract(label,'$'), 0))";
    set_null_takes_the_child_out(schema).await;
}

const MANY: &str = "
CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, a TEXT, b TEXT,
  g TEXT AS (coalesce(a, b)) NOT NULL);
CREATE TABLE u(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
  CONSTRAINT readable CHECK(kind <> 'json' OR json_extract(data,'$.a') = 1));
CREATE TABLE v(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
  title TEXT);
CREATE INDEX v_a ON v(iif(kind='json', json_extract(data,'$.a'), 0));
CREATE UNIQUE INDEX v_title ON v(lower(title));";

const MANY_TABLES: [&str; 3] = ["t", "u", "v"];

/// Each table's rows, with what SQLite computes.
fn shown(db: &StoreDatabase) -> Vec<Vec<String>> {
    MANY_TABLES.iter().map(|name| lines(db, &format!("SELECT * FROM {name} ORDER BY id"))).collect()
}

/// `snapshot` without its `taken_out` losses, so the device that loads it
/// must find each row its author took out.
fn without_losses(snapshot: &SnapshotFrames, taken_out: usize) -> Vec<u8> {
    edited(snapshot, |header, records| {
        let removed = |record: &SnapshotRecord| matches!(record, SnapshotRecord::Loss(_));
        assert_eq!(records.iter().filter(|record| removed(record)).count(), taken_out);
        records.retain(|record| !removed(record));
        header.counts[coven_format::snapshot::section::LOSS] -= taken_out as u64;
    })
}

/// A device loads Ana's snapshot of rows that fail and ends with the rows and
/// the losses of the devices that applied the writes. With `unjudged`, every
/// removal the snapshot's author made is undone, so the loading device's own
/// rules must find each row.
async fn a_device_loads_failing_rows(unjudged: bool) {
    let ids = SequentialIds::new();
    let (_stores, ana, ben) = devices(&ids, &MANY_TABLES, MANY, SqlFunctions::default()).await;
    concurrently(
        &ana,
        &ben,
        r#"INSERT INTO t(id,a,b) VALUES('1','x','y'),('2','kept',NULL);
           INSERT INTO u VALUES('1','plain','{"a":1}'),('2','json','{"a":1}');
           INSERT INTO v VALUES('1','plain','{"a":1}','one'),('2','json','{"a":1}','two')"#,
        "UPDATE t SET a=NULL WHERE id='1';
         UPDATE u SET kind='json' WHERE id='1';
         UPDATE v SET kind='json' WHERE id='1';
         INSERT INTO v VALUES('3','plain','{}','Title')",
        "UPDATE t SET b=NULL WHERE id='1';
         UPDATE u SET data='not json' WHERE id='1';
         UPDATE v SET data='not json' WHERE id='1';
         INSERT INTO v VALUES('4','plain','{}','title')",
    )
    .await;
    assert_eq!(shown(&ben), shown(&ana));
    assert_eq!(losses(&ana).len(), 4);
    assert_eq!(losses(&ben), losses(&ana));
    let snapshot = frames(&ana, Audience::Store).await;
    let body = match unjudged {
        false => snapshot.concat(),
        true => without_losses(&snapshot, 4),
    };
    let store = TestStore::with_ids(&ids);
    let carol = store.schema(tables(&MANY_TABLES), MANY).await.unwrap();
    load_one(&carol, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(body))
        .await
        .unwrap();
    assert_eq!(shown(&carol), shown(&ana));
    assert_eq!(losses(&carol), losses(&ana));
    assert_rules_settled(&carol);
    close([ana, ben, carol]).await;
}

#[tokio::test]
async fn a_reload_keeps_the_removals_its_snapshot_records() {
    a_device_loads_failing_rows(false).await;
}

#[tokio::test]
async fn a_reload_takes_out_the_rows_that_fail_and_shows_the_rest() {
    a_device_loads_failing_rows(true).await;
}

/// A table with a CHECK that can be false, one that can raise, a stored
/// generated column and a unique index that reads it.
const CHECKED: &str = "
CREATE TABLE c(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL,
  low INTEGER NOT NULL, high INTEGER NOT NULL, kind TEXT NOT NULL, data TEXT NOT NULL,
  title TEXT NOT NULL, slug TEXT AS (lower(title)) STORED,
  CONSTRAINT ordered CHECK(low < high),
  CONSTRAINT readable CHECK(kind <> 'json' OR json_extract(data,'$.a') = 1));
CREATE UNIQUE INDEX c_slug ON c(audience, slug);";

/// The id of `CHECKED`'s row `number`, which sorts as the number does.
fn uuid(number: usize) -> String {
    format!("00000000-0000-4000-8000-{number:012}")
}

/// A load judges a table's rows a batch at a time, with the verdicts the
/// devices that applied the writes reached one row at a time. Of three
/// batches, the CHECK raises on a row in the middle of the first, the second
/// starts with a row the other CHECK is false of, and each row of the third
/// passes its schema, two of them claiming one generated value.
#[tokio::test]
async fn a_reload_judges_batches_as_it_judges_each_row() {
    const BATCH: usize = JUDGED_AT_ONCE as usize;
    let ids = SequentialIds::new();
    let declared =
        vec![SyncedTable::new("c", RowIdentity::IndependentUuid).audience_column("audience")];
    let (_stores, ana, ben) =
        devices_of(&ids, declared.clone(), CHECKED, SqlFunctions::default()).await;
    let leaked = |statement: String| -> &'static str { statement.leak() };
    let insert = "INSERT INTO c(id,audience,low,high,kind,data,title)";
    let seeded = 2 * BATCH + 10;
    let seed = leaked(format!(
        r#"{insert} WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<{last})
           SELECT printf('00000000-0000-4000-8000-%012d',i),'store',1,10,'plain','{{"a":1}}',
             'Title '||i FROM n"#,
        last = seeded - 1
    ));
    let (raises, is_false) = (uuid(BATCH / 2), uuid(BATCH));
    let anas = leaked(format!(
        "UPDATE c SET kind='json' WHERE id='{raises}';
         UPDATE c SET low=5 WHERE id='{is_false}';
         {insert} VALUES('{}','store',1,10,'plain','{{}}','Same')",
        uuid(seeded)
    ));
    let bens = leaked(format!(
        "UPDATE c SET data='not json' WHERE id='{raises}';
         UPDATE c SET high=3 WHERE id='{is_false}';
         {insert} VALUES('{}','store',1,10,'plain','{{}}','same')",
        uuid(seeded + 1)
    ));
    concurrently(&ana, &ben, seed, anas, bens).await;
    let shown = |db: &StoreDatabase| lines(db, "SELECT * FROM c ORDER BY id");
    assert_eq!(shown(&ben), shown(&ana));
    assert_eq!(shown(&ana).len(), seeded + 2 - 3);
    assert_eq!(losses(&ben), losses(&ana));
    let snapshot = frames(&ana, Audience::Store).await;
    let store = TestStore::with_ids(&ids);
    let carol = store.schema(declared, CHECKED).await.unwrap();
    load_one(
        &carol,
        id(Audience::Store),
        snapshot.prefix.clone(),
        Cursor::new(without_losses(&snapshot, 3)),
    )
    .await
    .unwrap();
    assert_eq!(shown(&carol), shown(&ana));
    assert_eq!(losses(&carol), losses(&ana));
    assert_rules_settled(&carol);
    // The removal rules leave their own row, numbered 1, and the load left no
    // batch's row in any table it judged them in.
    for table in ["_coven_part_0_c", "_coven_part_1_c", "_coven_part_2_c", "_coven_eval_c"] {
        let left = format!("temp.{table} WHERE coven_ordinal<>1");
        assert_eq!(count(&carol, &left), 0, "{table}");
    }
    close([ana, ben, carol]).await;
}

/// Two rows swap their unique titles, so one of them has to take another value
/// for a moment. The index raises on the values coven makes up, which are
/// digits, so the device applies the swap another way.
#[tokio::test]
async fn a_swap_applies_where_an_index_raises_on_each_stand_in() {
    let schema = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL UNIQUE);
        CREATE INDEX t_words ON t(iif(title GLOB '[0-9]*', json_extract(title || 'x', '$'), 0))";
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], schema, SqlFunctions::default()).await;
    sql(&ana, "INSERT INTO t VALUES('1','a'),('2','b')").await.unwrap();
    deliver(&ana, &ben).await;
    sql(
        &ana,
        "UPDATE t SET title='c' WHERE id='1'; UPDATE t SET title='a' WHERE id='2';
         UPDATE t SET title='b' WHERE id='1'",
    )
    .await
    .unwrap();
    deliver(&ana, &ben).await;
    for db in [&ana, &ben] {
        assert_eq!(lines(db, "SELECT * FROM t ORDER BY id"), ["1 b", "2 a"]);
        assert!(losses(db).is_empty());
    }
    close([ana, ben]).await;
}

/// Two rows name each other and both go. Deleting row 1 first would set row
/// 2's reference to NULL, on which the index raises, and no placeholder passes
/// the generated column, so row 2 goes first.
#[tokio::test]
async fn rows_that_name_each_other_go_in_the_order_an_index_takes() {
    let schema = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY,
          parent TEXT REFERENCES t(id) ON DELETE SET NULL, label TEXT NOT NULL,
          short TEXT AS (iif(parent IS NULL OR length(parent) = 1, 'y', NULL)) NOT NULL);
        CREATE INDEX unlinked ON t(iif(parent IS NULL, json_extract(label,'$'), 0))";
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], schema, SqlFunctions::default()).await;
    sql(&ana, "INSERT INTO t(id,parent,label) VALUES('1','2','1'),('2','1','x')").await.unwrap();
    deliver(&ana, &ben).await;
    sql(&ana, "DELETE FROM t WHERE id='2'; DELETE FROM t WHERE id='1'").await.unwrap();
    deliver(&ana, &ben).await;
    for db in [&ana, &ben] {
        assert_eq!(count(db, "t"), 0);
        assert!(losses(db).is_empty());
    }
    close([ana, ben]).await;
}

/// The temporary names coven judges a table's parts under are its own, whatever
/// the app's tables are called.
#[tokio::test]
async fn tables_named_like_each_others_parts_open() {
    let schema = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, a TEXT);
        CREATE INDEX t_a ON t(lower(a));
        CREATE TABLE t_index(id TEXT NOT NULL PRIMARY KEY, a TEXT CHECK(a <> ''));";
    let (_stores, ana, ben) =
        devices(&SequentialIds::new(), &["t", "t_index"], schema, SqlFunctions::default()).await;
    close([ana, ben]).await;
}

/// A generated column named as a function is isn't read by a CHECK that calls
/// that function, so its failure isn't the CHECK's.
#[tokio::test]
async fn a_part_fails_for_the_columns_it_reads_alone() {
    a_json_reading_of_plain_text(
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL, data TEXT NOT NULL,
         due TEXT, date AS (iif(kind='json', json_extract(data,'$.a'), NULL)),
         CONSTRAINT dated CHECK(due IS NULL OR date(due) IS NOT NULL))",
        Rule::GeneratedColumn("date".into()),
    )
    .await;
}

/// Ana writes `seed` and Ben applies it, then Ana writes `update`, which
/// Ben's device can't apply: `change` sets his device up to fail. The apply
/// returns its error and takes no row of his out.
async fn fails_the_apply(
    stores: [TestStore; 2],
    ana: StoreDatabase,
    ben: StoreDatabase,
    seed: &'static str,
    update: &'static str,
    change: impl AsyncFnOnce(&TestStore, StoreDatabase) -> StoreDatabase,
) -> DbError {
    sql(&ana, seed).await.unwrap();
    deliver(&ana, &ben).await;
    let ben = change(&stores[1], ben).await;
    let before = lines(&ben, "SELECT * FROM t");
    sql(&ana, update).await.unwrap();
    let write = coven_database::test_support::records(&ana).pop().unwrap();
    let error = ben.receive(write.into()).await.unwrap_err();
    assert_eq!(lines(&ben, "SELECT * FROM t"), before);
    assert_eq!(count(&ben, "_coven_lost"), 0);
    close([ana, ben]).await;
    error
}

#[tokio::test]
async fn a_local_triggers_error_takes_no_row_out() {
    let (stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], COALESCED, SqlFunctions::default()).await;
    let error = fails_the_apply(
        stores,
        ana,
        ben,
        "INSERT INTO t(id,a,b) VALUES('1','x','y')",
        "UPDATE t SET a='z'",
        async |_, ben| {
            ben.inspect_writer(|db, _| {
                db.batch(
                    "CREATE TRIGGER breaks AFTER UPDATE ON t BEGIN
                       SELECT json_extract('not json','$'); END",
                )
                .unwrap()
            });
            ben
        },
    )
    .await;
    assert!(error.to_string().contains("malformed JSON"), "{error}");
}

/// SQLite gives a function it doesn't know the code it gives a row's SQL
/// error, as it prepares the statement.
#[tokio::test]
async fn a_function_this_open_didnt_register_takes_no_row_out() {
    let (stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], STRICT_KIND, strict("bad", bad_data)).await;
    let error = fails_the_apply(
        stores,
        ana,
        ben,
        STRICT_SEED,
        "UPDATE t SET data='other'",
        async |store, ben| {
            ben.close().await.unwrap();
            store.schema(tables(&["t"]), STRICT_KIND).await.unwrap()
        },
    )
    .await;
    assert!(error.to_string().contains("no such function: strict"), "{error}");
}

/// A full disk as SQLite evaluates a row is the device's failure, not the
/// row's. The function stands in for the disk: it returns SQLite's code alone.
#[tokio::test]
async fn a_full_disk_takes_no_row_out() {
    let (stores, ana, ben) =
        devices(&SequentialIds::new(), &["t"], STRICT_KIND, strict("bad", bad_data)).await;
    let full = || Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_FULL), None);
    let error = fails_the_apply(
        stores,
        ana,
        ben,
        STRICT_SEED,
        "UPDATE t SET kind='strict', data='full'",
        async |store, ben| {
            ben.close().await.unwrap();
            let builder = store.builder(tables(&["t"]), migrations(STRICT_KIND));
            builder.sql_functions(strict("full", full)).open().await.unwrap()
        },
    )
    .await;
    assert!(error.is_disk(), "{error:?}");
}

/// A collation that a CHECK alone names, which this open didn't register,
/// fails the apply that needs it, and the open succeeds.
#[tokio::test]
async fn a_collation_this_open_didnt_register_takes_no_row_out() {
    const SCHEMA: &str = "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL,
          CHECK(title <= 'a' COLLATE reversed))";
    let reversed =
        SqlFunctions::default().collation("reversed", 1, |left: &str, right: &str| right.cmp(left));
    let (stores, ana, ben) = devices(&SequentialIds::new(), &["t"], SCHEMA, reversed).await;
    let error = fails_the_apply(
        stores,
        ana,
        ben,
        "INSERT INTO t VALUES('1','m')",
        "UPDATE t SET title='n'",
        async |store, ben| {
            ben.close().await.unwrap();
            store.schema(tables(&["t"]), SCHEMA).await.unwrap()
        },
    )
    .await;
    assert!(error.to_string().contains("no such collation sequence"), "{error}");
}

/// A trigger's error as coven tries a placeholder title fails the apply too.
#[tokio::test]
async fn a_local_triggers_error_during_a_swap_takes_no_row_out() {
    let (stores, ana, ben) = devices(
        &SequentialIds::new(),
        &["t"],
        "CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL UNIQUE)",
        SqlFunctions::default(),
    )
    .await;
    let error = fails_the_apply(
        stores,
        ana,
        ben,
        "INSERT INTO t VALUES('1','a'),('2','b')",
        "UPDATE t SET title='c' WHERE id='1'; UPDATE t SET title='a' WHERE id='2';
         UPDATE t SET title='b' WHERE id='1'",
        async |_, ben| {
            ben.inspect_writer(|db, _| {
                db.batch(
                    "CREATE TRIGGER breaks AFTER UPDATE ON t BEGIN
                       SELECT json_extract('not json','$'); END",
                )
                .unwrap()
            });
            ben
        },
    )
    .await;
    assert!(error.to_string().contains("malformed JSON"), "{error}");
}
