use crate::test_support::{next_result, TestStore};
use crate::write::tests::{notes, NOTES};
use coven_database_base::live_reads::{Both, Maybe, ReadAs};
use coven_database_base::DbError;
use sqlive::rusqlite::{Row, ToSql};
use sqlive::CompiledStatement;
use sqlive_compose::{Read, Returning, Statement};
use std::sync::OnceLock;

/// `sql` with the footprint built against `NOTES`, as an app's build
/// compiles it.
fn compiled(sql: &'static str) -> CompiledStatement {
    let probe = sqlive::SchemaProbe::open(&[NOTES.to_owned()], &[], &[]).unwrap();
    let plan = probe.compiled_footprint(sql).unwrap().unwrap().encode();
    CompiledStatement::new(sql, plan.leak())
}

/// The ids of the notes titled `title`, as an app's build compiles the read.
struct Titled {
    title: String,
}

const TITLED: &str = "SELECT n.id FROM notes AS n WHERE n.title = :title ORDER BY n.id";

impl Statement for Titled {
    fn sql(&self) -> &'static str {
        TITLED
    }

    fn params(&self) -> Vec<(&'static str, &dyn ToSql)> {
        vec![(":title", &self.title)]
    }
}

impl Returning for Titled {
    type Row = String;

    fn read(row: &Row<'_>) -> sqlive::rusqlite::Result<String> {
        row.get(0)
    }
}

impl Read for Titled {
    fn footprint(&self) -> &'static [u8] {
        static COMPILED: OnceLock<CompiledStatement> = OnceLock::new();
        COMPILED.get_or_init(|| compiled(TITLED)).footprint
    }
}

/// How many notes there are, as an app's build compiles the read.
struct Counted;

const COUNTED: &str = "SELECT count(*) FROM notes AS n";

impl Statement for Counted {
    fn sql(&self) -> &'static str {
        COUNTED
    }

    fn params(&self) -> Vec<(&'static str, &dyn ToSql)> {
        Vec::new()
    }
}

impl Returning for Counted {
    type Row = i64;

    fn read(row: &Row<'_>) -> sqlive::rusqlite::Result<i64> {
        row.get(0)
    }
}

impl Read for Counted {
    fn footprint(&self) -> &'static [u8] {
        static COMPILED: OnceLock<CompiledStatement> = OnceLock::new();
        COMPILED.get_or_init(|| compiled(COUNTED)).footprint
    }
}

/// The read a request picks, its rows read as text whichever it is.
fn picked(titled: &Option<String>) -> Result<ReadAs<String>, DbError> {
    Ok(match titled {
        Some(title) => ReadAs::new(Titled { title: title.clone() }, |id| id),
        None => ReadAs::new(Counted, |count| count.to_string()),
    })
}

/// A live query whose request picks one of two compiled reads, each with its
/// own row type, reads each one's rows as one type, and runs again for a
/// write to what the read it picked reads.
#[tokio::test]
async fn a_request_picks_which_read_runs_and_its_rows_read_as_one_type() {
    let store = TestStore::new();
    let db = store.checked_schema(notes(), NOTES).await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('a','Plan')").await.unwrap();
    let mut query: coven_database_base::ReconfigurableLiveQuery<_, _, DbError> =
        db.subscribe_reconfigurable(None, picked);
    assert_eq!(query.next_inline().await.unwrap().result.unwrap(), ["1"]);
    query.requests().set(Some("Plan".into())).unwrap();
    assert_eq!(query.next_inline().await.unwrap().result.unwrap(), ["a"]);
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('b','Plan')").await.unwrap();
    assert_eq!(query.next_inline().await.unwrap().result.unwrap(), ["a", "b"]);
    db.close().await.unwrap();
}

/// The reads a live query runs read once in a one-shot read, as they would
/// in a run: two reads on one snapshot return each one's rows.
#[tokio::test]
async fn a_one_shot_read_runs_the_reads_a_live_query_runs() {
    let store = TestStore::new();
    let db = store.checked_schema(notes(), NOTES).await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('a','Plan')").await.unwrap();
    let both = Both(Titled { title: "Plan".into() }, Counted);
    let read = db.read(move |sql| sql.reads(&both)).await.unwrap();
    assert_eq!(read, (vec!["a".to_owned()], vec![1]));
    let mut live = db.subscribe::<_, DbError>(Both(Titled { title: "Plan".into() }, Counted));
    assert_eq!(next_result(&mut live).await.unwrap(), read);
    db.close().await.unwrap();
}

/// Two reads whose requests pick them run on one snapshot: a request with no
/// second read returns the first side's rows alone, and one write that changes
/// both sides gives one result with both changes.
#[tokio::test]
async fn a_pair_reads_one_snapshot_whichever_reads_it_holds() {
    let store = TestStore::new();
    let db = store.checked_schema(notes(), NOTES).await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('a','Plan')").await.unwrap();
    let mut query: coven_database_base::ReconfigurableLiveQuery<_, _, DbError> = db
        .subscribe_reconfigurable(None, |titled: &Option<String>| {
            let second = Maybe::try_new(titled.clone(), |title| picked(&Some(title.clone())))?;
            Ok(Both(picked(&None)?, second))
        });
    let counted = query.next_inline().await.unwrap().result.unwrap();
    assert_eq!(counted, (vec!["1".to_owned()], None));
    query.requests().set(Some("Plan".into())).unwrap();
    let named = query.next_inline().await.unwrap().result.unwrap();
    assert_eq!(named, (vec!["1".to_owned()], Some(("Plan".to_owned(), vec!["a".to_owned()]))));
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('b','Plan')").await.unwrap();
    let written = query.next_inline().await.unwrap().result.unwrap();
    let ids = vec!["a".to_owned(), "b".to_owned()];
    assert_eq!(written, (vec!["2".to_owned()], Some(("Plan".to_owned(), ids))));
    assert!(!query.is_marked_for_rerun());
    db.close().await.unwrap();
}

/// A pair whose sides both have no request reads nothing, so no write runs it
/// again.
#[tokio::test]
async fn a_pair_with_no_request_runs_no_statement() {
    let store = TestStore::new();
    let db = store.checked_schema(notes(), NOTES).await.unwrap();
    let nothing = || Maybe::new(None::<String>, |title| Titled { title: title.clone() });
    let mut query = db.subscribe::<_, DbError>(Both(nothing(), nothing()));
    assert_eq!(query.run_changed().unwrap().unwrap(), (None, None));
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('a','Plan')").await.unwrap();
    assert!(!query.is_marked_for_rerun());
    db.close().await.unwrap();
}

/// A write to a row that either side of a pair reads runs the pair again, and
/// a write to a row that neither reads does not.
#[tokio::test]
async fn a_write_reruns_a_pair_for_either_side() {
    let store = TestStore::new();
    let db = store.checked_schema(notes(), NOTES).await.unwrap();
    let titled = |title: &str| Titled { title: title.into() };
    let mut query = db.subscribe::<_, DbError>(Both(titled("Plan"), titled("List")));
    assert_eq!(query.run_changed().unwrap().unwrap(), (vec![], vec![]));
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('a','Plan')").await.unwrap();
    assert!(query.is_marked_for_rerun());
    assert_eq!(query.run_changed().unwrap().unwrap(), (vec!["a".to_owned()], vec![]));
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('b','List')").await.unwrap();
    assert!(query.is_marked_for_rerun());
    let both = (vec!["a".to_owned()], vec!["b".to_owned()]);
    assert_eq!(query.run_changed().unwrap().unwrap(), both);
    crate::write::tests::sql(&db, "INSERT INTO notes(id,title) VALUES('c','Other')").await.unwrap();
    assert!(!query.is_marked_for_rerun());
    db.close().await.unwrap();
}
