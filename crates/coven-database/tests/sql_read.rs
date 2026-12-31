//! The app's SQL reads of a store.
use coven_database::test_support::snapshots::{frames, id, load_one};
use coven_database::test_support::TestStore;
use coven_database::test_support::{notes, sql, NOTES};
use coven_database_base::DbError;
use coven_database_domains::sql::sql_read::*;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::io::Cursor;

/// One read, written once for either context.
fn pantry_title(sql: &impl SqlRead) -> sqlive::rusqlite::Result<String> {
    sql.query_row("SELECT title FROM notes WHERE id='pantry'", [], |r| r.get(0))
}

/// A read written for either context runs inside a write, where it sees what
/// the write has changed, and in a read, where it sees what committed.
#[tokio::test]
async fn one_read_runs_inside_a_write_and_in_a_read() {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    let seen = database
        .write(|context| {
            context.execute("INSERT INTO notes(id,title) VALUES('pantry','Pantry')", [])?;
            Ok(pantry_title(&context)?)
        })
        .await
        .unwrap();
    assert_eq!(seen, "Pantry");
    let read = database.read(|context| Ok::<_, DbError>(pantry_title(&context)?)).await.unwrap();
    assert_eq!(read, "Pantry");
    database.close().await.unwrap();
}

const PANTRY: &str = "SELECT title FROM notes WHERE id = :id";

/// `PANTRY` with the footprint built against `NOTES`, as an app's build
/// compiles it.
fn compiled() -> sqlive::CompiledStatement {
    let probe = sqlive::SchemaProbe::open(&[NOTES.to_owned()], &[], &[]).unwrap();
    let plan = probe.compiled_footprint(PANTRY).unwrap().unwrap().encode();
    sqlive::CompiledStatement::new(PANTRY, plan.leak())
}

fn compiled_title(
    sql: &impl SqlRead,
    statement: sqlive::CompiledStatement,
) -> sqlive::rusqlite::Result<Vec<String>> {
    sql.query_compiled(statement, &[(":id", &"pantry")], |r| r.get(0))
}

/// A read compiled against the app's schema runs inside a write and in a
/// read, on a store whose open checked its schema, which also holds coven's
/// objects, against the build's fingerprint. On a store whose open checked
/// none, the read fails.
#[tokio::test]
async fn a_compiled_read_runs_in_either_context_once_the_open_checked_the_schema() {
    let store = TestStore::new();
    let database = store.checked_schema(notes(), NOTES).await.unwrap();
    let statement = compiled();
    let seen = database
        .write(move |context| {
            context.execute("INSERT INTO notes(id,title) VALUES('pantry','Pantry')", [])?;
            Ok(compiled_title(&context, statement)?)
        })
        .await
        .unwrap();
    assert_eq!(seen, ["Pantry"]);
    let read = database
        .read(move |context| Ok::<_, DbError>(compiled_title(&context, statement)?))
        .await
        .unwrap();
    assert_eq!(read, ["Pantry"]);
    database.close().await.unwrap();
    let database = store.schema(notes(), NOTES).await.unwrap();
    let failed = database
        .read(move |context| Ok::<_, DbError>(compiled_title(&context, statement)?))
        .await
        .unwrap_err();
    assert!(matches!(failed, DbError::CompiledSchemaUnchecked), "{failed:?}");
    database.close().await.unwrap();
}

/// A store whose open checked its schema refuses a change of it, but for the
/// indexes that a load drops and makes again: the schema after the load is the
/// one the reads were compiled against. The load makes them again for a table
/// with a TEXT primary key too, on which coven puts a trigger of its own, and
/// the planner's statistics of them are gathered after it.
#[tokio::test]
async fn a_compiled_read_runs_after_a_load_made_the_indexes_again() {
    // `after` comes after the indexes in the schema table, and stays.
    const INDEXED: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);
         CREATE INDEX notes_title ON notes(title);
         CREATE INDEX notes_long ON notes(length(title)) WHERE length(title)>20;
         CREATE TABLE after(id INTEGER PRIMARY KEY);";
    let ids = SequentialIds::new();
    let [written, loaded] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let author = written.schema(notes(), INDEXED).await.unwrap();
    sql(&author, "INSERT INTO notes(id,title) VALUES('pantry','Pantry'),('cellar','Cellar')")
        .await
        .unwrap();
    // Enough rows that the writer's commit has the statistics gathered.
    sql(
        &author,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1200)
         INSERT INTO notes(id,title) SELECT 'note '||i,'Note '||i FROM n",
    )
    .await
    .unwrap();
    let database = loaded.checked_schema(notes(), INDEXED).await.unwrap();
    database.inspect_writer(|db, _| db.test_fill_without_indexes_from(0));
    // All but SQLite's tables of the planner's statistics, which the run after
    // the load makes.
    let schema = || {
        database.inspect_writer(|db, _| {
            db.query(
                "SELECT type,name,sql FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_stat*'
                 ORDER BY type,name",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                    ))
                },
            )
            .unwrap()
        })
    };
    // The schema table lists an index that was made again after what stayed.
    let made_again = || {
        database.inspect_writer(|db, _| {
            db.query_row(
                "SELECT (SELECT rowid FROM main.sqlite_schema WHERE name='notes_title')
                     > (SELECT rowid FROM main.sqlite_schema WHERE name='after')",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
        })
    };
    let before = schema();
    assert!(!made_again());
    let mut statistics = database.report_statistics_runs();
    let snapshot = frames(&author, Audience::Store).await;
    load_one(
        &database,
        id(Audience::Store),
        snapshot.prefix.clone(),
        Cursor::new(snapshot.concat()),
    )
    .await
    .unwrap();
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, statistics.recv())
        .await
        .expect("the statistics are gathered")
        .expect("the store stays open");
    assert_eq!(schema(), before);
    assert!(made_again());
    let counted = database.inspect_writer(|db, _| {
        db.query_row("SELECT stat FROM sqlite_stat1 WHERE idx='notes_title'", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap()
    });
    assert!(counted.starts_with("1202 "), "{counted}");
    let probe = sqlive::SchemaProbe::open(&[INDEXED.to_owned()], &[], &[]).unwrap();
    let plan = probe.compiled_footprint(PANTRY).unwrap().unwrap().encode();
    let statement = sqlive::CompiledStatement::new(PANTRY, plan.leak());
    let read = database
        .read(move |context| Ok::<_, DbError>(compiled_title(&context, statement)?))
        .await
        .unwrap();
    assert_eq!(read, ["Pantry"]);
    for database in [author, database] {
        database.close().await.unwrap();
    }
}

/// The title of the note `id`, as a generated read: its statement, its row
/// and its plan, which `compiled` builds as an app's build does.
struct TitleOf {
    id: &'static str,
}

impl sqlive_compose::Statement for TitleOf {
    fn sql(&self) -> &'static str {
        PANTRY
    }

    fn params(&self) -> Vec<(&'static str, &dyn sqlive::rusqlite::ToSql)> {
        vec![(":id", &self.id)]
    }
}

impl sqlive_compose::Returning for TitleOf {
    type Row = String;

    fn read(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<String> {
        row.get(0)
    }
}

impl sqlive_compose::Read for TitleOf {
    fn footprint(&self) -> &'static [u8] {
        compiled().footprint
    }
}

/// `fetch` gives every row of a generated read, bound by the statement's own
/// parameters, and `fetch_row` its first, or `QueryReturnedNoRows`.
#[tokio::test]
async fn a_generated_read_is_fetched_by_its_type() {
    let store = TestStore::new();
    let database = store.checked_schema(notes(), NOTES).await.unwrap();
    database
        .write(|context| {
            context.execute("INSERT INTO notes(id,title) VALUES('pantry','Pantry')", [])?;
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    database
        .read(|context| {
            assert_eq!(context.fetch(&TitleOf { id: "pantry" })?, ["Pantry"]);
            assert_eq!(context.fetch_row(&TitleOf { id: "pantry" })?, "Pantry");
            assert!(context.fetch(&TitleOf { id: "cellar" })?.is_empty());
            assert!(matches!(
                context.fetch_row(&TitleOf { id: "cellar" }),
                Err(sqlive::rusqlite::Error::QueryReturnedNoRows)
            ));
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    database.close().await.unwrap();
}
