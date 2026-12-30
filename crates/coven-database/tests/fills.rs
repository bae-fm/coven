//! An app's fills: the SQL that stands in for the triggers of local tables in a
//! load that brings most of the rows they follow (§9.4, §16.5), what the open
//! refuses, and the check for an app's tests.

use coven_database::test_support::joining::{dan, registered};
use coven_database::test_support::snapshots::{frames, id, load_one, stream};
use coven_database::test_support::{compiled, contents, fingerprint, sql, sync_functions};
use coven_database::test_support::{files, TestStore};
use coven_database::{DatabaseBuilder, Fill, FillCheckError, FillProblem, StoreDatabase};
use coven_database_base::{DbError, OpenError, Provenance, RowIdentity, SchemaError, SyncedTable};
use coven_database_transactions::{Migration, SnapshotSource};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::io::Cursor;
use std::sync::{Arc, Mutex};

/// Notes in folders, with a search index that a chain of triggers keeps, a
/// count of each folder's notes, and a table beside each synced one in which a
/// trigger notes each row it ran for.
const SCHEMA: &str = "
CREATE TABLE folders(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, folder TEXT NOT NULL REFERENCES folders(id),
    title TEXT NOT NULL);
CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE areas(id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES areas(id));
CREATE TABLE title_index(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);
CREATE TABLE initials(id TEXT NOT NULL PRIMARY KEY, initial TEXT NOT NULL);
CREATE TABLE folder_notes(folder TEXT NOT NULL PRIMARY KEY, notes INTEGER NOT NULL);
CREATE TABLE ran(run INTEGER NOT NULL PRIMARY KEY, how TEXT NOT NULL);
CREATE TABLE tag_ran(run INTEGER NOT NULL PRIMARY KEY, how TEXT NOT NULL);
CREATE TABLE area_ran(run INTEGER NOT NULL PRIMARY KEY, how TEXT NOT NULL);
CREATE TABLE totals(name TEXT NOT NULL PRIMARY KEY, total INTEGER NOT NULL);
CREATE TRIGGER title_in AFTER INSERT ON notes
BEGIN INSERT INTO title_index VALUES(new.id, lower(new.title)); END;
CREATE TRIGGER title_changed AFTER UPDATE OF title ON notes
BEGIN UPDATE title_index SET title=lower(new.title) WHERE id=new.id; END;
CREATE TRIGGER title_out AFTER DELETE ON notes
BEGIN DELETE FROM title_index WHERE id=old.id; END;
CREATE TRIGGER initial_in AFTER INSERT ON title_index
BEGIN INSERT INTO initials VALUES(new.id, substr(new.title,1,1)); END;
CREATE TRIGGER initial_changed AFTER UPDATE ON title_index
BEGIN UPDATE initials SET initial=substr(new.title,1,1) WHERE id=new.id; END;
CREATE TRIGGER initial_out AFTER DELETE ON title_index
BEGIN DELETE FROM initials WHERE id=old.id; END;
CREATE TRIGGER count_in AFTER INSERT ON notes
BEGIN INSERT INTO folder_notes VALUES(new.folder, 1)
    ON CONFLICT(folder) DO UPDATE SET notes=notes+1; END;
CREATE TRIGGER count_out AFTER DELETE ON notes
BEGIN UPDATE folder_notes SET notes=notes-1 WHERE folder=old.folder;
    DELETE FROM folder_notes WHERE notes=0; END;
CREATE TRIGGER count_moved AFTER UPDATE OF folder ON notes
BEGIN UPDATE folder_notes SET notes=notes-1 WHERE folder=old.folder;
    DELETE FROM folder_notes WHERE notes=0;
    INSERT INTO folder_notes VALUES(new.folder, 1)
    ON CONFLICT(folder) DO UPDATE SET notes=notes+1; END;
CREATE TRIGGER ran_note AFTER INSERT ON notes BEGIN INSERT INTO ran(how) VALUES('row'); END;
CREATE TRIGGER ran_tag AFTER INSERT ON tags BEGIN INSERT INTO tag_ran(how) VALUES('row'); END;
CREATE TRIGGER ran_area AFTER INSERT ON areas BEGIN INSERT INTO area_ran(how) VALUES('row'); END;
CREATE TRIGGER folder_stamp AFTER UPDATE OF name ON folders WHEN NOT coven_applying()
BEGIN UPDATE folders SET id=id WHERE id=new.id AND EXISTS(SELECT 1 FROM title_index); END;";

const TITLE_TRIGGERS: &[&str] =
    &["title_in", "title_changed", "title_out", "initial_in", "initial_changed", "initial_out"];

const TITLES: Fill = Fill {
    name: "titles",
    triggers: TITLE_TRIGGERS,
    tables: &["title_index", "initials"],
    sql: "DELETE FROM title_index; DELETE FROM initials;
          INSERT INTO title_index SELECT id, lower(title) FROM notes;
          INSERT INTO initials SELECT id, substr(title,1,1) FROM title_index",
};

const COUNTS: Fill = Fill {
    name: "counts",
    triggers: &["count_in", "count_out", "count_moved"],
    tables: &["folder_notes"],
    sql: "DELETE FROM folder_notes;
          INSERT INTO folder_notes SELECT folder, count(*) FROM notes GROUP BY folder",
};

/// Stands in for `ran_note`, so `ran` tells whether a load ran it for each row
/// or ran this once.
const RAN: Fill = Fill {
    name: "ran",
    triggers: &["ran_note"],
    tables: &["ran"],
    sql: "INSERT INTO ran(how) VALUES('fill')",
};

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("folders", RowIdentity::SharedKey).shared_trigger("folder_stamp"),
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("tags", RowIdentity::SharedKey),
        SyncedTable::new("areas", RowIdentity::SharedKey),
    ]
}

/// A store's builder over [`SCHEMA`] with `more` after it, with `fills`.
fn builder(store: &TestStore, more: &str, fills: &[Fill]) -> DatabaseBuilder {
    let schema = Box::leak(format!("{SCHEMA};{more}").into_boxed_str());
    let migrations = vec![Migration::addition(1, "notes", schema)];
    fills.iter().fold(store.builder(tables(), migrations), |builder, fill| builder.fill(*fill))
}

/// `builder`'s store, whose loads use a fill however few rows they bring.
async fn opened(builder: DatabaseBuilder) -> StoreDatabase {
    let db = builder.open().await.unwrap();
    db.inspect_writer(|db, _| db.test_fill_without_indexes_from(1));
    db
}

/// A source whose rows other stores load, and the ids that they share.
async fn source(more: &'static str) -> (SequentialIds, TestStore, StoreDatabase) {
    let ids = SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let db = builder(&store, more, &[]).open().await.unwrap();
    (ids, store, db)
}

async fn target(ids: &SequentialIds, fills: &[Fill]) -> (TestStore, StoreDatabase) {
    target_with(ids, "", fills).await
}

async fn target_with(
    ids: &SequentialIds,
    more: &str,
    fills: &[Fill],
) -> (TestStore, StoreDatabase) {
    let store = TestStore::with_ids(ids);
    let db = opened(builder(&store, more, fills)).await;
    (store, db)
}

/// Load `from`'s rows as they are into `into`.
async fn load(from: &StoreDatabase, into: &StoreDatabase) -> Result<(), DbError> {
    let snapshot = frames(from, Audience::Store).await;
    let plaintext = Cursor::new(snapshot.concat());
    load_one(into, id(Audience::Store), snapshot.prefix.clone(), plaintext).await
}

fn rows(db: &StoreDatabase, query: &str) -> Vec<String> {
    db.inspect_writer(|db, _| db.query(query, [], |r| r.get(0)).unwrap())
}

/// What the fills keep.
fn local(db: &StoreDatabase) -> [Vec<String>; 3] {
    [
        rows(db, "SELECT id||'='||title FROM title_index ORDER BY 1"),
        rows(db, "SELECT id||'='||initial FROM initials ORDER BY 1"),
        rows(db, "SELECT folder||'='||notes FROM folder_notes ORDER BY 1"),
    ]
}

fn ran(db: &StoreDatabase) -> Vec<String> {
    rows(db, "SELECT how FROM ran ORDER BY run")
}

/// The triggers of each table, in the order in which they were made.
fn triggers(db: &StoreDatabase) -> Vec<String> {
    rows(db, "SELECT sql FROM main.sqlite_schema WHERE type='trigger' ORDER BY tbl_name,rowid")
}

const THREE_NOTES: &str = "
    INSERT INTO folders VALUES('home','Home'),('work','Work');
    INSERT INTO notes VALUES('a','home','Apples'),('b','home','Bread'),('c','work','Cheese')";

/// Change rows of [`THREE_NOTES`] and add as many as it has, and more.
const MORE_NOTES: &str = "
    UPDATE notes SET title='Apricots' WHERE id='a';
    UPDATE notes SET folder='work' WHERE id='b';
    DELETE FROM notes WHERE id='c';
    INSERT INTO notes VALUES('d','home','Dates'),('e','home','Eggs'),('f','work','Figs'),
        ('g','work','Grapes'),('h','home','Honey')";

#[tokio::test]
async fn a_load_with_fills_leaves_the_rows_that_one_without_leaves() {
    let (ids, _source_store, a) = source("").await;
    let (_filled_store, filled) = target(&ids, &[TITLES, COUNTS, RAN]).await;
    let (_plain_store, plain) = target(&ids, &[]).await;
    let before = triggers(&filled);

    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &filled).await.unwrap();
    load(&a, &plain).await.unwrap();
    assert_eq!(local(&filled), local(&plain));
    assert_eq!(local(&filled)[0], ["a=apples", "b=bread", "c=cheese"]);
    assert_eq!(ran(&filled), ["fill"]);
    assert_eq!(ran(&plain), ["row", "row", "row"]);

    // Into a store that has rows, of which this load changes some.
    sql(&a, MORE_NOTES).await.unwrap();
    load(&a, &filled).await.unwrap();
    load(&a, &plain).await.unwrap();
    assert_eq!(local(&filled), local(&plain));
    assert_eq!(local(&filled)[2], ["home=4", "work=3"]);
    assert_eq!(ran(&filled), ["fill", "fill"]);
    assert_eq!(triggers(&filled), before);

    // A write after the load runs the triggers.
    sql(&filled, "INSERT INTO notes VALUES('i','work','Iris')").await.unwrap();
    assert!(local(&filled)[0].contains(&"i=iris".into()));
    assert_eq!(ran(&filled), ["fill", "fill", "row"]);
    for db in [a, filled, plain] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_load_of_few_rows_runs_the_triggers() {
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[TITLES, COUNTS, RAN]).await;
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    // A full snapshot that differs from the store in one row.
    sql(&a, "INSERT INTO notes VALUES('d','home','Dates')").await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(ran(&b), ["fill", "row"]);
    assert_eq!(local(&b)[2], ["home=3", "work=1"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// The fill follows notes and tags. Its rows are compared over both, so the
/// empty table alone doesn't run it.
#[tokio::test]
async fn a_load_counts_the_rows_of_the_tables_that_a_fill_follows_together() {
    const BOTH: Fill = Fill {
        triggers: &["ran_note", "ran_tag"],
        tables: &["ran", "tag_ran"],
        sql: "INSERT INTO ran(how) VALUES('fill'); INSERT INTO tag_ran(how) VALUES('fill')",
        ..RAN
    };
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[BOTH]).await;
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    sql(&a, "INSERT INTO tags VALUES('t','x'),('u','y')").await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(ran(&b), ["fill"]);
    assert_eq!(rows(&b, "SELECT how FROM tag_ran ORDER BY run"), ["fill", "row", "row"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// The removal rules write each row of a table whose references lead back to
/// itself, before the install.
#[tokio::test]
async fn a_fill_of_a_table_that_refers_to_itself_runs_in_place_of_every_trigger() {
    const AREAS: Fill = Fill {
        triggers: &["ran_area"],
        tables: &["area_ran"],
        sql: "INSERT INTO area_ran(how) VALUES('fill')",
        ..RAN
    };
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[AREAS]).await;
    sql(&a, "INSERT INTO areas VALUES('root',NULL),('wing','root'),('room','wing')").await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(rows(&b, "SELECT how FROM area_ran"), ["fill"]);
    assert_eq!(rows(&b, "SELECT id FROM areas ORDER BY id"), ["room", "root", "wing"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_fill_that_fails_leaves_the_store_and_its_triggers() {
    /// Prepares, and fails as it puts each title in twice.
    const TWICE: Fill = Fill {
        sql: "DELETE FROM title_index; DELETE FROM initials;
              INSERT INTO title_index SELECT id, title FROM notes;
              INSERT INTO title_index SELECT id, title FROM notes",
        ..TITLES
    };
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[TWICE]).await;
    sql(&a, THREE_NOTES).await.unwrap();
    let (before, before_triggers) = (contents(&b), triggers(&b));
    let failed = load(&a, &b).await;
    assert!(
        matches!(&failed, Err(DbError::FillFailed { fill, .. }) if fill == "titles"),
        "{failed:?}"
    );
    assert_eq!(contents(&b), before);
    assert_eq!(triggers(&b), before_triggers);
    sql(&b, "INSERT INTO folders VALUES('f','F'); INSERT INTO notes VALUES('n','f','New')")
        .await
        .unwrap();
    assert_eq!(local(&b)[0], ["n=new"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_load_that_registers_the_device_makes_the_joining_write_after_its_fills() {
    let (ids, _source_store, a) = source("").await;
    let store = TestStore::with_ids(&ids);
    let seen = Arc::new(Mutex::new(0));
    let reads = seen.clone();
    let b = opened(builder(&store, "", &[TITLES, COUNTS, RAN]).joining_write(move |sql, _| {
        *reads.lock().unwrap() =
            sql.query_row("SELECT count(*) FROM title_index", [], |r| r.get::<_, i64>(0))?;
        sql.execute("INSERT INTO notes VALUES('joined','home','Joined')", [])?;
        Ok(())
    }))
    .await;
    sql(&a, THREE_NOTES).await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    let mut reload = coven_database::test_support::reload::<_, std::io::Empty>(
        &b,
        vec![(id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))],
        vec![],
        Arc::new(coven_database::test_utils::TestAuthorship),
    )
    .await;
    reload.state = registered(&store, dan());
    b.load_snapshots::<coven_database::test_support::pending::Record, std::io::Empty>(reload, None)
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), 3);
    assert_eq!(local(&b)[0], ["a=apples", "b=bread", "c=cheese", "joined=joined"]);
    assert_eq!(ran(&b), ["fill", "row"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A store opened with the schema that its build compiled against refuses
/// every change of its schema but a fill's.
#[tokio::test]
async fn a_load_fills_in_a_store_whose_schema_the_open_compared() {
    let (ids, _source_store, a) = source("").await;
    let store = TestStore::with_ids(&ids);
    let checked =
        store.checked_builder(tables(), vec![Migration::addition(1, "notes", SCHEMA)], &[SCHEMA]);
    let b = opened(checked.fill(TITLES).fill(COUNTS).fill(RAN)).await;
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(ran(&b), ["fill"]);
    assert_eq!(local(&b)[2], ["home=2", "work=1"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

const FILE_SIZES: &str = "CREATE TABLE sizes(id TEXT NOT NULL PRIMARY KEY, size INTEGER NOT NULL);
CREATE TRIGGER size_in AFTER INSERT ON coven_files
BEGIN INSERT INTO sizes VALUES(new.id, new.size); END;
CREATE TRIGGER size_out AFTER DELETE ON coven_files
BEGIN DELETE FROM sizes WHERE id=old.id; END";

#[tokio::test]
async fn a_loads_file_records_reach_a_fill_of_a_trigger_on_them() {
    const SIZES: Fill = Fill {
        name: "sizes",
        triggers: &["size_in", "size_out"],
        tables: &["sizes"],
        sql: "DELETE FROM sizes; INSERT INTO sizes SELECT id, size FROM coven_files",
    };
    let ids = SequentialIds::new();
    let (a_store, b_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let open = |store: &TestStore, fill: Option<Fill>| {
        let builder = store
            .builder(
                files::tables(),
                vec![
                    Migration::addition(1, "files", files::SCHEMA),
                    Migration::addition(2, "sizes", FILE_SIZES),
                ],
            )
            .namespaces(files::namespaces(Provenance::AppProvided));
        fill.into_iter().fold(builder, DatabaseBuilder::fill)
    };
    let a = open(&a_store, None).open().await.unwrap();
    let b = opened(open(&b_store, Some(SIZES))).await;
    let file = files::stage(&a, vec![1; 100], true).await.unwrap();
    files::complete_uploads(&a).await;
    load(&a, &b).await.unwrap();
    assert_eq!(rows(&b, "SELECT id||'='||size FROM sizes"), [format!("{file}=100")]);
    b.check_fills().await.unwrap();
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// An index over the notes' own titles, by their rowids.
const EXTERNAL: &str = "
CREATE VIRTUAL TABLE note_search USING fts5(title, content='notes', content_rowid='rowid');
CREATE TRIGGER search_in AFTER INSERT ON notes
BEGIN INSERT INTO note_search(rowid,title) VALUES(new.rowid,new.title); END;
CREATE TRIGGER search_out AFTER DELETE ON notes
BEGIN INSERT INTO note_search(note_search,rowid,title) VALUES('delete',old.rowid,old.title); END;
CREATE TRIGGER search_changed AFTER UPDATE OF title ON notes
BEGIN INSERT INTO note_search(note_search,rowid,title) VALUES('delete',old.rowid,old.title);
    INSERT INTO note_search(rowid,title) VALUES(new.rowid,new.title); END";

const SEARCH: Fill = Fill {
    name: "search",
    triggers: &["search_in", "search_out", "search_changed"],
    tables: &["note_search"],
    sql: "INSERT INTO note_search(note_search) VALUES('rebuild')",
};

fn found(db: &StoreDatabase, word: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT n.id FROM note_search AS s JOIN notes AS n ON n.rowid=s.rowid
             WHERE note_search MATCH '{word}' ORDER BY n.id"
        ),
    )
}

#[tokio::test]
async fn a_load_fills_an_index_over_another_tables_rows() {
    let (ids, _source_store, a) = source("").await;
    let store = TestStore::with_ids(&ids);
    let b = opened(builder(&store, EXTERNAL, &[SEARCH])).await;
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(found(&b, "bread"), ["b"]);
    sql(&a, MORE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(found(&b, "apricots"), ["a"]);
    assert_eq!(found(&b, "apples OR cheese"), Vec::<String>::new());
    b.check_fills().await.unwrap();
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// The problem with which the open refuses `fills` over [`SCHEMA`] and then
/// `more`, and the fill it names.
async fn refusal(more: &'static str, fills: &[Fill]) -> (String, FillProblem) {
    let store = TestStore::new();
    match builder(&store, more, fills).open().await {
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { fill, problem }))) => {
            (fill, problem)
        }
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("the open took {fills:?}"),
    }
}

/// A fill of `totals`, which no trigger touches, whose SQL is `sql`.
const fn counted(sql: &'static str) -> Fill {
    Fill { name: "counted", triggers: &[], tables: &["totals"], sql }
}

/// The open refuses `fills` over [`SCHEMA`] and then `more` with `expected`,
/// naming the fill `fill`.
async fn refuses(more: &'static str, fills: &[Fill], fill: &str, expected: FillProblem) {
    assert_eq!(refusal(more, fills).await, (fill.to_owned(), expected));
}

async fn refuses_a_name(fills: &[Fill], expected: FillProblem) {
    refuses("", fills, "ran", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_a_name;
    a_fill_naming_a_missing_trigger_is_refused(
        &[Fill { triggers: &["nowhere"], ..RAN }],
        FillProblem::MissingTrigger { trigger: "nowhere".into() });
    a_fill_naming_a_missing_table_is_refused(
        &[Fill { tables: &["nowhere"], ..RAN }],
        FillProblem::MissingTable { table: "nowhere".into() });
    a_trigger_named_twice_is_refused(
        &[RAN, Fill { tables: &["folder_notes"], ..RAN }],
        FillProblem::RepeatedTrigger { trigger: "ran_note".into() });
    a_table_named_twice_is_refused(
        &[RAN, Fill { triggers: &["ran_tag"], ..RAN }],
        FillProblem::RepeatedTable { table: "ran".into() });
    a_fill_of_a_table_of_covens_is_refused(
        &[Fill { tables: &["coven_files"], ..RAN }],
        FillProblem::CovenTable { table: "coven_files".into() });
    a_fill_of_a_synced_table_is_refused(
        &[Fill { tables: &["notes"], ..RAN }],
        FillProblem::SyncedTable { table: "notes".into() });
    a_fill_of_a_shared_trigger_is_refused(
        &[Fill { triggers: &["folder_stamp"], ..RAN }],
        FillProblem::SharedTrigger { trigger: "folder_stamp".into() });
}

/// A view over the tags, a trigger that writes it as a tag goes in, and the
/// view's own trigger, which writes the index.
const WRITTEN_THROUGH_A_VIEW: &str = "
CREATE VIEW added AS SELECT name FROM tags;
CREATE TRIGGER tag_added AFTER INSERT ON tags BEGIN INSERT INTO added VALUES(new.name); END;
CREATE TRIGGER added_in INSTEAD OF INSERT ON added
BEGIN INSERT INTO title_index VALUES(new.name, new.name); END";

/// The same, where the view's trigger reads the index.
const READ_THROUGH_A_VIEW: &str = "
CREATE VIEW added AS SELECT name FROM tags;
CREATE TRIGGER tag_added AFTER INSERT ON tags BEGIN INSERT INTO added VALUES(new.name); END;
CREATE TRIGGER added_in INSTEAD OF INSERT ON added
BEGIN INSERT INTO totals SELECT title, 1 FROM title_index; END";

#[tokio::test]
async fn a_fill_naming_a_trigger_on_a_view_is_refused() {
    const ADDED: Fill = Fill { triggers: &["added_in"], ..counted("DELETE FROM totals") };
    let expected = FillProblem::ViewTrigger { trigger: "added_in".into() };
    refuses(READ_THROUGH_A_VIEW, &[ADDED], "counted", expected).await;
}

async fn refuses_an_outside_trigger(more: &'static str, expected: FillProblem) {
    refuses(more, &[TITLES], "titles", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_an_outside_trigger;
    an_outside_trigger_that_writes_a_fills_table_is_refused(
        "CREATE TRIGGER extra AFTER DELETE ON folders BEGIN DELETE FROM title_index; END",
        FillProblem::TableWritten { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_reads_a_fills_table_in_its_when_is_refused(
        "CREATE TRIGGER extra AFTER UPDATE OF name ON folders
         WHEN EXISTS(SELECT 1 FROM title_index)
         BEGIN INSERT INTO ran(how) VALUES('x'); END",
        FillProblem::TableRead { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_reads_a_fills_table_through_a_view_is_refused(
        "CREATE VIEW indexed AS SELECT title FROM title_index;
         CREATE TRIGGER extra AFTER INSERT ON folders
         BEGIN INSERT INTO ran(how) SELECT title FROM indexed; END",
        FillProblem::TableRead { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_follows_a_fills_table_is_refused(
        "CREATE TRIGGER extra AFTER INSERT ON title_index BEGIN SELECT 1; END",
        FillProblem::TableFollowed { table: "title_index".into(), trigger: "extra".into() });
    a_views_trigger_that_writes_a_fills_table_is_refused(
        WRITTEN_THROUGH_A_VIEW,
        FillProblem::TableWritten { table: "title_index".into(), trigger: "added_in".into() });
    a_views_trigger_that_reads_a_fills_table_is_refused(
        READ_THROUGH_A_VIEW,
        FillProblem::TableRead { table: "title_index".into(), trigger: "added_in".into() });
}

async fn takes(more: &'static str) {
    let store = TestStore::new();
    builder(&store, more, &[TITLES]).open().await.unwrap().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    takes;
    // Its `folder_stamp` reads the index, and no load runs a shared trigger.
    the_open_takes_a_fill_whose_table_a_shared_trigger_reads("");
    // SQLite reads the view to change it, and no load changes a view.
    the_open_takes_a_fill_that_a_view_with_a_trigger_of_its_own_reads(
        "CREATE VIEW indexed AS SELECT id, title FROM title_index;
         CREATE TRIGGER indexed_renamed INSTEAD OF UPDATE ON indexed
         BEGIN INSERT INTO totals VALUES(new.title, 1); END");
}

#[tokio::test]
async fn a_fill_whose_trigger_writes_outside_its_tables_is_refused() {
    let expected = FillProblem::TriggerWrites { trigger: "extra".into(), table: "ran".into() };
    refuses(
        "CREATE TRIGGER extra AFTER INSERT ON notes BEGIN INSERT INTO ran(how) VALUES('x'); END",
        &[Fill { triggers: &["extra"], ..counted("DELETE FROM totals") }],
        "counted",
        expected,
    )
    .await;
}

async fn refuses_sql(fills: &[Fill], expected: FillProblem) {
    refuses("", fills, "counted", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_sql;
    sql_that_empties_a_table_outside_its_fill_is_refused(
        &[counted("DELETE FROM totals; DELETE FROM ran")],
        FillProblem::SqlWrites { table: "ran".into() });
    sql_that_updates_a_synced_table_is_refused(
        &[counted("UPDATE tags SET name=name")],
        FillProblem::SqlWrites { table: "tags".into() });
    // Only the trigger on `title_index`, which a load drops, would write
    // `initials`.
    sql_that_leaves_out_a_table_of_its_fill_is_refused(
        &[Fill {
            name: "counted",
            sql: "DELETE FROM title_index;
                  INSERT INTO title_index SELECT id, lower(title) FROM notes",
            ..TITLES
        }],
        FillProblem::TableUnwritten { table: "initials".into() });
    sql_that_reads_a_later_fills_table_is_refused(
        &[counted("INSERT INTO totals SELECT title, 1 FROM title_index"), TITLES],
        FillProblem::SqlReads { table: "title_index".into(), later: "titles".into() });
}

#[tokio::test]
async fn sql_that_does_not_prepare_is_refused() {
    let (_, problem) = refusal("", &[counted("SELECT * FROM nowhere")]).await;
    assert!(matches!(problem, FillProblem::Sql { .. }), "{problem:?}");
}

/// FTS5 reads the table it indexes in statements of its own.
#[tokio::test]
async fn the_open_refuses_an_index_over_a_later_fills_table() {
    const LINES: &str = "
    CREATE TABLE lines(id INTEGER NOT NULL PRIMARY KEY, words TEXT NOT NULL);
    CREATE VIEW shown_lines AS SELECT id, words FROM lines;
    CREATE VIRTUAL TABLE line_search USING fts5(words, content='shown_lines', content_rowid='id');
    CREATE TRIGGER line_in AFTER INSERT ON tags BEGIN INSERT INTO lines(words) VALUES(new.name); END";
    let index = Fill {
        name: "index",
        triggers: &[],
        tables: &["line_search"],
        sql: "INSERT INTO line_search(line_search) VALUES('rebuild')",
    };
    let lines = Fill {
        name: "lines",
        triggers: &["line_in"],
        tables: &["lines"],
        sql: "DELETE FROM lines; INSERT INTO lines(words) SELECT name FROM tags",
    };
    let (fill, problem) = refusal(LINES, &[index, lines]).await;
    assert_eq!(fill, "index");
    assert_eq!(problem, FillProblem::SqlReads { table: "lines".into(), later: "lines".into() });
    let store = TestStore::new();
    builder(&store, LINES, &[lines, index]).open().await.unwrap().close().await.unwrap();
}

/// A foreign key's action on a fill's table, from a synced table or from a
/// local one that a trigger deletes from, and coven's guard of a hidden rowid
/// that a column shadows, are no trigger of the app's that touches it.
#[tokio::test]
async fn the_open_takes_a_fill_whose_table_keys_and_guards_reach() {
    const HELD: &str = "
    CREATE TABLE held(id TEXT NOT NULL PRIMARY KEY REFERENCES notes(id) ON DELETE CASCADE,
        rowid INTEGER);
    CREATE TRIGGER held_in AFTER INSERT ON notes BEGIN INSERT INTO held(id) VALUES(new.id); END;
    CREATE TRIGGER held_more AFTER INSERT ON held BEGIN UPDATE held SET rowid=1; END;
    CREATE TRIGGER gone AFTER DELETE ON notes BEGIN INSERT INTO ran(how) VALUES('x'); END;
    CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE marked(id TEXT NOT NULL PRIMARY KEY REFERENCES marks(id) ON DELETE CASCADE);
    CREATE TRIGGER mark_in AFTER INSERT ON tags BEGIN INSERT INTO marked VALUES(new.id); END;
    CREATE TRIGGER unmark AFTER DELETE ON folders BEGIN DELETE FROM marks WHERE id=old.id; END";
    let held = Fill {
        name: "held",
        triggers: &["held_in", "held_more"],
        tables: &["held"],
        sql: "DELETE FROM held; INSERT INTO held(id) SELECT id FROM notes",
    };
    let marked = Fill {
        name: "marked",
        triggers: &["mark_in"],
        tables: &["marked"],
        sql: "DELETE FROM marked; INSERT INTO marked SELECT id FROM tags",
    };
    let store = TestStore::new();
    builder(&store, HELD, &[held, marked]).open().await.unwrap().close().await.unwrap();
}

/// A read-only open checks no fill, and records none as passed for the writable
/// open that follows it.
#[tokio::test]
async fn a_read_only_open_takes_fills_without_checking_them() {
    const WRONG: Fill = Fill { tables: &["nowhere"], ..RAN };
    let store = TestStore::new();
    store.checked_schema(tables(), SCHEMA).await.unwrap().close().await.unwrap();
    builder(&store, "", &[WRONG]).open_read_only().await.unwrap().close().await.unwrap();
    let schema = compiled(&[fingerprint(&[SCHEMA])]);
    let checked =
        || builder(&store, "", &[WRONG]).sync_functions(sync_functions()).compiled_schema(&schema);
    checked().open_read_only().await.unwrap().close().await.unwrap();
    assert!(matches!(
        checked().open().await,
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { .. })))
    ));
}

#[tokio::test]
async fn an_open_that_migrates_keeps_its_migrations_only_where_its_fills_pass() {
    const EXTRA: &str = "CREATE TABLE extra(id INTEGER NOT NULL PRIMARY KEY)";
    /// A trigger on a local table that reads a fill's table.
    const READS: &str = "CREATE TRIGGER reads AFTER INSERT ON extra
        WHEN EXISTS(SELECT 1 FROM title_index) BEGIN SELECT 1; END";
    let store = TestStore::new();
    builder(&store, "", &[]).open().await.unwrap().close().await.unwrap();
    let migrated = |versions: &[&'static str]| {
        let mut migrations = vec![Migration::addition(1, "notes", SCHEMA)];
        for (version, sql) in (2..).zip(versions) {
            migrations.push(Migration::addition(version, "more", sql));
        }
        store.builder(tables(), migrations).fill(TITLES)
    };
    let db = migrated(&[EXTRA]).open().await.unwrap();
    let kept = triggers(&db);
    db.close().await.unwrap();
    assert!(matches!(
        migrated(&[EXTRA, READS]).open().await,
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { .. })))
    ));
    // Nothing of the refused migration is there.
    let db = migrated(&[EXTRA]).open().await.unwrap();
    assert_eq!(triggers(&db), kept);
    db.close().await.unwrap();
}

/// The fill and table that the check of `db`'s fills finds other rows in.
async fn differs(db: &StoreDatabase) -> (&'static str, &'static str) {
    match db.check_fills().await {
        Err(FillCheckError::Differs { fill, table }) => (fill, table),
        other => panic!("{other:?}"),
    }
}

/// The check finds that `fill`'s SQL leaves other rows in `table`.
async fn differs_in(fill: Fill, table: &'static str) {
    let store = TestStore::new();
    let db = builder(&store, "", &[fill]).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    assert_eq!(differs(&db).await, ("titles", table));
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    differs_in;
    the_check_finds_a_fill_with_other_rows(
        Fill {
            sql: "DELETE FROM title_index; DELETE FROM initials;
                  INSERT INTO title_index SELECT id, upper(title) FROM notes;
                  INSERT INTO initials SELECT id, substr(title,1,1) FROM title_index",
            ..TITLES
        },
        "title_index");
    // A trigger of the chain, which a load drops, would fill the second table.
    the_check_finds_a_fill_that_leaves_a_table_of_its_chain_to_a_trigger(
        Fill {
            sql: "DELETE FROM title_index; DELETE FROM initials;
                  INSERT INTO title_index SELECT id, lower(title) FROM notes",
            ..TITLES
        },
        "initials");
}

#[tokio::test]
async fn the_check_passes_a_right_chain_and_keeps_nothing() {
    let store = TestStore::new();
    let checked =
        store.checked_builder(tables(), vec![Migration::addition(1, "notes", SCHEMA)], &[SCHEMA]);
    let db = checked.fill(TITLES).fill(COUNTS).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    sql(&db, MORE_NOTES).await.unwrap();
    let (before, before_triggers) = (contents(&db), triggers(&db));
    db.check_fills().await.unwrap();
    assert_eq!((contents(&db), triggers(&db)), (before, before_triggers));
    db.close().await.unwrap();
}

/// An index that keeps its own words and, beside them, the note they are of.
const WORDS: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(word,note) VALUES(new.title,new.id); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE note=old.id; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN DELETE FROM words WHERE note=old.id;
    INSERT INTO words(word,note) VALUES(new.title,new.id); END";

/// The same index, whose rows have the rowids of their notes.
const WORDS_BY_ROWID: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(rowid,word,note) VALUES(new.rowid,new.title,new.id); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE rowid=old.rowid; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN UPDATE words SET word=new.title WHERE rowid=new.rowid; END";

/// The same index, which keeps each note's rowid in a column of its own.
const WORDS_NOTING_ROWIDS: &str = "
CREATE VIRTUAL TABLE words USING fts5(word, note UNINDEXED);
CREATE TRIGGER words_in AFTER INSERT ON notes
BEGIN INSERT INTO words(word,note) VALUES(new.title,new.rowid); END;
CREATE TRIGGER words_out AFTER DELETE ON notes BEGIN DELETE FROM words WHERE note=old.rowid; END;
CREATE TRIGGER words_changed AFTER UPDATE OF title ON notes
BEGIN DELETE FROM words WHERE note=old.rowid;
    INSERT INTO words(word,note) VALUES(new.title,new.rowid); END";

const WORDS_FILL: Fill = Fill {
    name: "words",
    triggers: &["words_in", "words_out", "words_changed"],
    tables: &["words"],
    sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,id FROM notes",
};

/// After writes that change and delete notes, the check of `fill` over `more`
/// finds `expected`.
async fn checks_an_index(
    more: &'static str,
    fill: Fill,
    expected: Option<(&'static str, &'static str)>,
) {
    let store = TestStore::new();
    let db = builder(&store, more, &[fill]).open().await.unwrap();
    sql(&db, THREE_NOTES).await.unwrap();
    sql(&db, "UPDATE notes SET title='Apricots' WHERE id='a'; DELETE FROM notes WHERE id='b'")
        .await
        .unwrap();
    match expected {
        None => db.check_fills().await.unwrap(),
        Some(expected) => assert_eq!(differs(&db).await, expected),
    }
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    checks_an_index;
    // The triggers state each rowid, and the fill leaves SQLite to choose.
    the_check_compares_the_rowids_that_triggers_state(
        WORDS_BY_ROWID, WORDS_FILL, Some(("words", "words")));
    // The changed note is under another rowid after the triggers than after
    // the fill, and SQLite chose it both times.
    the_check_passes_over_rowids_that_sqlite_chose(WORDS, WORDS_FILL, None);
    the_check_passes_over_chosen_rowids_where_a_column_stores_a_rowid(
        WORDS_NOTING_ROWIDS,
        Fill {
            sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,rowid FROM notes",
            ..WORDS_FILL
        },
        None);
    the_check_finds_a_wrong_value_that_the_index_does_not_hold(
        WORDS,
        Fill {
            sql: "DELETE FROM words; INSERT INTO words(word,note) SELECT title,folder FROM notes",
            ..WORDS_FILL
        },
        Some(("words", "words")));
    the_check_finds_an_emptied_index_over_another_table(
        EXTERNAL,
        Fill { sql: "INSERT INTO note_search(note_search) VALUES('delete-all')", ..SEARCH },
        Some(("search", "note_search")));
    the_check_finds_right_terms_under_wrong_rowids(
        EXTERNAL,
        Fill {
            sql: "INSERT INTO note_search(note_search) VALUES('delete-all');
                  INSERT INTO note_search(rowid,title) SELECT rowid+100, title FROM notes",
            ..SEARCH
        },
        Some(("search", "note_search")));
}

/// Rows that reach a load through its slots alone count as brought.
#[tokio::test]
async fn a_load_from_an_empty_start_fills_the_rows_of_its_slots() {
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[TITLES, COUNTS, RAN]).await;
    sql(&a, THREE_NOTES).await.unwrap();
    let writes = a.test_queued_writes().await.unwrap().iter().map(stream).collect();
    let mut reload = coven_database::test_support::reload::<std::io::Empty, _>(
        &b,
        Vec::new(),
        writes,
        Arc::new(coven_database::test_utils::TestAuthorship),
    )
    .await;
    reload.snapshots = vec![SnapshotSource::Empty(Audience::Store, 0)];
    b.load_snapshots::<coven_database::test_support::pending::Record, Cursor<Vec<u8>>>(
        reload, None,
    )
    .await
    .unwrap();
    assert_eq!(ran(&b), ["fill"]);
    assert_eq!(local(&b)[0], ["a=apples", "b=bread", "c=cheese"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A load uses no fill while a temporary table hides one of the main schema,
/// which the fill's SQL would take.
#[tokio::test]
async fn a_load_runs_the_triggers_while_a_temporary_table_hides_a_table() {
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target(&ids, &[TITLES, COUNTS, RAN]).await;
    b.inspect_writer(|db, _| db.batch("CREATE TEMP TABLE title_index(id, title)").unwrap());
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(ran(&b), ["row", "row", "row"]);
    assert_eq!(rows(&b, "SELECT id FROM main.title_index ORDER BY 1"), ["a", "b", "c"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A fill's table with a key to a local table, whose rows a trigger outside
/// the fill takes out with their notes. Only the fill's triggers would keep
/// the key sound as a load takes a note out.
const MARKED: &str = "
CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE marked(id TEXT NOT NULL PRIMARY KEY REFERENCES marks(id));
CREATE TRIGGER marked_in AFTER INSERT ON notes BEGIN INSERT INTO marked VALUES(new.id); END;
CREATE TRIGGER marked_out BEFORE DELETE ON notes BEGIN DELETE FROM marked WHERE id=old.id; END;
CREATE TRIGGER mark_in AFTER INSERT ON notes BEGIN INSERT INTO marks VALUES(new.id); END;
CREATE TRIGGER mark_out AFTER DELETE ON notes BEGIN DELETE FROM marks WHERE id=old.id; END";
const MARKED_RESTRICT: &str = "
CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE marked(id TEXT NOT NULL PRIMARY KEY REFERENCES marks(id) ON DELETE RESTRICT);
CREATE TRIGGER marked_in AFTER INSERT ON notes BEGIN INSERT INTO marked VALUES(new.id); END;
CREATE TRIGGER marked_out BEFORE DELETE ON notes BEGIN DELETE FROM marked WHERE id=old.id; END;
CREATE TRIGGER mark_in AFTER INSERT ON notes BEGIN INSERT INTO marks VALUES(new.id); END;
CREATE TRIGGER mark_out AFTER DELETE ON notes BEGIN DELETE FROM marks WHERE id=old.id; END";

async fn takes_out_a_row_that_a_fills_table_refers_to(more: &'static str) {
    const FILL: Fill = Fill {
        name: "marked",
        triggers: &["marked_in", "marked_out"],
        tables: &["marked"],
        sql: "DELETE FROM marked; INSERT INTO marked SELECT id FROM marks",
    };
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target_with(&ids, more, &[FILL]).await;
    sql(&a, THREE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    sql(&a, MORE_NOTES).await.unwrap();
    load(&a, &b).await.unwrap();
    assert_eq!(rows(&b, "SELECT id FROM marked ORDER BY 1"), ["a", "b", "d", "e", "f", "g", "h"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    takes_out_a_row_that_a_fills_table_refers_to;
    a_load_takes_out_a_row_that_a_fills_key_refers_to(MARKED);
    a_load_takes_out_a_row_that_a_fills_restricting_key_refers_to(MARKED_RESTRICT);
}

/// A local table that refers to the index, with no action and with one that
/// restricts.
const PINNED: &str = "CREATE TABLE pinned(id TEXT NOT NULL PRIMARY KEY REFERENCES title_index(id))";
const PINNED_RESTRICT: &str = "CREATE TABLE pinned(id TEXT NOT NULL PRIMARY KEY
    REFERENCES title_index(id) ON DELETE RESTRICT)";

/// A load fills the index that `more`'s key refers to, and fails with the
/// fill's name when it takes out a row that a key names, unless a
/// before-commit function removes the row of that key.
async fn loads_under_a_key(more: &'static str) {
    let (ids, _source_store, a) = source("").await;
    let (_store, b) = target_with(&ids, more, &[TITLES]).await;
    let mended = TestStore::with_ids(&ids);
    let c = opened(builder(&mended, more, &[TITLES]).before_commit(&["notes"], |sql| {
        sql.execute("DELETE FROM pinned WHERE id NOT IN (SELECT id FROM notes)", [])?;
        Ok(())
    }))
    .await;
    sql(&a, THREE_NOTES).await.unwrap();
    for db in [&b, &c] {
        load(&a, db).await.unwrap();
        // `c` goes as the next load brings most rows, and `b` stays.
        sql(db, "INSERT INTO pinned VALUES('b')").await.unwrap();
    }
    sql(&c, "INSERT INTO pinned VALUES('c')").await.unwrap();
    b.check_fills().await.unwrap();
    sql(&a, MORE_NOTES).await.unwrap();
    load(&a, &c).await.unwrap();
    assert_eq!(rows(&c, "SELECT id FROM pinned"), ["b"]);
    sql(&b, "INSERT INTO pinned VALUES('c')").await.unwrap();
    let failed = load(&a, &b).await;
    assert!(
        matches!(&failed, Err(DbError::FillFailed { fill, .. }) if fill == "titles"),
        "{failed:?}"
    );
    assert_eq!(rows(&b, "SELECT id FROM notes ORDER BY id"), ["a", "b", "c"]);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    loads_under_a_key;
    a_fill_refills_a_table_that_a_key_refers_to(PINNED);
    a_fill_refills_a_table_that_a_restricting_key_refers_to(PINNED_RESTRICT);
}

/// The checks prepare changes of the tables that triggers follow, which are no
/// writes of the open that migrates.
#[tokio::test]
async fn an_open_that_migrates_runs_no_function_for_what_its_fill_checks_prepare() {
    let store = TestStore::new();
    builder(&store, "", &[]).open().await.unwrap().close().await.unwrap();
    let ran = Arc::new(Mutex::new(0));
    let runs = ran.clone();
    let migrations = vec![
        Migration::addition(1, "notes", SCHEMA),
        Migration::addition(2, "extra", "CREATE TABLE extra(id INTEGER NOT NULL PRIMARY KEY)"),
    ];
    let db = store
        .builder(tables(), migrations)
        .fill(TITLES)
        .before_commit(&["notes", "title_index"], move |_| {
            *runs.lock().unwrap() += 1;
            Ok(())
        })
        .open()
        .await
        .unwrap();
    assert_eq!(*ran.lock().unwrap(), 0);
    db.close().await.unwrap();
}
