use crate::test_support::{database_error, notes, MadeStore, Migrated, MigrationStore, NOTES};
use crate::Migration;
use coven_database_base::{DbError, MigrationChange, RowIdentity, SyncedTable};
use coven_format::write::WriteDisposition;
use std::collections::BTreeMap;

fn sequence(extra: Vec<Migration>) -> Vec<Migration> {
    std::iter::once(Migration::addition(1, "notes", NOTES)).chain(extra).collect()
}

fn a_migration_leaves_unrelated_merge_rows_unloaded(breaking: bool) {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,body TEXT); CREATE TABLE library(id TEXT NOT NULL PRIMARY KEY,body BLOB); CREATE TABLE local_cache(id TEXT NOT NULL PRIMARY KEY,body BLOB)";
    // The library has 150 merge rows, more than the 100 steps a migration may
    // spend on merge tables, so a migration that read them all fails.
    let fixture = MigrationStore::new();
    let tables = || {
        ["notes", "library"]
            .into_iter()
            .map(|t| SyncedTable::new(t, RowIdentity::SharedKey))
            .collect()
    };
    let db = fixture.schema(tables(), SCHEMA).unwrap();
    db.sql("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<150) INSERT INTO library SELECT printf('%05d',i),zeroblob(256) FROM n; INSERT INTO local_cache SELECT * FROM library; INSERT INTO notes VALUES('n','Title','body')").unwrap();
    db.close();
    let mut migrations = vec![
            Migration::addition(1, "initial", SCHEMA),
            Migration::addition(2, "addition", "ALTER TABLE notes ADD COLUMN color TEXT; ALTER TABLE local_cache RENAME COLUMN body TO payload"),
        ];
    if breaking {
        migrations.push(Migration::breaking(3, "rename and backfill", "ALTER TABLE notes RENAME COLUMN title TO name; ALTER TABLE notes ADD COLUMN slug TEXT; UPDATE notes SET slug=lower(name)", coven_database_base::OldWrites::Drop, tables()));
    }
    let db = fixture.migrate(tables(), migrations).open().unwrap();
    let loads = db.store.on_writer(|_, call| call.merge_loads());
    assert!(!loads.contains_key("library"), "untouched merge records were loaded: {loads:?}");
    if breaking {
        assert!(loads.values().sum::<usize>() < 32, "migration retained the library: {loads:?}");
        assert_eq!(setters(&db, "notes", "n")["name"], 1);
        assert_eq!(setters(&db, "notes", "n")["slug"], 2);
    } else {
        // An addition reads only the merge state of the table it widened.
        assert!(
            loads.keys().all(|table| table == "notes"),
            "an addition read another table's merge state: {loads:?}"
        );
    }
    let statements = db.store.on_writer(|db, _| db.profiled_statements());
    // Whether it has a row is all that a run reads of a local table (§18.3).
    assert!(
        statements
            .iter()
            .filter(|statement| statement.sql.contains("FROM main.\"local_cache\""))
            .all(|statement| statement.sql.starts_with("SELECT EXISTS(")),
        "local rows must never be snapshotted"
    );
    for sqlive::ProfiledStatement { sql: statement, fullscan_steps: rows, .. } in &statements {
        if ["_coven_rows", "_coven_cells", "_coven_references", "_coven_writes"]
            .iter()
            .any(|table| statement.contains(table))
        {
            assert!(*rows < 100, "migration scanned untouched merge rows: {statement}: {rows}");
        }
    }
    if !breaking {
        assert!(
            !statements.iter().any(|statement| statement.sql.contains("_coven_migration_before_")),
            "an addition must copy no rows: {statements:?}"
        );
    }
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_migration_leaves_unrelated_merge_rows_unloaded;
    an_addition_leaves_unrelated_merge_rows_unloaded(false);
    a_breaking_migration_leaves_unrelated_merge_rows_unloaded(true);
}

fn setters(db: &Migrated, table: &str, key: &str) -> BTreeMap<String, u64> {
    let key = crate::test_support::text_key(key);
    db.store.on_writer(|db, _| db.query(&format!("SELECT c.column_name,w.number FROM {cells} v JOIN _coven_columns c ON c.id=v.column_id JOIN _coven_writes w ON w.id=v.write_id JOIN _coven_rows r ON r.id=v.row_id WHERE r.table_name=?1 AND r.key=?2 ORDER BY c.column_name", cells = coven_database_base::internal_schema::CELL_WRITERS_SQL), sqlive::rusqlite::params![table,key], |r| Ok((r.get(0)?, coven_database_base::write_encoding::counter(r.get(1)?)?))).unwrap().into_iter().collect())
}

/// A store at version 1 whose first write inserted two notes and whose second
/// changed one's title.
fn seeded() -> MigrationStore {
    static MADE: MadeStore = MadeStore::new();
    MADE.copy(|store| {
        let db = store.migrate(notes(), sequence(vec![])).open().unwrap();
        db.sql("INSERT INTO notes VALUES('n','Old title','body'); INSERT INTO notes VALUES('deleted','gone','')").unwrap();
        db.sql("UPDATE notes SET title='New title' WHERE id='n'").unwrap();
        db
    })
}

#[test]
fn title_setter_survives_while_slug_and_changed_rows_belong_to_one_migration_write() {
    let store = seeded();
    let db = store.migrate(notes(), sequence(vec![
        Migration::breaking(2, "name and slug", "ALTER TABLE notes RENAME COLUMN title TO name; ALTER TABLE notes ADD COLUMN slug TEXT; UPDATE notes SET slug=lower(replace(name,' ','-')); DELETE FROM notes WHERE id='deleted'; INSERT INTO notes VALUES('new','Inserted','','inserted')", coven_database_base::OldWrites::Drop, notes()),
        Migration::breaking(3, "backfill", "UPDATE notes SET body='changed' WHERE id='n'", coven_database_base::OldWrites::Drop, notes()),
        Migration::addition(4, "color", "ALTER TABLE notes ADD COLUMN color TEXT"),
    ])).open().unwrap();
    let writes = db.records();
    assert_eq!(writes.len(), 3);
    assert_eq!(writes[2].header.disposition, WriteDisposition::Migration);
    assert!(writes[2].parts.is_empty());
    assert_eq!(writes[2].header.schema_version, 4);
    assert_eq!(
        setters(&db, "notes", "n"),
        [
            ("id".into(), 1),
            ("name".into(), 2),
            ("slug".into(), 3),
            ("body".into(), 3),
            ("color".into(), 3)
        ]
        .into()
    );
    assert!(setters(&db, "notes", "new").values().all(|w| *w == 3));
    assert!(setters(&db, "notes", "deleted").is_empty());
    assert_eq!(
        db.outcomes.iter().map(|m| m.change.clone()).collect::<Vec<_>>(),
        [MigrationChange::Breaking, MigrationChange::Breaking, MigrationChange::Addition]
    );
    db.sql("UPDATE notes SET name='later' WHERE id='n'").unwrap();
    assert_eq!(setters(&db, "notes", "n")["name"], 4);
    db.close();
}

fn a_migration_preserves_only_matching_cells(migration: &'static str) {
    let store = seeded();
    let db = store
        .migrate(
            notes(),
            sequence(vec![Migration::breaking(
                2,
                "change",
                migration,
                coven_database_base::OldWrites::Drop,
                notes(),
            )]),
        )
        .open()
        .unwrap();
    assert_eq!(
        setters(&db, "notes", "n"),
        [("id".into(), 1), ("title".into(), 2)].into(),
        "{migration}"
    );
    assert_eq!(db.records().last().unwrap().header.disposition, WriteDisposition::Migration);
    assert_eq!(
        db.store.on_writer(|db, _| db
            .query_row("SELECT count(*) FROM _coven_columns WHERE column_name='body'", [], |r| r
                .get::<_, i64>(0))
            .unwrap()),
        0
    );
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_migration_preserves_only_matching_cells;
    a_dropped_column_preserves_only_matching_cells("ALTER TABLE notes DROP COLUMN body");
    a_rebuilt_table_preserves_only_matching_cells(
        "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL); INSERT INTO rebuilt SELECT id,title FROM notes; DROP TABLE notes; ALTER TABLE rebuilt RENAME TO notes"
    );
    a_dropped_and_recreated_table_preserves_only_matching_cells(
        "CREATE TEMP TABLE backup AS SELECT id,title FROM notes; DROP TABLE notes; CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL); INSERT INTO notes SELECT id,title FROM backup; DROP TABLE backup"
    );
}

fn an_updating_migration_is_breaking_and_makes_a_write(
    statement: &'static str,
    change: MigrationChange,
    number: usize,
) {
    let store = seeded();
    let db = store
        .migrate(
            notes(),
            sequence(vec![if change == MigrationChange::Breaking {
                Migration::breaking(
                    2,
                    "change",
                    statement,
                    coven_database_base::OldWrites::Drop,
                    notes(),
                )
            } else {
                Migration::addition(2, "change", statement)
            }]),
        )
        .open()
        .unwrap();
    assert_eq!(db.outcomes[0].change, change);
    assert_eq!(db.records().len(), number);
    assert_eq!(setters(&db, "notes", "n")["title"], 2);
    db.close();
}

coven_foundation::test_cases! {
    test;
    an_updating_migration_is_breaking_and_makes_a_write;
    an_addition_makes_no_write(
        "ALTER TABLE notes ADD COLUMN slug TEXT",
        MigrationChange::Addition,
        2
    );
    an_addition_that_fills_its_column_is_breaking_and_makes_a_write(
        "ALTER TABLE notes ADD COLUMN slug TEXT; UPDATE notes SET slug=title",
        MigrationChange::Breaking,
        3
    );
    an_update_is_breaking_and_makes_a_write(
        "UPDATE notes SET title='temporary'; UPDATE notes SET title='New title' WHERE id='n'",
        MigrationChange::Breaking,
        3
    );
}

/// The migration context's methods that run a statement.
enum ContextMethod {
    Execute,
    ExecuteBatch,
    QueryRow,
    Query,
}

fn an_explicit_rename_chain_overrides_names(method: ContextMethod) {
    const INITIAL: &str = "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT); CREATE TABLE b(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT)";
    let store = MigrationStore::new();
    let db = store
        .schema(
            vec![
                SyncedTable::new("a", RowIdentity::SharedKey),
                SyncedTable::new("b", RowIdentity::SharedKey),
            ],
            INITIAL,
        )
        .unwrap();
    db.sql("INSERT INTO a VALUES('n','a','old'); INSERT INTO b VALUES('n','b','old')").unwrap();
    db.sql("UPDATE a SET x='from a'").unwrap();
    db.sql("UPDATE b SET y='from b'").unwrap();
    db.close();
    let db = store
        .migrate(
            vec![SyncedTable::new("b", RowIdentity::SharedKey)],
            vec![
                Migration::addition(1, "initial", INITIAL),
                Migration::breaking_with(
                    2,
                    "rename",
                    move |context| {
                        for statement in [
                            "DROP TABLE b",
                            "ALTER TABLE a RENAME TO intermediate",
                            "ALTER TABLE intermediate RENAME TO b",
                            "ALTER TABLE b DROP COLUMN y",
                            "ALTER TABLE b RENAME COLUMN x TO temporary",
                            "ALTER TABLE b RENAME COLUMN temporary TO y",
                        ] {
                            match method {
                                ContextMethod::Execute => {
                                    context.execute(statement, [])?;
                                }
                                ContextMethod::ExecuteBatch => context.execute_batch(statement)?,
                                ContextMethod::QueryRow => {
                                    assert!(matches!(
                                        context.query_row(statement, [], |_| Ok(())),
                                        Err(sqlive::rusqlite::Error::QueryReturnedNoRows)
                                    ));
                                }
                                ContextMethod::Query => {
                                    assert!(context
                                        .query(statement, [], |_| Ok(()))
                                        .unwrap()
                                        .is_empty());
                                }
                            }
                        }
                        Ok(())
                    },
                    coven_database_base::OldWrites::Drop,
                    vec![
                        SyncedTable::new("a", RowIdentity::SharedKey),
                        SyncedTable::new("b", RowIdentity::SharedKey),
                    ],
                ),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(setters(&db, "b", "n"), [("id".into(), 1), ("y".into(), 2)].into());
    assert_eq!(
        db.store.on_writer(|db, _| db
            .query_row("SELECT count(*) FROM _coven_rows WHERE table_name<>'b'", [], |r| r
                .get::<_, i64>(0))
            .unwrap()),
        0
    );
    db.close();
}

coven_foundation::test_cases! {
    test;
    an_explicit_rename_chain_overrides_names;
    an_explicit_rename_chain_overrides_names_through_execute(ContextMethod::Execute);
    an_explicit_rename_chain_overrides_names_through_execute_batch(ContextMethod::ExecuteBatch);
    an_explicit_rename_chain_overrides_names_through_query_row(ContextMethod::QueryRow);
    an_explicit_rename_chain_overrides_names_through_query(ContextMethod::Query);
}

#[test]
fn a_migration_write_failure_rolls_back_schema_data_and_metadata() {
    let store = seeded();
    let db = store.migrate(notes(), sequence(vec![])).open().unwrap();
    let old = db.records();
    db.close();
    // The first millisecond a 48-bit timestamp can't hold; Windows can still
    // represent it as a SystemTime.
    let clock = std::sync::Arc::new(coven_foundation::clock::FixedClock::new(
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(1 << 48),
    ));
    let error = store
        .migrate(
            notes(),
            sequence(vec![Migration::breaking(
                2,
                "backfill",
                "ALTER TABLE notes RENAME COLUMN title TO name; UPDATE notes SET name='changed'",
                coven_database_base::OldWrites::Drop,
                notes(),
            )]),
        )
        .clock(clock)
        .open()
        .err()
        .unwrap();
    assert!(matches!(database_error(error), coven_database_base::DbError::ClockOutOfRange));
    let db = store.migrate(notes(), sequence(vec![])).open().unwrap();
    assert_eq!(db.schema_version(), 1);
    assert_eq!(db.records(), old);
    assert_eq!(
        setters(&db, "notes", "n"),
        [("id".into(), 1), ("body".into(), 1), ("title".into(), 2)].into()
    );
    assert_eq!(db.count("notes"), 2);
    db.close();
}

#[test]
fn renames_keep_reference_generations_and_a_migration_insert_uses_the_merge() {
    const INITIAL: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL)";
    let store = MigrationStore::new();
    let db = store
        .schema(
            vec![
                SyncedTable::new("parents", RowIdentity::SharedKey),
                SyncedTable::new("children", RowIdentity::SharedKey),
            ],
            INITIAL,
        )
        .unwrap();
    db.sql("INSERT INTO parents VALUES('p'); INSERT INTO children VALUES('c','p')").unwrap();
    db.close();
    let db = store.migrate(vec![SyncedTable::new("roots",RowIdentity::SharedKey).key_columns(["key"]),SyncedTable::new("children",RowIdentity::SharedKey)], vec![Migration::addition(1, "initial", INITIAL),Migration::breaking(2, "rename", "ALTER TABLE parents RENAME TO roots; ALTER TABLE roots RENAME COLUMN id TO key; ALTER TABLE children RENAME COLUMN parent TO root; INSERT INTO children VALUES('new','p')", coven_database_base::OldWrites::Drop, vec![SyncedTable::new("parents",RowIdentity::SharedKey),SyncedTable::new("children",RowIdentity::SharedKey)])]).open().unwrap();
    assert_eq!(setters(&db, "children", "c")["root"], 1);
    assert_eq!(setters(&db, "children", "new")["root"], 2);
    assert_eq!(db.count("_coven_references"), 2);
    db.store.on_writer(|db, _| {
        let references = db.query("SELECT f.identity,v.parent_table,v.parent_generation FROM _coven_references v JOIN _coven_foreign_keys f ON f.id=v.foreign_key_id",[],|r|Ok((coven_format::merge_fields::decode_foreign_key(&r.get::<_,Vec<u8>>(0)?).unwrap(),r.get::<_,String>(1)?,coven_database_base::write_encoding::counter(r.get(2)?)?))).unwrap();
        for (key,table,generation) in references {
            assert_eq!(key,coven_merge::ForeignKey::new(["root"],"roots",["key"]));
            assert_eq!(table,"roots");
            assert_eq!(generation,1);
        }
    });
    db.sql("DELETE FROM roots").unwrap();
    assert_eq!(
        db.store.on_writer(|writer, _| writer
            .query_row("SELECT count(*) FROM children WHERE root IS NULL", [], |r| r
                .get::<_, i64>(0))
            .unwrap()),
        2
    );
    db.close();
}

#[test]
fn a_new_reference_column_is_set_by_the_migration() {
    const INITIAL: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY)";
    let tables = || {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ]
    };
    let store = MigrationStore::new();
    let db = store.schema(tables(), INITIAL).unwrap();
    db.sql("INSERT INTO parents VALUES('p'); INSERT INTO children VALUES('c')").unwrap();
    db.close();
    let db = store.migrate(tables(),vec![Migration::addition(1, "initial", INITIAL),Migration::breaking(2, "reference", "ALTER TABLE children ADD COLUMN parent TEXT REFERENCES parents(id); UPDATE children SET parent='p'", coven_database_base::OldWrites::Drop, tables())]).open().unwrap();
    assert_eq!(setters(&db, "children", "c")["parent"], 2);
    assert_eq!(db.count("_coven_references"), 1);
    db.close();
}

#[test]
fn dropping_and_recreating_identical_schema_records_deleted_rows() {
    let store = seeded();
    let db = store.migrate(notes(),sequence(vec![Migration::breaking(2, "empty", "DROP TABLE notes; CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,body TEXT NOT NULL DEFAULT '')", coven_database_base::OldWrites::Drop, notes())])).open().unwrap();
    assert_eq!(db.outcomes[0].change, MigrationChange::Breaking);
    assert_eq!(db.count("notes"), 0);
    assert!(setters(&db, "notes", "n").is_empty());
    assert_eq!(db.records().len(), 3);
    db.close();
}

#[test]
fn migration_inserts_obey_the_independent_key_rule() {
    let store = MigrationStore::new();
    let error = store.migrate(vec![SyncedTable::new("notes",RowIdentity::IndependentUuid)],vec![Migration::breaking(1, "invalid key", "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); INSERT INTO notes VALUES('not-a-uuid')", coven_database_base::OldWrites::Drop, Vec::new())]).open().err().unwrap();
    assert!(matches!(database_error(error), coven_database_base::DbError::KeyNotUuid { .. }));
    let db = store.schema(notes(), NOTES).unwrap();
    assert_eq!(db.count("_coven_writes"), 0);
    assert_eq!(db.count("notes"), 0);
    db.close();
}

#[test]
fn dropping_a_foreign_key_sets_the_changed_reference() {
    const INITIAL: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id))";
    let tables = || {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ]
    };
    let store = MigrationStore::new();
    let db = store.schema(tables(), INITIAL).unwrap();
    db.sql("INSERT INTO parents VALUES('p'); INSERT INTO children VALUES('c','p')").unwrap();
    db.close();
    let db = store.migrate(tables(), vec![Migration::addition(1, "initial", INITIAL), Migration::breaking(2, "drop reference", "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,parent TEXT); INSERT INTO rebuilt SELECT * FROM children; DROP TABLE children; ALTER TABLE rebuilt RENAME TO children", coven_database_base::OldWrites::Drop, tables())]).open().unwrap();
    assert_eq!(setters(&db, "children", "c")["parent"], 2);
    assert_eq!(db.count("_coven_references"), 0);
    db.sql("DELETE FROM parents").unwrap();
    assert_eq!(db.count("children"), 1);
    db.close();
}

#[test]
fn new_foreign_keys_set_existing_cells_and_name_the_new_parent_generation() {
    const INITIAL: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT)";
    let tables = || {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ]
    };
    let store = MigrationStore::new();
    let db = store.schema(tables(), INITIAL).unwrap();
    db.sql("INSERT INTO children VALUES('c','p'),('null',NULL)").unwrap();
    db.close();
    let db = store.migrate(tables(),vec![Migration::addition(1, "initial", INITIAL), Migration::breaking(2, "add reference", "INSERT INTO parents VALUES('p'); CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL); INSERT INTO rebuilt SELECT * FROM children; DROP TABLE children; ALTER TABLE rebuilt RENAME TO children", coven_database_base::OldWrites::Drop, tables())]).open().unwrap();
    for key in ["c", "null"] {
        assert_eq!(setters(&db, "children", key), [("id".into(), 1), ("parent".into(), 2)].into());
    }
    assert_eq!(setters(&db, "parents", "p")["id"], 2);
    assert_eq!(
        db.store.on_writer(|db, _| db
            .query_row("SELECT parent_generation FROM _coven_references", [], |r| {
                coven_database_base::write_encoding::counter(r.get(0)?)
            })
            .unwrap()),
        1
    );
    db.sql("DELETE FROM parents").unwrap();
    assert_eq!(db.count("children"), 2);
    db.close();
}

fn rebuilding_the_same_schema_is_breaking(copy: &'static str, title_setter: u64) {
    let store = seeded();
    let db = store.migrate(notes(),sequence(vec![Migration::breaking_with(2, "rebuild", move |c| {
            c.execute_batch(&format!("CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,body TEXT NOT NULL DEFAULT ''); INSERT INTO rebuilt SELECT id,{copy},body FROM notes; DROP TABLE notes; ALTER TABLE rebuilt RENAME TO notes"))?;
            Ok(())
        }, coven_database_base::OldWrites::Drop, notes())])).open().unwrap();
    assert_eq!(db.outcomes[0].change, MigrationChange::Breaking);
    assert_eq!(setters(&db, "notes", "n")["title"], title_setter);
    assert_eq!(db.records().len(), 3);
    db.close();
}

coven_foundation::test_cases! {
    test;
    rebuilding_the_same_schema_is_breaking;
    rebuilding_the_same_schema_with_the_same_values_is_breaking("title", 2);
    rebuilding_the_same_schema_with_a_changed_value_is_breaking("upper(title)", 3);
}

#[test]
fn an_explicit_column_rename_survives_a_subsequent_table_rebuild() {
    let store = seeded();
    let db = store.migrate(notes(),sequence(vec![Migration::breaking(2, "rename and rebuild", "ALTER TABLE notes RENAME COLUMN title TO name; CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,name TEXT NOT NULL,body TEXT); INSERT INTO rebuilt SELECT * FROM notes; DROP TABLE notes; ALTER TABLE rebuilt RENAME TO notes", coven_database_base::OldWrites::Drop, notes())])).open().unwrap();
    assert_eq!(setters(&db, "notes", "n")["name"], 2);
    db.close();
}

#[test]
fn changing_primary_key_arity_deletes_old_rows_and_inserts_new_ones() {
    let store = seeded();
    let db = store.migrate(vec![SyncedTable::new("notes",RowIdentity::SharedKey).key_columns(["id","part"])],sequence(vec![Migration::breaking(2, "key", "CREATE TABLE rebuilt(id TEXT NOT NULL,part INT NOT NULL,title TEXT NOT NULL,body TEXT,PRIMARY KEY(id,part)); INSERT INTO rebuilt SELECT id,1,title,body FROM notes; DROP TABLE notes; ALTER TABLE rebuilt RENAME TO notes", coven_database_base::OldWrites::Drop, notes())])).open().unwrap();
    assert_eq!(db.count("notes"), 2);
    db.store.on_writer(|db, _| {
        let numbers = db
            .query(
                &format!(
                    "SELECT w.number FROM {cells} c JOIN _coven_writes w ON w.id=c.write_id",
                    cells = coven_database_base::internal_schema::CELL_WRITERS_SQL
                ),
                [],
                |r| coven_database_base::write_encoding::counter(r.get(0)?),
            )
            .unwrap();
        assert_eq!(numbers, vec![3; 8]);
    });
    db.close();
}

#[test]
fn renaming_a_composite_reference_keeps_its_shared_setter() {
    const INITIAL: &str = "CREATE TABLE parents(a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT,FOREIGN KEY(a,b) REFERENCES parents(a,b))";
    let tables = || {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey).key_columns(["a", "b"]),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ]
    };
    let store = MigrationStore::new();
    let db = store.schema(tables(), INITIAL).unwrap();
    db.sql("INSERT INTO parents VALUES('a','b'),('a','c'); INSERT INTO children VALUES('child','a','b')").unwrap();
    db.sql("UPDATE children SET b='c'").unwrap();
    db.close();
    let db = store
        .migrate(
            tables(),
            vec![
                Migration::addition(1, "initial", INITIAL),
                Migration::breaking(
                    2,
                    "rename",
                    "ALTER TABLE children RENAME COLUMN a TO renamed",
                    coven_database_base::OldWrites::Drop,
                    tables(),
                ),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(
        setters(&db, "children", "child"),
        [("id".into(), 1), ("renamed".into(), 2), ("b".into(), 2)].into()
    );
    db.close();
}

#[test]
fn matching_cells_survive_absence_between_migrations_of_one_run() {
    let store = seeded();
    let db = store
        .migrate(
            notes(),
            sequence(vec![
                Migration::breaking(
                    2,
                    "drop",
                    "ALTER TABLE notes DROP COLUMN body",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
                Migration::addition(
                    3,
                    "recreate",
                    "ALTER TABLE notes ADD COLUMN body TEXT DEFAULT 'body'",
                ),
            ]),
        )
        .open()
        .unwrap();
    assert_eq!(setters(&db, "notes", "n")["body"], 1);
    assert_eq!(setters(&db, "notes", "deleted")["body"], 3);
    assert_eq!(db.records().len(), 3);
    assert_eq!(db.records()[2].header.schema_version, 3);
    db.close();
}

/// Defensive mode refuses SQL that could damage the database file in a
/// migration too: writing an FTS5 index's own data table fails it (§4).
#[test]
fn a_migration_writing_an_indexs_own_table_fails() {
    let error = crate::test_support::MigrationStore::new()
        .migrate(
            vec![],
            vec![Migration::addition(
                1,
                "index",
                "CREATE VIRTUAL TABLE note_search USING fts5(title);
                 DELETE FROM note_search_data",
            )],
        )
        .open()
        .err()
        .unwrap();
    match database_error(error) {
        DbError::Sqlite(error) => {
            assert!(error.to_string().contains("may not be modified"), "{error}")
        }
        error => panic!("expected SQLite to refuse, received {error:?}"),
    }
}

/// A run lists the schema once after each migration's statements, and the
/// run's checks and the rest of the open read no table's columns again.
#[test]
fn a_run_lists_each_state_of_the_schema_once() {
    let fixture = MigrationStore::new();
    let db = fixture.migrate(notes(), sequence(vec![])).open().unwrap();
    db.sql("INSERT INTO notes VALUES('n','Title','body')").unwrap();
    db.close();
    let migrations = sequence(vec![
        Migration::addition(2, "more", "CREATE TABLE more(id TEXT NOT NULL PRIMARY KEY)"),
        Migration::breaking(
            3,
            "retitle",
            "UPDATE notes SET title=upper(title)",
            coven_database_base::OldWrites::Drop,
            notes(),
        ),
    ]);
    let db = fixture.migrate(notes(), migrations).open().unwrap();
    let reads = db
        .store
        .on_writer(|writer, _| writer.profiled_statements())
        .into_iter()
        .filter(|statement| statement.sql.contains("table_xinfo='notes'"))
        .map(|statement| statement.sql)
        .collect::<Vec<_>>();
    assert_eq!(reads.len(), 2, "one after each migration: {reads:#?}");
    db.close();
}
