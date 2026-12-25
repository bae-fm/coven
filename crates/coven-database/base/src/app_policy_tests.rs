use crate::sqlite::tests::coven_tables;
use crate::sqlite::StoreSql;
use crate::{DbError, RowIdentity, SyncedTable};
use sqlive::rusqlite::types::FromSql;

/// A store's database holding coven's tables, on a connection judged by
/// coven's policy for an app's synced tables.
struct App {
    db: StoreSql,
    _directory: tempfile::TempDir,
}

fn app(tables: &[SyncedTable]) -> App {
    let directory = tempfile::tempdir().unwrap();
    let db = coven_tables(&directory.path().join("store.db"), tables);
    App { db, _directory: directory }
}

/// The notes table, synced, with `shared` as its shared triggers.
fn notes(shared: &[&str]) -> Vec<SyncedTable> {
    let mut table = SyncedTable::new("notes", RowIdentity::SharedKey);
    for trigger in shared {
        table = table.shared_trigger(*trigger);
    }
    vec![table]
}

impl App {
    /// Run `sql` as a migration runs the app's statements: all in one
    /// transaction.
    fn migrate(&mut self, sql: &str) -> Result<(), DbError> {
        self.db.transaction(|db| Ok(db.app_batch(sql)?))
    }

    /// Run `statement` as a write runs the app's SQL.
    fn write(&mut self, statement: &str) -> Result<(), DbError> {
        self.db.transaction(|db| {
            let _scope = db.write_scope();
            db.app_execute(statement, [])?;
            Ok(())
        })
    }

    /// The one value `query` reads.
    fn value<T: FromSql>(&self, query: &str) -> T {
        self.db.query_row(query, [], |r| r.get(0)).unwrap()
    }
}

/// The error that refuses the app's `statement` in a migration's transaction.
fn refused(db: &StoreSql, statement: &str) -> DbError {
    DbError::from(db.app_execute(statement, []).expect_err(statement))
}

fn is_hidden_rowid(error: &DbError) -> bool {
    matches!(error, DbError::StatementForbidden { operation: "changing a hidden rowid" })
}

fn an_app_statement_on_an_internal_object_is_refused(attack: &str) {
    let error = app(&[]).migrate(attack).unwrap_err();
    assert!(matches!(error, DbError::InternalTable { .. }), "{attack}: {error:?}");
}

coven_foundation::test_cases! {
    test;
    an_app_statement_on_an_internal_object_is_refused;
    an_app_cannot_read_an_internal_table("SELECT * FROM _coven_rows");
    an_app_cannot_read_an_internal_table_named_in_capitals("SELECT count(*) FROM _COVEN_ROWS");
    an_app_cannot_drop_an_internal_table("DROP TABLE _coven_columns");
    an_app_cannot_alter_an_internal_table("ALTER TABLE _coven_rows ADD COLUMN bad INTEGER");
    an_app_cannot_read_an_internal_table_through_a_view(
        "CREATE VIEW hidden AS SELECT * FROM _coven_rows; SELECT * FROM hidden"
    );
}

/// An object or rename destination named with a reserved prefix is refused,
/// whatever the statement and the prefix's letter case.
async fn a_reserved_name_is_refused(prefix: &str, statement: &str) {
    let name = format!("{prefix}private");
    let operation = statement.replace("{name}", &name);
    let error = app(&[])
        .migrate(&format!("CREATE TABLE local(x NOT NULL PRIMARY KEY); {operation}"))
        .expect_err("coven refuses an object with a reserved name");
    assert!(
        matches!(&error, DbError::InternalTable { table } if table.eq_ignore_ascii_case(&name)),
        "{prefix}: {operation}: {error:?}"
    );
}

// One test for each prefix and each statement that makes or renames an
// object, so they run in parallel.
coven_foundation::test_cases! {
    tokio::test;
    a_reserved_name_is_refused;
    the_underscore_coven_prefix_is_refused_by_create_table("_coven_", "CREATE TABLE {name}(x)");
    the_underscore_coven_prefix_is_refused_by_create_temp_table("_coven_", "CREATE TEMP TABLE {name}(x)");
    the_underscore_coven_prefix_is_refused_by_create_virtual_table("_coven_", "CREATE VIRTUAL TABLE {name} USING fts5(x)");
    the_underscore_coven_prefix_is_refused_by_create_index("_coven_", "CREATE INDEX {name} ON local(x)");
    the_underscore_coven_prefix_is_refused_by_create_index_on_a_temp_table("_coven_", "CREATE TEMP TABLE scratch(x); CREATE INDEX {name} ON scratch(x)");
    the_underscore_coven_prefix_is_refused_by_create_trigger("_coven_", "CREATE TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_underscore_coven_prefix_is_refused_by_create_temp_trigger("_coven_", "CREATE TEMP TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_underscore_coven_prefix_is_refused_by_create_view("_coven_", "CREATE VIEW {name} AS SELECT x FROM local");
    the_underscore_coven_prefix_is_refused_by_create_temp_view("_coven_", "CREATE TEMP VIEW {name} AS SELECT x FROM local");
    the_underscore_coven_prefix_is_refused_by_rename_to_a_bare_name("_coven_", "ALTER TABLE local RENAME TO {name}");
    the_underscore_coven_prefix_is_refused_by_rename_to_a_double_quoted_name("_coven_", "ALTER TABLE local RENAME TO \"{name}\"");
    the_underscore_coven_prefix_is_refused_by_rename_to_a_bracketed_name("_coven_", "ALTER TABLE local RENAME TO [{name}]");
    the_underscore_coven_prefix_is_refused_by_rename_to_a_backticked_name("_coven_", "ALTER TABLE local RENAME TO `{name}`");
    the_underscore_coven_prefix_is_refused_by_rename_to_a_string_name("_coven_", "ALTER TABLE local RENAME TO '{name}'");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_table("_CoVeN_", "CREATE TABLE {name}(x)");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_temp_table("_CoVeN_", "CREATE TEMP TABLE {name}(x)");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_virtual_table("_CoVeN_", "CREATE VIRTUAL TABLE {name} USING fts5(x)");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_index("_CoVeN_", "CREATE INDEX {name} ON local(x)");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_index_on_a_temp_table("_CoVeN_", "CREATE TEMP TABLE scratch(x); CREATE INDEX {name} ON scratch(x)");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_trigger("_CoVeN_", "CREATE TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_temp_trigger("_CoVeN_", "CREATE TEMP TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_view("_CoVeN_", "CREATE VIEW {name} AS SELECT x FROM local");
    the_mixed_case_underscore_coven_prefix_is_refused_by_create_temp_view("_CoVeN_", "CREATE TEMP VIEW {name} AS SELECT x FROM local");
    the_mixed_case_underscore_coven_prefix_is_refused_by_rename_to_a_bare_name("_CoVeN_", "ALTER TABLE local RENAME TO {name}");
    the_mixed_case_underscore_coven_prefix_is_refused_by_rename_to_a_double_quoted_name("_CoVeN_", "ALTER TABLE local RENAME TO \"{name}\"");
    the_mixed_case_underscore_coven_prefix_is_refused_by_rename_to_a_bracketed_name("_CoVeN_", "ALTER TABLE local RENAME TO [{name}]");
    the_mixed_case_underscore_coven_prefix_is_refused_by_rename_to_a_backticked_name("_CoVeN_", "ALTER TABLE local RENAME TO `{name}`");
    the_mixed_case_underscore_coven_prefix_is_refused_by_rename_to_a_string_name("_CoVeN_", "ALTER TABLE local RENAME TO '{name}'");
    the_coven_prefix_is_refused_by_create_table("coven_", "CREATE TABLE {name}(x)");
    the_coven_prefix_is_refused_by_create_temp_table("coven_", "CREATE TEMP TABLE {name}(x)");
    the_coven_prefix_is_refused_by_create_virtual_table("coven_", "CREATE VIRTUAL TABLE {name} USING fts5(x)");
    the_coven_prefix_is_refused_by_create_index("coven_", "CREATE INDEX {name} ON local(x)");
    the_coven_prefix_is_refused_by_create_index_on_a_temp_table("coven_", "CREATE TEMP TABLE scratch(x); CREATE INDEX {name} ON scratch(x)");
    the_coven_prefix_is_refused_by_create_trigger("coven_", "CREATE TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_coven_prefix_is_refused_by_create_temp_trigger("coven_", "CREATE TEMP TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_coven_prefix_is_refused_by_create_view("coven_", "CREATE VIEW {name} AS SELECT x FROM local");
    the_coven_prefix_is_refused_by_create_temp_view("coven_", "CREATE TEMP VIEW {name} AS SELECT x FROM local");
    the_coven_prefix_is_refused_by_rename_to_a_bare_name("coven_", "ALTER TABLE local RENAME TO {name}");
    the_coven_prefix_is_refused_by_rename_to_a_double_quoted_name("coven_", "ALTER TABLE local RENAME TO \"{name}\"");
    the_coven_prefix_is_refused_by_rename_to_a_bracketed_name("coven_", "ALTER TABLE local RENAME TO [{name}]");
    the_coven_prefix_is_refused_by_rename_to_a_backticked_name("coven_", "ALTER TABLE local RENAME TO `{name}`");
    the_coven_prefix_is_refused_by_rename_to_a_string_name("coven_", "ALTER TABLE local RENAME TO '{name}'");
    the_mixed_case_coven_prefix_is_refused_by_create_table("CoVeN_", "CREATE TABLE {name}(x)");
    the_mixed_case_coven_prefix_is_refused_by_create_temp_table("CoVeN_", "CREATE TEMP TABLE {name}(x)");
    the_mixed_case_coven_prefix_is_refused_by_create_virtual_table("CoVeN_", "CREATE VIRTUAL TABLE {name} USING fts5(x)");
    the_mixed_case_coven_prefix_is_refused_by_create_index("CoVeN_", "CREATE INDEX {name} ON local(x)");
    the_mixed_case_coven_prefix_is_refused_by_create_index_on_a_temp_table("CoVeN_", "CREATE TEMP TABLE scratch(x); CREATE INDEX {name} ON scratch(x)");
    the_mixed_case_coven_prefix_is_refused_by_create_trigger("CoVeN_", "CREATE TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_mixed_case_coven_prefix_is_refused_by_create_temp_trigger("CoVeN_", "CREATE TEMP TRIGGER {name} AFTER INSERT ON local BEGIN SELECT 1; END");
    the_mixed_case_coven_prefix_is_refused_by_create_view("CoVeN_", "CREATE VIEW {name} AS SELECT x FROM local");
    the_mixed_case_coven_prefix_is_refused_by_create_temp_view("CoVeN_", "CREATE TEMP VIEW {name} AS SELECT x FROM local");
    the_mixed_case_coven_prefix_is_refused_by_rename_to_a_bare_name("CoVeN_", "ALTER TABLE local RENAME TO {name}");
    the_mixed_case_coven_prefix_is_refused_by_rename_to_a_double_quoted_name("CoVeN_", "ALTER TABLE local RENAME TO \"{name}\"");
    the_mixed_case_coven_prefix_is_refused_by_rename_to_a_bracketed_name("CoVeN_", "ALTER TABLE local RENAME TO [{name}]");
    the_mixed_case_coven_prefix_is_refused_by_rename_to_a_backticked_name("CoVeN_", "ALTER TABLE local RENAME TO `{name}`");
    the_mixed_case_coven_prefix_is_refused_by_rename_to_a_string_name("CoVeN_", "ALTER TABLE local RENAME TO '{name}'");
}

fn a_name_like_a_reserved_prefix_remains_an_app_table(name: &str) {
    let mut app = app(&[SyncedTable::new(name, RowIdentity::SharedKey)]);
    app.migrate(&format!("CREATE TABLE {name}(id TEXT NOT NULL PRIMARY KEY); REINDEX {name}"))
        .unwrap();
    app.write(&format!("INSERT INTO {name} VALUES('app')")).unwrap();
    assert_eq!(app.value::<String>(&format!("SELECT id FROM {name}")), "app");
}

coven_foundation::test_cases! {
    test;
    a_name_like_a_reserved_prefix_remains_an_app_table;
    a_table_named_coven_remains_the_apps("coven");
    a_table_named_underscore_coven_remains_the_apps("_coven");
    a_table_named_with_coven_inside_remains_the_apps("xcoven_private");
    a_table_named_covenant_remains_the_apps("_covenant");
    a_table_named_after_an_app_prefix_remains_the_apps("app_coven_rows");
}

/// A write changes no schema, so it can't make a trigger on a table the app
/// may follow either.
#[test]
fn a_write_cannot_create_a_trigger_on_a_followed_table() {
    let error = app(&[])
        .write("CREATE TRIGGER noted AFTER INSERT ON coven_files BEGIN SELECT 1; END")
        .unwrap_err();
    assert!(
        matches!(error, DbError::StatementForbidden { operation: "schema changes in a write" }),
        "{error:?}"
    );
}

fn a_triggers_target_is_rejected_before_any_row_changes(shared: bool) {
    let mut app = app(&notes(if shared { &["effect"] } else { &[] }));
    app.migrate("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, n INTEGER); CREATE TABLE local(n INTEGER PRIMARY KEY); INSERT INTO local VALUES (0)").unwrap();
    app.migrate(if shared {
            "CREATE TRIGGER effect AFTER INSERT ON notes WHEN NOT coven_applying() BEGIN UPDATE local SET n = n+1; END"
        } else {
            "CREATE TRIGGER effect AFTER INSERT ON notes BEGIN UPDATE notes SET n = n+1; END"
        })
        .unwrap();
    let error = app.migrate("INSERT INTO notes VALUES ('a',0)").unwrap_err();
    assert!(
        matches!(error, DbError::TriggerTarget { trigger, table } if trigger == "effect" && table == if shared { "local" } else { "notes" })
    );
    assert_eq!(app.value::<i64>("SELECT count(*) FROM notes"), 0);
    assert_eq!(app.value::<i64>("SELECT n FROM local"), 0);
}

coven_foundation::test_cases! {
    test;
    a_triggers_target_is_rejected_before_any_row_changes;
    a_local_triggers_synced_target_is_rejected_before_any_row_changes(false);
    a_shared_triggers_local_target_is_rejected_before_any_row_changes(true);
}

#[test]
fn permitted_local_and_shared_triggers_run_with_applying_false() {
    let mut app = app(&notes(&["shared"]));
    app.migrate("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, n INTEGER); CREATE TABLE local(n INTEGER PRIMARY KEY); INSERT INTO local VALUES (0); CREATE TRIGGER local_effect AFTER INSERT ON notes BEGIN UPDATE local SET n = n+1; END; CREATE TRIGGER shared AFTER INSERT ON notes WHEN NOT coven_applying() BEGIN UPDATE notes SET n = 7 WHERE id = new.id; END; INSERT INTO notes VALUES ('a',0)").unwrap();
    assert_eq!(app.value::<i64>("SELECT n FROM notes"), 7);
    assert_eq!(app.value::<i64>("SELECT n FROM local"), 1);
    assert!(!app.value::<bool>("SELECT coven_applying()"));
}

fn an_app_reindex_of_an_internal_index_is_refused(name: &str) {
    let error = app(&[]).migrate(&format!("REINDEX {name}")).unwrap_err();
    assert!(matches!(error, DbError::InternalTable { table } if table == name));
}

coven_foundation::test_cases! {
    test;
    an_app_reindex_of_an_internal_index_is_refused;
    an_app_cannot_reindex_an_internal_index("_coven_write_identity");
    an_app_cannot_reindex_an_internal_tables_automatic_index("sqlite_autoindex__coven_columns_1");
}

#[test]
fn a_temporary_table_with_a_synced_name_is_still_local() {
    let mut app = app(&notes(&["shared"]));
    app.migrate("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER shared AFTER INSERT ON notes WHEN NOT coven_applying() BEGIN SELECT 1; END; CREATE TEMP TABLE notes(id TEXT); CREATE TEMP TABLE source(id TEXT); CREATE TEMP TRIGGER local AFTER INSERT ON source BEGIN INSERT INTO notes VALUES(new.id); END; INSERT INTO source VALUES('local')").unwrap();
    assert_eq!(app.value::<i64>("SELECT count(*) FROM temp.notes"), 1);
}

#[test]
fn a_temporary_trigger_cannot_impersonate_a_declared_shared_trigger() {
    let error = app(&notes(&["shared"]))
        .migrate("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER shared AFTER INSERT ON notes WHEN NOT coven_applying() BEGIN SELECT 1; END; CREATE TEMP TRIGGER shared AFTER INSERT ON main.notes BEGIN UPDATE notes SET id = 'unguarded'; END; INSERT INTO notes VALUES('x')")
        .unwrap_err();
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

/// A hidden rowid is refused as an assignment, in a migration and in a write,
/// however the table's key and the column's name are written.
async fn a_hidden_rowid_assignment_is_refused(key: &str, column: &str) {
    let operation = format!("UPDATE items SET {column}=2");
    let schema = format!(
        "CREATE TABLE items({key},value TEXT); INSERT INTO items(id,value) VALUES(1,'original')"
    );
    let mut app = app(&[]);
    let error = app.migrate(&format!("{schema}; {operation}")).unwrap_err();
    assert!(is_hidden_rowid(&error), "migration: {key}: {operation}");
    app.migrate(&schema).unwrap();
    let error = app.write(&operation).unwrap_err();
    assert!(is_hidden_rowid(&error), "write: {key}: {operation}: {error:?}");
}

// One test for each key and each spelling of the hidden rowid's name, so
// they run in parallel.
coven_foundation::test_cases! {
    tokio::test;
    a_hidden_rowid_assignment_is_refused;
    hidden_rowid_assignments_are_refused_on_a_text_key_named_rowid("id TEXT NOT NULL PRIMARY KEY", "rowid");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_underscored_rowid("id TEXT NOT NULL PRIMARY KEY", "_rowid_");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_oid("id TEXT NOT NULL PRIMARY KEY", "oid");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_quoted_rowid("id TEXT NOT NULL PRIMARY KEY", "\"RoWiD\"");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_bracketed_oid("id TEXT NOT NULL PRIMARY KEY", "[OID]");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_backticked_rowid("id TEXT NOT NULL PRIMARY KEY", "`_rowid_`");
    hidden_rowid_assignments_are_refused_on_a_text_key_named_string_rowid("id TEXT NOT NULL PRIMARY KEY", "'rowid'");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_rowid("id INT NOT NULL PRIMARY KEY", "rowid");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_underscored_rowid("id INT NOT NULL PRIMARY KEY", "_rowid_");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_oid("id INT NOT NULL PRIMARY KEY", "oid");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_quoted_rowid("id INT NOT NULL PRIMARY KEY", "\"RoWiD\"");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_bracketed_oid("id INT NOT NULL PRIMARY KEY", "[OID]");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_backticked_rowid("id INT NOT NULL PRIMARY KEY", "`_rowid_`");
    hidden_rowid_assignments_are_refused_on_an_int_key_named_string_rowid("id INT NOT NULL PRIMARY KEY", "'rowid'");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_rowid("id INTEGER NOT NULL PRIMARY KEY DESC", "rowid");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_underscored_rowid("id INTEGER NOT NULL PRIMARY KEY DESC", "_rowid_");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_oid("id INTEGER NOT NULL PRIMARY KEY DESC", "oid");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_quoted_rowid("id INTEGER NOT NULL PRIMARY KEY DESC", "\"RoWiD\"");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_bracketed_oid("id INTEGER NOT NULL PRIMARY KEY DESC", "[OID]");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_backticked_rowid("id INTEGER NOT NULL PRIMARY KEY DESC", "`_rowid_`");
    hidden_rowid_assignments_are_refused_on_a_descending_integer_key_named_string_rowid("id INTEGER NOT NULL PRIMARY KEY DESC", "'rowid'");
}

fn a_declared_rowid_name_remains_writable(shape: &str, suffix: &str, column: &str) {
    let mut app = app(&[]);
    app.migrate(&format!("CREATE TABLE items({shape}){suffix}; INSERT INTO items(id,value) VALUES(1,'one'); UPDATE items SET {column}=2 WHERE id=1; INSERT INTO items({column},id,value) VALUES(3,3,'three')")).unwrap();
    app.write(&format!("UPDATE items SET {column}=4 WHERE id=3")).unwrap();
    app.write(&format!("INSERT INTO items({column},id,value) VALUES(5,5,'five')")).unwrap();
}

coven_foundation::test_cases! {
    test;
    a_declared_rowid_name_remains_writable;
    rowid_remains_writable_as_an_integer_keys_alias(
        "id INTEGER PRIMARY KEY,value TEXT",
        "",
        "rowid"
    );
    underscored_rowid_remains_writable_as_an_integer_keys_alias(
        "id INTEGER PRIMARY KEY,value TEXT",
        "",
        "_rowid_"
    );
    oid_remains_writable_as_an_integer_keys_alias("id INTEGER PRIMARY KEY,value TEXT", "", "oid");
    rowid_remains_writable_as_a_descending_table_keys_alias(
        "id INTEGER,value TEXT,PRIMARY KEY(id DESC)",
        "",
        "rowid"
    );
    underscored_rowid_remains_writable_as_a_descending_table_keys_alias(
        "id INTEGER,value TEXT,PRIMARY KEY(id DESC)",
        "",
        "_rowid_"
    );
    oid_remains_writable_as_a_descending_table_keys_alias(
        "id INTEGER,value TEXT,PRIMARY KEY(id DESC)",
        "",
        "oid"
    );
    rowid_remains_writable_as_a_declared_column(
        "id TEXT NOT NULL PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        "",
        "rowid"
    );
    underscored_rowid_remains_writable_as_a_declared_column(
        "id TEXT NOT NULL PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        "",
        "_rowid_"
    );
    oid_remains_writable_as_a_declared_column(
        "id TEXT NOT NULL PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        "",
        "oid"
    );
    rowid_remains_writable_as_a_column_without_rowids(
        "id TEXT PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        " WITHOUT ROWID",
        "rowid"
    );
    underscored_rowid_remains_writable_as_a_column_without_rowids(
        "id TEXT PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        " WITHOUT ROWID",
        "_rowid_"
    );
    oid_remains_writable_as_a_column_without_rowids(
        "id TEXT PRIMARY KEY,rowid INTEGER,_rowid_ INTEGER,oid INTEGER,value TEXT",
        " WITHOUT ROWID",
        "oid"
    );
}

#[test]
fn rowid_policy_covers_tuple_assignments_ctes_upserts_and_returning() {
    let mut app = app(&[]);
    app.migrate("CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY,value TEXT); INSERT INTO items VALUES('a','original')").unwrap();
    for statement in [
        "UPDATE items AS i SET (value,_rowid_)=('changed',2) RETURNING value",
        "WITH n(x) AS (SELECT 2) UPDATE main.items SET oid=(SELECT x FROM n) RETURNING value",
        "INSERT INTO items(id,value) VALUES('a','changed') ON CONFLICT(id) DO UPDATE SET rowid=2 RETURNING value",
    ] {
        let error = app.write(statement).unwrap_err();
        assert!(is_hidden_rowid(&error), "{statement}: {error:?}");
    }
}

fn a_triggers_rowid_change_is_refused_before_any_changes(trigger: &str, operation: &str) {
    let mut app = app(&[]);
    app.migrate(&format!("CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE {trigger} effect AFTER INSERT ON source BEGIN {operation}; END; CREATE TABLE target(id TEXT NOT NULL PRIMARY KEY); INSERT INTO target VALUES('a')")).unwrap();
    let error = app.migrate("INSERT INTO source VALUES(1)").unwrap_err();
    assert!(is_hidden_rowid(&error), "{trigger}: {operation}: {error:?}");
    assert_eq!(app.value::<i64>("SELECT count(*) FROM source"), 0);
    assert_eq!(app.value::<i64>("SELECT rowid FROM target"), 1);
}

coven_foundation::test_cases! {
    test;
    a_triggers_rowid_change_is_refused_before_any_changes;
    a_triggers_rowid_update_is_refused_before_any_changes("TRIGGER", "UPDATE target SET rowid=2");
    a_triggers_rowid_upsert_is_refused_before_any_changes(
        "TRIGGER",
        "INSERT INTO target(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET oid=2"
    );
    a_temporary_triggers_rowid_update_is_refused_before_any_changes(
        "TEMP TRIGGER",
        "UPDATE target SET rowid=2"
    );
    a_temporary_triggers_rowid_upsert_is_refused_before_any_changes(
        "TEMP TRIGGER",
        "INSERT INTO target(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET oid=2"
    );
}

#[test]
fn rowid_policy_distinguishes_temporary_tables_and_declared_alias_columns() {
    let mut app = app(&[]);
    app.db.transaction(|db| {
        db.app_batch("CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER); INSERT INTO items VALUES('a',1); CREATE TEMP TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items(rowid) VALUES(7); UPDATE items SET _rowid_=8; UPDATE main.items SET rowid=2;")?;
        assert_eq!(db.query_row("SELECT rowid FROM temp.items",[],|r|r.get::<_,i64>(0))?,8);
        assert_eq!(db.query_row("SELECT rowid FROM main.items",[],|r|r.get::<_,i64>(0))?,2);
        assert!(is_hidden_rowid(&refused(db, "UPDATE main.items SET oid=9")));
        db.app_execute("INSERT INTO main.items(_rowid_,id) VALUES(10,'b')", [])?;
        assert_eq!(db.query_row("SELECT oid FROM main.items WHERE id='a'",[],|r|r.get::<_,i64>(0))?,1);
        Ok::<_, DbError>(())
    })
    .unwrap();
}

fn a_temporary_trigger_of_another_event_leaves_its_namesake_alone(event: &str) {
    let mut app = app(&[]);
    app.migrate(&format!("CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE TABLE other(id INTEGER PRIMARY KEY); CREATE TABLE allowed(id INTEGER PRIMARY KEY); CREATE TEMP TRIGGER same AFTER {event} BEGIN UPDATE target SET rowid=2; END; CREATE TRIGGER same AFTER UPDATE OF _rowid_ ON source BEGIN INSERT INTO allowed VALUES(3); END; CREATE TABLE target(id TEXT NOT NULL PRIMARY KEY); INSERT INTO source VALUES(1); UPDATE source SET _rowid_=2;")).unwrap();
    assert_eq!(app.value::<i64>("SELECT id FROM source"), 2);
    assert_eq!(app.value::<i64>("SELECT id FROM allowed"), 3);
    assert_eq!(app.value::<i64>("SELECT count(*) FROM target"), 0);
}

coven_foundation::test_cases! {
    test;
    a_temporary_trigger_of_another_event_leaves_its_namesake_alone;
    a_temporary_trigger_on_another_table_leaves_its_namesake_alone("INSERT ON other");
    a_temporary_delete_trigger_leaves_its_namesake_alone("DELETE ON source");
    a_temporary_trigger_on_another_rowid_name_leaves_its_namesake_alone("UPDATE OF oid ON source");
}

fn the_rowid_policy_follows_a_statements_effects(schema: &str, statement: &str) {
    let mut app = app(&[]);
    app.migrate(schema).unwrap();
    app.migrate("CREATE TABLE target(id TEXT NOT NULL PRIMARY KEY); INSERT INTO target VALUES('a'); INSERT INTO source VALUES(1)").unwrap();
    if statement == "UPDATE source SET id=2" {
        app.migrate("INSERT INTO middle VALUES('b',1)").unwrap();
    }
    let error = app.migrate(statement).unwrap_err();
    assert!(is_hidden_rowid(&error), "{statement}: {error:?}");
    assert_eq!(app.value::<i64>("SELECT id FROM source"), 1);
    assert_eq!(app.value::<i64>("SELECT rowid FROM target"), 1);
}

coven_foundation::test_cases! {
    test;
    the_rowid_policy_follows_a_statements_effects;
    the_rowid_policy_follows_nested_alias_updates(
        "CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE TABLE middle(id INTEGER PRIMARY KEY); INSERT INTO middle VALUES(1); CREATE TRIGGER a_child AFTER UPDATE OF oid ON middle BEGIN UPDATE target SET rowid=2; END; CREATE TRIGGER z_parent AFTER UPDATE OF _rowid_ ON source BEGIN UPDATE middle SET oid=3; END;",
        "UPDATE source SET _rowid_=2"
    );
    the_rowid_policy_follows_foreign_key_actions(
        "CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE TABLE middle(id TEXT NOT NULL PRIMARY KEY, parent INTEGER REFERENCES source(id) ON UPDATE CASCADE); CREATE TRIGGER child AFTER UPDATE OF parent ON middle BEGIN UPDATE target SET rowid=2; END;",
        "UPDATE source SET id=2"
    );
}

#[test]
fn rowid_policy_uses_the_storage_schema_of_implicitly_temporary_triggers() {
    let mut app = app(&[]);
    app.db.transaction(|db| {
        db.app_batch("CREATE TABLE target(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE TEMP TABLE target(id INTEGER PRIMARY KEY); CREATE TEMP TABLE source(id INTEGER PRIMARY KEY); CREATE TRIGGER effect AFTER INSERT ON temp.source BEGIN INSERT INTO target(rowid) VALUES(4); END; INSERT INTO temp.source VALUES(1)")?;
        assert_eq!(db.query_row("SELECT id FROM temp.target",[],|r|r.get::<_,i64>(0))?,4);
        db.app_batch("CREATE TRIGGER main.effect AFTER INSERT ON source BEGIN UPDATE target SET rowid=4; END")?;
        assert!(is_hidden_rowid(&refused(db, "INSERT INTO main.source VALUES(1)")));
        Ok::<_, DbError>(())
    })
    .unwrap();
}

fn a_declared_alias_column_exposes_no_hidden_address(alias: &str) {
    let mut app = app(&[]);
    app.migrate(&format!("CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY,{alias} INTEGER); INSERT INTO items VALUES('a',1)")).unwrap();
    app.write(&format!("UPDATE items SET {alias}=2")).unwrap();
    assert_eq!(app.value::<i64>(&format!("SELECT {alias} FROM items")), 2);
    for hidden in ["rowid", "_rowid_", "oid"] {
        if hidden.eq_ignore_ascii_case(alias) {
            continue;
        }
        for statement in [
            format!("UPDATE items SET {hidden}=9"),
            format!("UPDATE items SET ({hidden},id)=(9,'b') RETURNING id"),
            format!("INSERT INTO items(id) VALUES('a') ON CONFLICT(id) DO UPDATE SET {hidden}=9"),
        ] {
            let error = app.write(&statement).unwrap_err();
            assert!(is_hidden_rowid(&error), "{alias}: {error:?}");
        }
    }
}

coven_foundation::test_cases! {
    test;
    a_declared_alias_column_exposes_no_hidden_address;
    a_declared_rowid_column_exposes_no_hidden_address("RoWiD");
    a_declared_underscored_rowid_column_exposes_no_hidden_address("_ROWID_");
    a_declared_oid_column_exposes_no_hidden_address("OiD");
}

/// A table that declares a column named `rowid` keeps a guard on its hidden
/// address (rowid_policy.rs). The app's migration can still drop the table,
/// and coven drops the guard with it. The migration can't drop the guard
/// alone.
#[test]
fn dropping_a_table_with_a_guarded_rowid_drops_its_guard() {
    const ITEMS: &str = "CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER)";
    let mut dropping = app(&[]);
    dropping.migrate(ITEMS).unwrap();
    dropping.migrate("DROP TABLE items").unwrap();
    let error = app(&[])
        .migrate(&format!("{ITEMS}; DROP TRIGGER temp._coven_rowid_guard_main_items"))
        .expect_err("coven refuses to drop the guard without its table");
    assert!(
        matches!(error, DbError::InternalTable { table } if table == "_coven_rowid_guard_main_items")
    );
}
