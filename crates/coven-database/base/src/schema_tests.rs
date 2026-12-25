use crate::sqlite::tests::app_connection;
use crate::{DbError, FileColumn, RowIdentity, SchemaError, SyncedTable};

/// Read `sql`'s schema and check `tables` against it.
fn checked(sql: &str, tables: Vec<SyncedTable>) -> Result<(), DbError> {
    let directory = tempfile::tempdir().unwrap();
    let database = app_connection(&directory.path().join("store.db"), sql);
    super::Schema::read(&database, &crate::file_table::declared(&tables))?.validate(&tables)
}

fn rejects(sql: &str, tables: Vec<SyncedTable>, expected: SchemaError) {
    match checked(sql, tables).expect_err("invalid schema must fail") {
        DbError::Schema(error) => assert_eq!(error, expected),
        error => panic!("expected {expected:?}, received {error:?}"),
    }
}

fn shared(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}
fn independent(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::IndependentUuid)
}
fn notes_tables() -> Vec<SyncedTable> {
    vec![independent("notes")]
}

fn a_set_default_action_names_its_key(schema: &str, key: &str) {
    let expected = SchemaError::SetDefault { table: "child".into(), key: key.into() };
    assert!(expected.to_string().contains(key));
    assert!(expected.to_string().contains("child"));
    rejects(schema, vec![shared("child")], expected);
}

coven_foundation::test_cases! {
    test;
    a_set_default_action_names_its_key;
    a_set_default_error_names_a_composite_key(
        "CREATE TABLE parent(a TEXT,b TEXT,PRIMARY KEY(a,b)); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE SET DEFAULT)",
        "(\"x\", \"y\") REFERENCES \"parent\" (\"a\", \"b\")"
    );
    a_set_default_error_names_an_implicit_target(
        "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent ON UPDATE SET DEFAULT)",
        "(\"p\") REFERENCES \"parent\""
    );
    a_set_default_error_names_a_self_reference(
        "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES child(id) ON DELETE SET DEFAULT)",
        "(\"p\") REFERENCES \"child\" (\"id\")"
    );
    a_set_default_error_names_a_missing_target(
        "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES missing(id) ON DELETE SET DEFAULT)",
        "(\"p\") REFERENCES \"missing\" (\"id\")"
    );
}

coven_foundation::test_cases! {
    test;
    rejects;
    a_table_with_no_primary_key_is_refused(
        "CREATE TABLE notes (title TEXT)",
        notes_tables(),
        SchemaError::NoPrimaryKey { table: "notes".into() }
    );
    an_integer_primary_key_is_refused_as_generated(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY)",
        notes_tables(),
        SchemaError::GeneratedPrimaryKey { table: "notes".into() }
    );
    an_autoincrement_primary_key_is_refused_as_generated(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT)",
        notes_tables(),
        SchemaError::GeneratedPrimaryKey { table: "notes".into() }
    );
    a_primary_key_with_a_default_is_refused_as_generated(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY DEFAULT 'generated')",
        notes_tables(),
        SchemaError::GeneratedPrimaryKey { table: "notes".into() }
    );
    an_independent_key_that_is_a_blob_is_refused(
        "CREATE TABLE notes (id BLOB NOT NULL PRIMARY KEY)",
        notes_tables(),
        SchemaError::IndependentKeyNotUuid { table: "notes".into() }
    );
    key_columns_in_another_order_than_the_key_are_refused(
        "CREATE TABLE notes (id TEXT NOT NULL, other TEXT NOT NULL, PRIMARY KEY(other,id))",
        vec![independent("notes").key_columns(["id", "other"])],
        SchemaError::KeyColumns { table: "notes".into() }
    );
}

coven_foundation::test_cases! {
    test;
    rejects;
    a_key_that_a_delete_would_null_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON DELETE SET NULL)",
        vec![shared("p"), shared("c")],
        SchemaError::PrimaryKeyAction { table: "c".into(), column: "id".into() }
    );
    a_key_that_an_update_would_null_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON UPDATE SET NULL)",
        vec![shared("p"), shared("c")],
        SchemaError::PrimaryKeyAction { table: "c".into(), column: "id".into() }
    );
}

// A root's audience must be a stored column: every insert carries its
// audience cell, and a generated column has none (§15.1).
coven_foundation::test_cases! {
    test;
    rejects;
    a_root_audience_without_its_column_is_refused(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY)",
        vec![independent("notes").audience_column("audience")],
        SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() }
    );
    a_nullable_root_audience_is_refused(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT)",
        vec![independent("notes").audience_column("audience")],
        SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() }
    );
    an_integer_root_audience_is_refused(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience INTEGER NOT NULL)",
        vec![independent("notes").audience_column("audience")],
        SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() }
    );
    a_virtual_root_audience_is_refused(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) VIRTUAL)",
        vec![independent("notes").audience_column("audience")],
        SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() }
    );
    a_generated_stored_root_audience_is_refused(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) STORED)",
        vec![independent("notes").audience_column("audience")],
        SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() }
    );
}

coven_foundation::test_cases! {
    test;
    rejects;
    a_descendant_audience_from_a_composite_key_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL, x TEXT NOT NULL, PRIMARY KEY(id,x)); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT, p_x TEXT, FOREIGN KEY(p_id,p_x) REFERENCES p(id,x))",
        vec![shared("p").key_columns(["id","x"]), independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyColumns { table: "c".into() }
    );
    a_descendant_audience_into_a_local_table_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id))",
        vec![independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() }
    );
    a_descendant_audience_from_a_column_with_no_key_is_refused(
        "CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT)",
        vec![independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() }
    );
    a_descendant_audience_that_a_delete_would_null_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON DELETE SET NULL)",
        vec![shared("p"), independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyAction { table: "c".into(), column: "p_id".into() }
    );
    a_descendant_audience_that_an_update_would_null_is_refused(
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON UPDATE SET NULL)",
        vec![shared("p"), independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyAction { table: "c".into(), column: "p_id".into() }
    );
}

#[test]
fn audience_cycles_include_self_references_and_longer_cycles() {
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES notes(id))",
        vec![independent("notes").audience_from("parent")],
        SchemaError::AudienceCycle { table: "notes".into() },
    );
    rejects("CREATE TABLE a (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES b(id)); CREATE TABLE b (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES c(id)); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES a(id))", vec![independent("a").audience_from("parent"), independent("b").audience_from("parent"), independent("c").audience_from("parent")], SchemaError::AudienceCycle { table: "a".into() });
}

#[test]
fn uniqueness_and_shared_keys_are_scoped_to_the_audience() {
    rejects("CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT); CREATE UNIQUE INDEX title_unique ON notes(title)", vec![independent("notes").audience_column("audience")], SchemaError::AudienceConstraint { table: "notes".into(), constraint: "title_unique".into() });
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL)",
        vec![shared("notes").audience_column("audience")],
        SchemaError::AudienceConstraint { table: "notes".into(), constraint: "PRIMARY KEY".into() },
    );
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id), label TEXT); CREATE UNIQUE INDEX label_unique ON c(label)", vec![shared("p"), independent("c").audience_from("p_id")], SchemaError::AudienceConstraint { table: "c".into(), constraint: "label_unique".into() });
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id))", vec![shared("p"), shared("c").audience_from("p_id")], SchemaError::AudienceConstraint { table: "c".into(), constraint: "PRIMARY KEY".into() });
    checked("CREATE TABLE p (audience TEXT NOT NULL, id TEXT NOT NULL, title TEXT, PRIMARY KEY(audience,id), UNIQUE(audience,title)); CREATE TABLE s (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (s_id TEXT NOT NULL REFERENCES s(id), id TEXT NOT NULL, label TEXT, PRIMARY KEY(s_id,id)); CREATE UNIQUE INDEX scoped_label ON c(s_id,lower(label))", vec![shared("p").key_columns(["audience","id"]).audience_column("audience"), shared("s"), shared("c").key_columns(["s_id","id"]).audience_from("s_id")]).unwrap();
}

coven_foundation::test_cases! {
    test;
    rejects;
    a_declared_table_that_is_missing_is_refused(
        "SELECT 1",
        vec![shared("notes")],
        SchemaError::MissingTable { table: "notes".into() }
    );
    a_table_declared_twice_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        vec![shared("notes"), shared("NOTES")],
        SchemaError::DuplicateTable { table: "NOTES".into() }
    );
    an_audience_column_then_a_parents_audience_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))",
        vec![independent("notes").audience_column("audience").audience_from("parent")],
        SchemaError::TwoAudiences { table: "notes".into() }
    );
    a_parents_audience_then_an_audience_column_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))",
        vec![independent("notes").audience_from("parent").audience_column("audience")],
        SchemaError::TwoAudiences { table: "notes".into() }
    );
    an_audience_column_declared_again_after_a_parents_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))",
        vec![independent("notes")
            .audience_column("old")
            .audience_from("parent")
            .audience_column("audience")],
        SchemaError::TwoAudiences { table: "notes".into() }
    );
    a_parents_audience_declared_again_after_a_column_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))",
        vec![independent("notes")
            .audience_from("old")
            .audience_column("audience")
            .audience_from("parent")],
        SchemaError::TwoAudiences { table: "notes".into() }
    );
    a_shared_trigger_that_is_missing_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        vec![shared("notes").shared_trigger("edited")],
        SchemaError::MissingTrigger { table: "notes".into(), trigger: "edited".into() }
    );
    a_shared_trigger_on_another_table_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER edited AFTER UPDATE ON local WHEN NOT coven_applying() BEGIN SELECT 1; END",
        vec![shared("notes").shared_trigger("edited")],
        SchemaError::MissingTrigger { table: "notes".into(), trigger: "edited".into() }
    );
}

const ATTACHMENTS: &str = "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT)";

/// The attachments table with `columns` as its file columns.
fn attachments(columns: &[&str]) -> Vec<SyncedTable> {
    let mut table = shared("attachments");
    for column in columns {
        table = table.file_column(FileColumn::new(*column));
    }
    vec![table]
}

fn a_file_column_is_found(column: &str) {
    checked(ATTACHMENTS, attachments(&[column])).unwrap();
}

coven_foundation::test_cases! {
    test;
    a_file_column_is_found;
    a_file_column_is_found_in_the_schemas_case("file");
    a_file_column_is_found_in_another_case("FILE");
}

coven_foundation::test_cases! {
    test;
    rejects;
    another_tables_column_cannot_satisfy_a_file_column(
        "CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        attachments(&["file"]),
        SchemaError::MissingTable { table: "attachments".into() }
    );
    a_views_column_cannot_satisfy_a_file_column(
        "CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY,file TEXT); CREATE VIEW attachments AS SELECT * FROM local",
        attachments(&["file"]),
        SchemaError::MissingTable { table: "attachments".into() }
    );
}

#[test]
fn a_file_column_declared_twice_is_refused() {
    rejects(
        ATTACHMENTS,
        attachments(&["file", "FILE"]),
        SchemaError::FileColumnRepeated { table: "attachments".into(), column: "file".into() },
    );
}

/// Coven writes a file column when its row moves to another audience, so the
/// column can't be generated or also reference another table.
#[test]
fn a_file_column_coven_could_not_write_is_refused() {
    rejects(
        "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT GENERATED ALWAYS AS (id) VIRTUAL)",
        attachments(&["file"]),
        SchemaError::FileColumnGenerated { table: "attachments".into(), column: "file".into() },
    );
    let mut tables = attachments(&["file"]);
    tables.push(shared("tokens"));
    rejects(
        "CREATE TABLE tokens(id TEXT NOT NULL PRIMARY KEY); \
         CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES tokens(id))",
        tables,
        SchemaError::FileColumnForeignKey { table: "attachments".into(), column: "file".into() },
    );
}

/// §17.2: a file column is the only way a row references a file. An app's
/// own SQL key into coven's files table is refused, on a file column or not,
/// in a synced table or a local one, however the table is spelled.
fn an_sql_key_into_the_files_table_is_refused(files: &[&str], schema: &str) {
    let error = checked(schema, attachments(files)).expect_err("a key into coven_files");
    assert!(
        matches!(&error, DbError::Schema(SchemaError::FilesForeignKey { key, .. })
                if key.to_ascii_lowercase().contains("references \"coven_files\"")),
        "{schema}: {error:?}"
    );
}

coven_foundation::test_cases! {
    test;
    an_sql_key_into_the_files_table_is_refused;
    a_file_columns_sql_key_into_the_files_table_is_refused(
        &["file"][..],
        "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES coven_files(id))"
    );
    another_columns_sql_key_into_the_files_table_is_refused(
        &[][..],
        "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES coven_files(id))"
    );
    a_local_tables_sql_key_into_the_files_table_is_refused(
        &["file"][..],
        "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT); \
             CREATE TABLE seen(file TEXT PRIMARY KEY REFERENCES COVEN_FILES ON DELETE CASCADE)"
    );
}

fn a_synced_table_with_a_reserved_name_is_refused(name: &str) {
    let error = checked("", vec![shared(name)])
        .expect_err("coven refuses a synced table with a reserved name");
    assert!(matches!(error, DbError::InternalTable { table } if table == name));
}

coven_foundation::test_cases! {
    test;
    a_synced_table_with_a_reserved_name_is_refused;
    a_synced_table_named_underscore_coven_is_refused("_coven_private");
    a_synced_table_named_mixed_case_underscore_coven_is_refused("_CoVeN_private");
    a_synced_table_named_coven_is_refused("coven_private");
    a_synced_table_named_mixed_case_coven_is_refused("CoVeN_private");
}

fn an_action_that_nulls_a_required_column_is_refused(synced: bool, event: &str, default: &str) {
    let tables = if synced { vec![shared("child")] } else { vec![] };
    let schema = format!("CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,parent TEXT NOT NULL {default} REFERENCES parent(id) ON {event} SET NULL)");
    rejects(
        &schema,
        tables,
        SchemaError::ImpossibleAction { table: "child".into(), column: "parent".into() },
    );
}

coven_foundation::test_cases! {
    test;
    an_action_that_nulls_a_required_column_is_refused;
    a_delete_that_nulls_a_required_local_column_is_refused(false, "DELETE", "");
    a_delete_that_nulls_a_required_local_column_with_a_default_is_refused(
        false,
        "DELETE",
        "DEFAULT 'valid'"
    );
    an_update_that_nulls_a_required_local_column_is_refused(false, "UPDATE", "");
    an_update_that_nulls_a_required_local_column_with_a_default_is_refused(
        false,
        "UPDATE",
        "DEFAULT 'valid'"
    );
    a_delete_that_nulls_a_required_synced_column_is_refused(true, "DELETE", "");
    a_delete_that_nulls_a_required_synced_column_with_a_default_is_refused(
        true,
        "DELETE",
        "DEFAULT 'valid'"
    );
    an_update_that_nulls_a_required_synced_column_is_refused(true, "UPDATE", "");
    an_update_that_nulls_a_required_synced_column_with_a_default_is_refused(
        true,
        "UPDATE",
        "DEFAULT 'valid'"
    );
}

fn an_action_that_nulls_a_nullable_column_is_accepted(definition: &str) {
    let schema = format!(
            "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY,{definition})"
        );
    checked(&schema, vec![]).unwrap();
}

coven_foundation::test_cases! {
    test;
    an_action_that_nulls_a_nullable_column_is_accepted;
    a_delete_that_nulls_a_nullable_column_is_accepted(
        "parent TEXT REFERENCES parent(id) ON DELETE SET NULL"
    );
    an_update_that_nulls_a_nullable_column_is_accepted(
        "parent TEXT REFERENCES parent(id) ON UPDATE SET NULL"
    );
}

fn a_composite_reference_is_accepted(reference: &str) {
    let schema = format!("CREATE TABLE Parent(a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE Child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) {reference})");
    checked(&schema, vec![shared("Parent").key_columns(["a", "b"]), shared("Child")]).unwrap();
}

coven_foundation::test_cases! {
    test;
    a_composite_reference_is_accepted;
    a_reference_with_an_implicit_target_is_accepted("REFERENCES Parent");
    a_reference_naming_its_target_columns_is_accepted("REFERENCES Parent(a,b)");
    a_reference_naming_reordered_quoted_columns_is_accepted("REFERENCES pArEnT(\"B\",[A])");
}

#[test]
fn a_reference_into_its_own_table_is_accepted() {
    checked(
        "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES nodes)",
        vec![shared("nodes")],
    )
    .unwrap();
}

/// A key whose column folds text is refused, with `synced` as the synced tables.
fn refuses_collation(sql: &str, synced: &[&str], table: &str, column: &str, collation: &str) {
    rejects(
        sql,
        synced.iter().copied().map(shared).collect(),
        SchemaError::KeyCollation {
            table: table.into(),
            column: column.into(),
            collation: collation.into(),
        },
    );
}

// One test for each kind of key and each collation that folds text. A BINARY
// index term still refuses the column's own collation, which SQLite applies to
// an ordinary `title = ?` comparison.
coven_foundation::test_cases! {
    test;
    refuses_collation;
    a_primary_key_column_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT COLLATE NOCASE NOT NULL PRIMARY KEY)",
        &["notes"],
        "notes",
        "id",
        "NOCASE"
    );
    a_primary_key_term_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL, PRIMARY KEY(id COLLATE NOCASE)) WITHOUT ROWID",
        &["notes"],
        "notes",
        "id",
        "NOCASE"
    );
    a_unique_column_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE NOCASE UNIQUE)",
        &["notes"],
        "notes",
        "title",
        "NOCASE"
    );
    a_unique_term_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, UNIQUE(title COLLATE NOCASE))",
        &["notes"],
        "notes",
        "title",
        "NOCASE"
    );
    a_unique_index_term_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX titled ON notes(title COLLATE NOCASE)",
        &["notes"],
        "notes",
        "title",
        "NOCASE"
    );
    a_unique_index_expression_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX folded ON notes(lower(title) COLLATE NOCASE)",
        &["notes"],
        "notes",
        "folded",
        "NOCASE"
    );
    a_binary_indexs_column_that_folds_with_nocase_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE NOCASE); CREATE UNIQUE INDEX titled ON notes(title COLLATE BINARY)",
        &["notes"],
        "notes",
        "title",
        "NOCASE"
    );
    a_synced_reference_that_folds_with_nocase_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE NOCASE REFERENCES parents(id) ON DELETE CASCADE)",
        &["parents", "children"],
        "children",
        "parent",
        "NOCASE"
    );
    a_local_childs_reference_that_folds_with_nocase_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE NOCASE REFERENCES parents(id) ON DELETE CASCADE)",
        &["parents"],
        "children",
        "parent",
        "NOCASE"
    );
    a_reference_into_a_local_table_that_folds_with_nocase_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE NOCASE REFERENCES parents(id) ON DELETE CASCADE)",
        &["children"],
        "children",
        "parent",
        "NOCASE"
    );
    a_local_tables_referenced_key_that_folds_with_nocase_is_refused(
        "CREATE TABLE parents(id TEXT COLLATE NOCASE NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES parents(id) ON DELETE CASCADE)",
        &["children"],
        "parents",
        "id",
        "NOCASE"
    );
    a_primary_key_column_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT COLLATE RTRIM NOT NULL PRIMARY KEY)",
        &["notes"],
        "notes",
        "id",
        "RTRIM"
    );
    a_primary_key_term_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL, PRIMARY KEY(id COLLATE RTRIM)) WITHOUT ROWID",
        &["notes"],
        "notes",
        "id",
        "RTRIM"
    );
    a_unique_column_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE RTRIM UNIQUE)",
        &["notes"],
        "notes",
        "title",
        "RTRIM"
    );
    a_unique_term_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, UNIQUE(title COLLATE RTRIM))",
        &["notes"],
        "notes",
        "title",
        "RTRIM"
    );
    a_unique_index_term_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX titled ON notes(title COLLATE RTRIM)",
        &["notes"],
        "notes",
        "title",
        "RTRIM"
    );
    a_unique_index_expression_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX folded ON notes(lower(title) COLLATE RTRIM)",
        &["notes"],
        "notes",
        "folded",
        "RTRIM"
    );
    a_binary_indexs_column_that_folds_with_rtrim_is_refused(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE RTRIM); CREATE UNIQUE INDEX titled ON notes(title COLLATE BINARY)",
        &["notes"],
        "notes",
        "title",
        "RTRIM"
    );
    a_synced_reference_that_folds_with_rtrim_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE RTRIM REFERENCES parents(id) ON DELETE CASCADE)",
        &["parents", "children"],
        "children",
        "parent",
        "RTRIM"
    );
    a_local_childs_reference_that_folds_with_rtrim_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE RTRIM REFERENCES parents(id) ON DELETE CASCADE)",
        &["parents"],
        "children",
        "parent",
        "RTRIM"
    );
    a_reference_into_a_local_table_that_folds_with_rtrim_is_refused(
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT COLLATE RTRIM REFERENCES parents(id) ON DELETE CASCADE)",
        &["children"],
        "children",
        "parent",
        "RTRIM"
    );
    a_local_tables_referenced_key_that_folds_with_rtrim_is_refused(
        "CREATE TABLE parents(id TEXT COLLATE RTRIM NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT REFERENCES parents(id) ON DELETE CASCADE)",
        &["children"],
        "parents",
        "id",
        "RTRIM"
    );
}

#[test]
fn binary_keys_and_folded_values_outside_keys_are_accepted() {
    checked(
        "CREATE TABLE notes(id TEXT COLLATE BINARY NOT NULL PRIMARY KEY, title TEXT COLLATE NOCASE, body TEXT COLLATE RTRIM, slug TEXT, UNIQUE(slug COLLATE BINARY));
         CREATE UNIQUE INDEX lowered ON notes(lower(title));
         CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, note TEXT COLLATE BINARY REFERENCES notes(id) ON DELETE CASCADE);
         CREATE TABLE local_words(word TEXT NOT NULL COLLATE NOCASE PRIMARY KEY, note TEXT REFERENCES local_words(word))",
        vec![shared("notes"), shared("tags")],
    )
    .unwrap();
}
