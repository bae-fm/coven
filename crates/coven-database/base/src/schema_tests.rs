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

#[test]
fn set_default_errors_identify_composite_implicit_and_self_references() {
    for (schema, key) in [
        (
            "CREATE TABLE parent(a TEXT,b TEXT,PRIMARY KEY(a,b)); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE SET DEFAULT)",
            "(\"x\", \"y\") REFERENCES \"parent\" (\"a\", \"b\")",
        ),
        (
            "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES parent ON UPDATE SET DEFAULT)",
            "(\"p\") REFERENCES \"parent\"",
        ),
        (
            "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES child(id) ON DELETE SET DEFAULT)",
            "(\"p\") REFERENCES \"child\" (\"id\")",
        ),
        (
            "CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES missing(id) ON DELETE SET DEFAULT)",
            "(\"p\") REFERENCES \"missing\" (\"id\")",
        ),
    ] {
        let expected = SchemaError::SetDefault {
            table: "child".into(),
            key: key.into(),
        };
        assert!(expected.to_string().contains(key));
        assert!(expected.to_string().contains("child"));
        rejects(schema, vec![shared("child")], expected);
    }
}

#[test]
fn primary_key_rules_have_distinct_errors() {
    rejects(
        "CREATE TABLE notes (title TEXT)",
        notes_tables(),
        SchemaError::NoPrimaryKey { table: "notes".into() },
    );
    for schema in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY DEFAULT 'generated')",
    ] {
        rejects(schema, notes_tables(), SchemaError::GeneratedPrimaryKey { table: "notes".into() });
    }
    rejects(
        "CREATE TABLE notes (id BLOB NOT NULL PRIMARY KEY)",
        notes_tables(),
        SchemaError::IndependentKeyNotUuid { table: "notes".into() },
    );
    rejects(
        "CREATE TABLE notes (id TEXT NOT NULL, other TEXT NOT NULL, PRIMARY KEY(other,id))",
        vec![independent("notes").key_columns(["id", "other"])],
        SchemaError::KeyColumns { table: "notes".into() },
    );
}

#[test]
fn key_foreign_keys_cannot_replace_values_on_delete_or_update() {
    for schema in [
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON DELETE SET NULL)",
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY REFERENCES p(id) ON UPDATE SET NULL)",
    ] { rejects(schema, vec![shared("p"), shared("c")], SchemaError::PrimaryKeyAction { table: "c".into(), column: "id".into() }); }
}

/// A root's audience must be a stored column: every insert carries its
/// audience cell, and a generated column has none (§15.1).
#[test]
fn root_audience_requires_a_stored_nonnull_text_column() {
    for schema in [
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience TEXT)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, audience INTEGER NOT NULL)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) VIRTUAL)",
        "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, circle TEXT NOT NULL,
           audience TEXT NOT NULL GENERATED ALWAYS AS (circle) STORED)",
    ] {
        rejects(
            schema,
            vec![independent("notes").audience_column("audience")],
            SchemaError::AudienceColumn { table: "notes".into(), column: "audience".into() },
        );
    }
}

#[test]
fn descendant_audience_requires_one_foreign_key_column_into_synced_data() {
    rejects("CREATE TABLE p (id TEXT NOT NULL, x TEXT NOT NULL, PRIMARY KEY(id,x)); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT, p_x TEXT, FOREIGN KEY(p_id,p_x) REFERENCES p(id,x))", vec![shared("p").key_columns(["id","x"]), independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyColumns { table: "c".into() });
    rejects("CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id))", vec![independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() });
    rejects(
        "CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT)",
        vec![independent("c").audience_from("p_id")],
        SchemaError::AudienceForeignKeyTarget { table: "c".into(), column: "p_id".into() },
    );
    for schema in [
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON DELETE SET NULL)",
        "CREATE TABLE p (id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c (id TEXT NOT NULL PRIMARY KEY, p_id TEXT REFERENCES p(id) ON UPDATE SET NULL)",
    ] { rejects(schema, vec![shared("p"), independent("c").audience_from("p_id")], SchemaError::AudienceForeignKeyAction { table: "c".into(), column: "p_id".into() }); }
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

#[test]
fn declarations_have_distinct_errors() {
    rejects("SELECT 1", vec![shared("notes")], SchemaError::MissingTable { table: "notes".into() });
    rejects(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        vec![shared("notes"), shared("NOTES")],
        SchemaError::DuplicateTable { table: "NOTES".into() },
    );
    for declaration in [
        independent("notes").audience_column("audience").audience_from("parent"),
        independent("notes").audience_from("parent").audience_column("audience"),
        independent("notes")
            .audience_column("old")
            .audience_from("parent")
            .audience_column("audience"),
        independent("notes")
            .audience_from("old")
            .audience_column("audience")
            .audience_from("parent"),
    ] {
        rejects("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, parent TEXT REFERENCES notes(id))", vec![declaration], SchemaError::TwoAudiences { table: "notes".into() });
    }
    for schema in [
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER edited AFTER UPDATE ON local WHEN NOT coven_applying() BEGIN SELECT 1; END",
    ] {
        rejects(schema, vec![shared("notes").shared_trigger("edited")], SchemaError::MissingTrigger { table: "notes".into(), trigger: "edited".into() });
    }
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

#[test]
fn file_columns_are_checked_on_the_synced_table_in_any_case() {
    for column in ["file", "FILE"] {
        checked(ATTACHMENTS, attachments(&[column])).unwrap();
    }
}

#[test]
fn a_view_or_another_tables_columns_cannot_satisfy_a_file_column() {
    for schema in [
        "CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        "CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY,file TEXT); CREATE VIEW attachments AS SELECT * FROM local",
    ] {
        rejects(
            schema,
            attachments(&["file"]),
            SchemaError::MissingTable { table: "attachments".into() },
        );
    }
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
#[test]
fn an_sql_foreign_key_into_the_files_table_is_refused() {
    for (files, schema) in [
        (
            &["file"][..],
            "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES coven_files(id))",
        ),
        (
            &[][..],
            "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES coven_files(id))",
        ),
        (
            &["file"][..],
            "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT); \
             CREATE TABLE seen(file TEXT PRIMARY KEY REFERENCES COVEN_FILES ON DELETE CASCADE)",
        ),
    ] {
        let error = checked(schema, attachments(files)).expect_err("a key into coven_files");
        assert!(
            matches!(&error, DbError::Schema(SchemaError::FilesForeignKey { key, .. })
                if key.to_ascii_lowercase().contains("references \"coven_files\"")),
            "{schema}: {error:?}"
        );
    }
}

#[test]
fn reserved_prefixes_are_refused_in_synced_declarations() {
    for name in ["_coven_private", "_CoVeN_private", "coven_private", "CoVeN_private"] {
        let error = checked("", vec![shared(name)])
            .expect_err("coven refuses a synced table with a reserved name");
        assert!(matches!(error, DbError::InternalTable { table } if table == name));
    }
}

#[test]
fn impossible_actions_are_refused_in_synced_and_local_tables() {
    for synced in [false, true] {
        for event in ["DELETE", "UPDATE"] {
            for default in ["", "DEFAULT 'valid'"] {
                let tables = if synced { vec![shared("child")] } else { vec![] };
                let schema = format!("CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id TEXT NOT NULL PRIMARY KEY,parent TEXT NOT NULL {default} REFERENCES parent(id) ON {event} SET NULL)");
                rejects(
                    &schema,
                    tables,
                    SchemaError::ImpossibleAction {
                        table: "child".into(),
                        column: "parent".into(),
                    },
                );
            }
        }
    }
}

#[test]
fn nullable_set_null_actions_are_accepted() {
    for definition in [
        "parent TEXT REFERENCES parent(id) ON DELETE SET NULL",
        "parent TEXT REFERENCES parent(id) ON UPDATE SET NULL",
    ] {
        let schema = format!(
            "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE child(id INTEGER PRIMARY KEY,{definition})"
        );
        checked(&schema, vec![]).unwrap();
    }
}

#[test]
fn primary_references_accept_implicit_reordered_quoted_and_self_targets() {
    for reference in ["REFERENCES Parent", "REFERENCES Parent(a,b)", "REFERENCES pArEnT(\"B\",[A])"]
    {
        let schema = format!("CREATE TABLE Parent(a TEXT NOT NULL,b TEXT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE Child(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT,FOREIGN KEY(x,y) {reference})");
        checked(&schema, vec![shared("Parent").key_columns(["a", "b"]), shared("Child")]).unwrap();
    }
    checked(
        "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES nodes)",
        vec![shared("nodes")],
    )
    .unwrap();
}

fn refuses_collation(
    sql: &str,
    tables: Vec<SyncedTable>,
    table: &str,
    column: &str,
    collation: &str,
) {
    rejects(
        sql,
        tables,
        SchemaError::KeyCollation {
            table: table.into(),
            column: column.into(),
            collation: collation.into(),
        },
    );
}

#[test]
fn key_columns_that_fold_text_are_refused_on_every_key_kind() {
    for collation in ["NOCASE", "RTRIM"] {
        let c = collation;
        for (sql, tables, table, column) in [
            (format!("CREATE TABLE notes(id TEXT COLLATE {c} NOT NULL PRIMARY KEY)"), vec![shared("notes")], "notes", "id"),
            (format!("CREATE TABLE notes(id TEXT NOT NULL, PRIMARY KEY(id COLLATE {c})) WITHOUT ROWID"), vec![shared("notes")], "notes", "id"),
            (format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE {c} UNIQUE)"), vec![shared("notes")], "notes", "title"),
            (format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, UNIQUE(title COLLATE {c}))"), vec![shared("notes")], "notes", "title"),
            (format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX titled ON notes(title COLLATE {c})"), vec![shared("notes")], "notes", "title"),
            (format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE UNIQUE INDEX folded ON notes(lower(title) COLLATE {c})"), vec![shared("notes")], "notes", "folded"),
            // A BINARY index term still refuses the column's own collation, which
            // SQLite applies to an ordinary `title = ?` comparison.
            (format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT COLLATE {c}); CREATE UNIQUE INDEX titled ON notes(title COLLATE BINARY)"), vec![shared("notes")], "notes", "title"),
        ] {
            refuses_collation(&sql, tables, table, column, collation);
        }
        let references = |child: &str, parent: &str| {
            format!("CREATE TABLE parents(id TEXT {parent} NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT {child} REFERENCES parents(id) ON DELETE CASCADE)")
        };
        let folded = format!("COLLATE {c}");
        for (tables, child, parent, table, column) in [
            (
                vec![shared("parents"), shared("children")],
                folded.as_str(),
                "",
                "children",
                "parent",
            ),
            (vec![shared("parents")], folded.as_str(), "", "children", "parent"),
            (vec![shared("children")], folded.as_str(), "", "children", "parent"),
            (vec![shared("children")], "", folded.as_str(), "parents", "id"),
        ] {
            refuses_collation(&references(child, parent), tables, table, column, collation);
        }
    }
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
