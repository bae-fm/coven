use super::*;

#[test]
fn declaration_getters_expose_defaults_without_opening_a_database() {
    let table = SyncedTable::new("Notes", RowIdentity::IndependentUuid);
    assert_eq!(table.name(), "Notes");
    assert_eq!(table.identity(), &RowIdentity::IndependentUuid);
    assert_eq!(table.get_key_columns(), ["id"]);
    assert_eq!(table.write_permission(), WritePermission::Anyone);
    assert_eq!(table.get_audience_column(), None);
    assert_eq!(table.get_audience_from(), None);
    assert!(table.file_columns().is_empty());
    assert!(table.shared_triggers().is_empty());

    let file = FileColumn::new("File");
    assert_eq!(file.column(), "File");
    assert!(!file.is_write_once());

    let namespace = Namespace::new("Originals", Provenance::UserProvided, 12345);
    assert_eq!(namespace.name(), "Originals");
    assert_eq!(namespace.kind(), &Provenance::UserProvided);
    assert_eq!(namespace.cache_budget(), 12345);
}

#[test]
fn declaration_getters_preserve_the_builders_choices_and_spelling() {
    let table = SyncedTable::new("Attachments", RowIdentity::SharedKey)
        .key_columns(["Note", "Attachment"])
        .audience_from("Note")
        .owner_only()
        .shared_trigger("RecordInsert")
        .shared_trigger("RecordUpdate")
        .shared_trigger("RecordInsert")
        .file_column(FileColumn::new("Original").write_once())
        .file_column(FileColumn::new("Preview"));
    assert_eq!(table.name(), "Attachments");
    assert_eq!(table.identity(), &RowIdentity::SharedKey);
    assert_eq!(table.get_key_columns(), ["Note", "Attachment"]);
    assert_eq!(table.write_permission(), WritePermission::Owner);
    assert_eq!(table.clone().admin_only().write_permission(), WritePermission::Admin);
    assert_eq!(table.get_audience_column(), None);
    assert_eq!(table.get_audience_from(), Some("Note"));
    assert_eq!(table.shared_triggers(), ["RecordInsert", "RecordUpdate", "RecordInsert"]);
    assert_eq!(
        table.file_columns(),
        [FileColumn::new("Original").write_once(), FileColumn::new("Preview")]
    );

    let table = table.key_columns(["ReplacementKey"]);
    assert_eq!(table.get_key_columns(), ["ReplacementKey"]);
}

#[test]
fn audience_getters_preserve_conflicting_declarations_in_either_order() {
    let root = SyncedTable::new("Notes", RowIdentity::IndependentUuid)
        .audience_column("OldAudience")
        .audience_column("Audience");
    assert_eq!(root.get_audience_column(), Some("Audience"));
    assert_eq!(root.get_audience_from(), None);

    for table in [
        root.audience_from("Note"),
        SyncedTable::new("Notes", RowIdentity::IndependentUuid)
            .audience_from("Note")
            .audience_column("Audience"),
    ] {
        assert_eq!(table.get_audience_column(), Some("Audience"));
        assert_eq!(table.get_audience_from(), Some("Note"));
        let table = table.audience_from("Parent").audience_column("Readers");
        assert_eq!(table.get_audience_column(), Some("Readers"));
        assert_eq!(table.get_audience_from(), Some("Parent"));
    }
}
