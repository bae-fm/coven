use crate::test_support::{local_write, queued_records, text_key, write_batch, AppStore};
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_database_domains::history::removal_view::DatabaseRemovalView;
use coven_database_domains::merge::merge_store::MergeStore;
use coven_format::value::Value;
use coven_merge::{ClaimOrder, Operation, UniqueConstraint};
use std::collections::BTreeMap;

fn table(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}

fn count(store: &AppStore, table: &str) -> i64 {
    store.on_writer(|db, _| {
        db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)).unwrap()
    })
}

#[test]
fn local_parent_deletion_records_cascade_and_null_as_ordinary_changes() {
    let store = AppStore::open(vec![table("notes"), table("attachments"), table("links")], "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,note_id TEXT REFERENCES notes(id) ON DELETE CASCADE); CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,note_id TEXT REFERENCES notes(id) ON DELETE SET NULL)");
    write_batch(&store, "INSERT INTO notes VALUES('43'); INSERT INTO attachments VALUES('8','43'); INSERT INTO links VALUES('5','43')");
    write_batch(&store, "DELETE FROM notes");
    let record = queued_records(&store).pop().unwrap();
    let rows = &record.parts[0].rows;
    assert_eq!(rows.len(), 3);
    for table in ["notes", "attachments"] {
        let row = rows.iter().find(|r| r.row.table == table).unwrap();
        assert_eq!(row.change.generation, 1);
        assert!(matches!(row.change.operation, Operation::Delete));
    }
    let link = rows.iter().find(|r| r.row.table == "links").unwrap();
    assert_eq!(link.change.generation, 1);
    let Operation::Update(columns) = &link.change.operation else { panic!("set null update") };
    assert_eq!(columns.len(), 1);
    assert_eq!(columns["note_id"].value, Value::Null);
    assert!(columns["note_id"].parents.is_empty());
    assert!(link.old.is_empty());
    assert!(link.sources.setters.contains_key("note_id"));
    assert_eq!(count(&store, "_coven_lost"), 0);
}

#[test]
fn local_restrict_and_no_action_children_refuse_parent_deletion_atomically() {
    for action in ["RESTRICT", "NO ACTION"] {
        let store = AppStore::open(
            vec![table("notes"), table("links")],
            &format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,note_id TEXT REFERENCES notes(id) ON DELETE {action})"),
        );
        write_batch(&store, "INSERT INTO notes VALUES('43'); INSERT INTO links VALUES('6','43')");
        let kept = || {
            (
                count(&store, "notes"),
                count(&store, "links"),
                count(&store, "_coven_rows"),
                count(&store, "_coven_uploads"),
            )
        };
        let before = kept();
        let refused = local_write(&store, |files| {
            files.execute_batch("DELETE FROM notes")?;
            Ok::<_, DbError>(())
        });
        assert!(matches!(refused, Err(DbError::Sqlite(_))), "{action}");
        assert_eq!(kept(), before, "{action}");
        assert_eq!(before, (1, 1, 2, 1));
    }
}

/// A generated column has no cell, so a claim on it dates from the latest
/// write that set a stored column it is computed from, through any chain of
/// generated columns: `tag` reads `folded`, which reads `title`. Renaming
/// "Plan" to "PLAN" leaves `tag` as it was, and still dates the claim (§9.2).
#[test]
fn a_generated_unique_claim_dates_from_its_stored_inputs() {
    let store = AppStore::open(
        vec![table("notes")],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,folded TEXT AS(lower(title)),tag TEXT AS(folded || '-') UNIQUE)",
    );
    write_batch(&store, "INSERT INTO notes(id,title) VALUES('n','Draft')");
    write_batch(&store, "UPDATE notes SET title='Plan'");
    write_batch(&store, "UPDATE notes SET title='PLAN'");
    let writes = queued_records(&store);
    assert!(writes[2].header.timestamp > writes[1].header.timestamp);
    store.in_write(|db, call, schema| {
        let row = &writes[0].parts[0].rows[0].row;
        assert_eq!(row.key, text_key("n"));
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let merged = MergeStore::new(db, call, &app);
        let updates = BTreeMap::new();
        let deleted = BTreeMap::new();
        let view =
            DatabaseRemovalView::new(db, call, &merged, schema, &app, &updates, &deleted, None)
                .unwrap();
        let evaluated = view.evaluated(row).unwrap();
        assert_eq!(evaluated.values["tag"], Value::Text("plan-".into()));
        assert_eq!(
            evaluated.constraints.unique[&UniqueConstraint::from(["tag"])].order,
            ClaimOrder::Local { number: writes[2].header.position.number }
        );
    });
}
