use crate::test_support::{local_write, notes, queued_records, AppStore, NOTES};
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_database_domains::history::write_sources::KeptForm;
use coven_database_domains::merge::{write_commit, write_commit_store, written_values};
use coven_database_domains::sending::upload::{self, UploadPlaintext};
use coven_format::dismissal::WriteFrame;
use coven_format::merge_fields;
use coven_format::write::{WritePart, WriteRecord};
use coven_format::write_stream::{PartDecoder, WriteHeaderFrame};
use sqlive::rusqlite::params;

/// A reference already of the type its parent's key column keeps names the
/// parent as it is, so it isn't staged for SQLite to convert.
#[test]
fn a_reference_of_its_parents_type_is_not_staged() {
    let store = AppStore::open(
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,
             parent TEXT NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    );
    local_write(&store, |files| {
        files.execute("INSERT INTO parents VALUES('p')", [])?;
        for i in 0..20 {
            files.execute("INSERT INTO children VALUES(?1,'p')", [format!("c{i}")])?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    let staged = store
        .on_writer(|writer, _| writer.profiled_statements())
        .iter()
        .filter(|s| s.sql.contains("_coven_affinity_"))
        .count();
    assert_eq!(staged, 0);
}

/// A local write's rows offer their creation in one statement that keeps an
/// earlier creation, and retain their source records without reading for a
/// repeat: the write's number is new, so none exists.
#[test]
fn a_new_write_offers_creations_and_retains_sources_without_reading() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    );
    let write = |sql: &'static str| {
        local_write(&store, |files| {
            files.execute_batch(sql)?;
            Ok::<_, DbError>(())
        })
        .unwrap()
    };
    let creations = || {
        store
            .on_writer(|writer, _| {
                writer.query("SELECT key,write_id FROM _coven_creations ORDER BY key", [], |r| {
                    Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Vec<u8>>(1)?))
                })
            })
            .unwrap()
    };
    write("INSERT INTO notes VALUES('a','one'),('b','one')");
    let first = creations();
    assert_eq!(first.len(), 2);
    // Each write starts a new profile, so each check reads the write before it.
    for sql in ["INSERT INTO notes VALUES('c','two')", "UPDATE notes SET title='three'"] {
        write(sql);
        assert_eq!(runs(&store, "SELECT write_id,creator FROM _coven_creations"), 0, "{sql}");
        assert_eq!(runs(&store, "SELECT (SELECT record FROM _coven_authored_changes"), 0, "{sql}");
    }
    let all = creations();
    assert_eq!(all.len(), 3);
    assert_eq!(all[..2], first[..], "an update leaves the earlier creations");
}

#[test]
fn reads_only_the_oldest_write_as_header_and_audience_streams() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '')",
    );
    let nothing = store.on_writer(|writer, _| upload::read(writer, |_| Ok::<_, DbError>(())));
    assert!(nothing.unwrap().is_none());
    local_write(&store, |files| {
        for i in 0..400 {
            files.execute(
                "INSERT INTO notes VALUES(?1,'title',?2)",
                (i.to_string(), "body".repeat(100)),
            )?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    let original = queued_records(&store).remove(0);
    local_write(&store, |files| {
        files.execute("INSERT INTO notes VALUES('later','title','body')", [])?;
        Ok::<_, DbError>(())
    })
    .unwrap();
    store.on_writer(|writer, _| upload::damage_newest_record(writer));
    let streamed = store
        .on_writer(|writer, _| {
            upload::read(writer, |upload| {
                let UploadPlaintext { header, header_frame, parts } = upload;
                assert_eq!(WriteHeaderFrame::decode(&header_frame).unwrap(), header);
                let mut decoded = Vec::new();
                for (part, bytes) in parts {
                    let mut decoder = PartDecoder::new(part.clone()).unwrap();
                    let mut rows = Vec::new();
                    let mut executions = Vec::new();
                    let mut dismissals = Vec::new();
                    for chunk in bytes {
                        for frame in decoder.chunk(&chunk?).unwrap() {
                            match frame {
                                WriteFrame::Change(row) => rows.push(row),
                                WriteFrame::Execution(execution) => executions.push(execution),
                                WriteFrame::Dismissal(dismissal) => dismissals.push(dismissal),
                            }
                        }
                    }
                    decoder.finish().unwrap();
                    decoded.push(WritePart {
                        executions,
                        audience: part.audience,
                        rows,
                        dismissals,
                    });
                }
                Ok::<_, DbError>(WriteRecord { header: header.header, parts: decoded })
            })
        })
        .unwrap()
        .unwrap();
    assert_eq!(streamed, original);
    let queued: i64 = store.on_writer(|writer, _| {
        writer.query_row("SELECT count(*) FROM _coven_uploads", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(queued, 2);
}

/// Run `statements` as one local write of `store`.
fn run(store: &AppStore, statements: &str) {
    local_write(store, |files| {
        files.execute_batch(statements)?;
        Ok::<_, DbError>(())
    })
    .unwrap();
}

/// The number of rows of `table` that match `rest` (a table name, with a
/// `WHERE` clause if it has one).
fn count(store: &AppStore, rest: &str) -> i64 {
    store.on_writer(|writer, _| {
        writer.query_row(&format!("SELECT count(*) FROM {rest}"), [], |r| r.get(0)).unwrap()
    })
}

/// How many of the statements the writer ran contain `text`.
fn runs(store: &AppStore, text: &str) -> usize {
    store
        .on_writer(|writer, _| writer.profiled_statements())
        .iter()
        .filter(|s| s.sql.contains(text))
        .count()
}

/// A write's merge state is stored in a statement for each kind of record,
/// not one for each row or column. A generation just inserted has no written
/// values to clear; one a write updates may. A generation's id is never read
/// back: storing it returns the id, and recording its removal state uses that.
#[test]
fn a_row_stores_its_cells_in_one_statement() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, body TEXT)",
    );
    run(
        &store,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<50)
         INSERT INTO notes SELECT 'note ' || i, 'title', 'body' FROM n",
    );
    assert_eq!(runs(&store, write_commit_store::STORES_CELLS), 1);
    assert_eq!(runs(&store, write_commit_store::STORES_ROWS), 1);
    assert_eq!(runs(&store, written_values::CLEARED), 0);
    assert_eq!(runs(&store, "SELECT constraint_id,value FROM _coven_claims"), 0);
    assert_eq!(runs(&store, "SELECT DISTINCT table_name,key,audience FROM _coven_rows"), 0);
    assert_eq!(runs(&store, "SELECT id FROM _coven_rows WHERE"), 0);
    assert_eq!(count(&store, "_coven_cells"), 150);
    run(&store, "UPDATE notes SET title='again' WHERE id<'note 2'");
    let updated = count(&store, "notes WHERE title='again'") as usize;
    let cleared = runs(&store, written_values::CLEARED);
    let claims = runs(&store, "SELECT constraint_id,value FROM _coven_claims");
    assert!(updated > 0);
    assert_eq!((cleared, claims), (updated, updated));
}

/// A write's references are upserted in a statement for the write, not one
/// for each reference: a row naming another parent takes the conflict path
/// and keeps its identity, and a write that leaves every reference alone
/// upserts none.
#[test]
fn a_write_upserts_its_references_in_one_statement() {
    let store = AppStore::open(
        vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("tags", RowIdentity::SharedKey),
        ],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT);
         CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, note TEXT REFERENCES notes(id), label TEXT)",
    );
    run(&store, "INSERT INTO notes VALUES('a','one'),('b','two'),('c','three')");
    let upserts = |store: &AppStore| runs(store, write_commit_store::STORES_REFERENCES);
    assert_eq!(upserts(&store), 0, "notes name no parent");
    let parents = |store: &AppStore| {
        store
            .on_writer(|writer, _| {
                writer.query(
                    "SELECT r.key,f.parent_key FROM _coven_references f JOIN _coven_rows r ON r.id=f.row_id ORDER BY r.key",
                    [],
                    |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
                )
            })
            .unwrap()
    };
    run(
        &store,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<60)
         INSERT INTO tags SELECT 'tag ' || printf('%02d', i), CASE WHEN i%2 THEN 'a' ELSE 'b' END, 'x' FROM n",
    );
    assert_eq!(upserts(&store), 1);
    let first = parents(&store);
    assert_eq!(first.len(), 60);
    run(&store, "UPDATE tags SET note='c' WHERE id<'tag 31'");
    assert_eq!(upserts(&store), 1);
    let second = parents(&store);
    assert_eq!(second.len(), 60);
    let moved = second.iter().zip(&first).filter(|(now, before)| now.1 != before.1).count();
    assert_eq!(moved, 30);
    assert_eq!(second[30..], first[30..]);
    assert!(second[..30].iter().all(|(_, parent)| *parent == second[0].1));
    run(&store, "UPDATE tags SET label='y'");
    assert_eq!(upserts(&store), 0, "no reference changed");
    run(&store, "UPDATE notes SET title='again'");
    assert_eq!(upserts(&store), 0, "a parent's own change leaves its children's references");
    assert_eq!(parents(&store), second);
}

/// A row with unique values is staged once to evaluate its merged state;
/// shown as that state, it holds the claims that evaluation read. A local
/// insert isn't evaluated, so the rows here are edited, each staged in its
/// state before the edit and after it.
#[test]
fn a_row_with_unique_values_is_evaluated_once() {
    let store = AppStore::open(
        vec![SyncedTable::new("tracks", RowIdentity::SharedKey)],
        "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release TEXT NOT NULL,
             position INTEGER NOT NULL CHECK(position >= 0), UNIQUE(release, position))",
    );
    local_write(&store, |files| {
        for i in 0..20 {
            files.execute("INSERT INTO tracks VALUES(?1,'r',?2)", (format!("t{i}"), i))?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    run(&store, "UPDATE tracks SET position=position+100");
    let staged = runs(&store, "INSERT INTO temp.\"_coven_eval_tracks\"");
    assert_eq!(staged, 40, "each row once before the edit and once after");
    assert_eq!(count(&store, "tracks"), 20);
}

/// Opens a store of `schema`, inserts two rows, edits both and returns how
/// many times the edit staged a row in a temporary table named as `table`
/// starts.
fn staged_by_an_edit(schema: &str, table: &str) -> usize {
    let store = AppStore::open(vec![SyncedTable::new("notes", RowIdentity::SharedKey)], schema);
    run(&store, "INSERT INTO notes VALUES('1','a',1),('2','b',2)");
    run(&store, "UPDATE notes SET title=title||'x'");
    assert_eq!(count(&store, "notes"), 2);
    runs(&store, &format!("INSERT INTO temp.\"{table}"))
}

/// A row is staged for evaluation once, and only when it has something to
/// evaluate: a unique value to read, a column SQLite would convert, or one
/// left to its default. A row of plainly typed values that the table stores
/// as written is judged as it is (§9.3). An edit stages a row once in its
/// state before and once after, in the removal views; a local insert isn't
/// staged at all (`inserted_rows`).
#[test]
fn a_row_that_needs_no_evaluation_is_not_staged() {
    let staged = staged_by_an_edit(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, size INTEGER)",
        "_coven_",
    );
    assert_eq!(staged, 0);
}

/// A CHECK is judged in a temporary table of its own (§9.3), which alone
/// stages a row of a table with no unique value.
#[test]
fn a_row_with_a_check_is_judged_once_before_and_once_after_an_edit() {
    let schema = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,
        title TEXT NOT NULL CHECK(title<>''), size INTEGER)";
    assert_eq!(staged_by_an_edit(schema, "_coven_part_0_notes"), 4);
    assert_eq!(staged_by_an_edit(schema, "_coven_eval_"), 0);
}

#[test]
fn a_row_with_a_converted_column_is_staged_once_before_and_once_after_an_edit() {
    let staged = staged_by_an_edit(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, size NUMERIC)",
        "_coven_eval_",
    );
    // The write's capture of each row's old values stages them too.
    assert_eq!(staged, 6);
}

/// §19.3: a stored write's timestamp that doesn't decode is damage: the
/// next local write, which reads the latest timestamp, fails with
/// `DamagedDatabase`.
#[test]
fn a_stored_timestamp_that_does_not_decode_is_damaged_database() {
    let store = AppStore::open(notes(), NOTES);
    run(&store, "INSERT INTO notes VALUES('42','Grocery list','')");
    store.on_writer(|writer, _| write_commit::damage_timestamps(writer));
    let result = local_write(&store, |files| {
        files.execute_batch("UPDATE notes SET title='Weekly groceries'")?;
        Ok::<_, DbError>(())
    });
    assert!(matches!(result, Err(DbError::DamagedDatabase)), "{result:?}");
}

/// A local write queues for upload the bytes encoding its records gives, the
/// write's plaintext byte for byte, and keeps each record's kept form, as a
/// received copy of it would be kept (D7.3).
#[test]
fn a_write_keeps_its_records_and_queues_the_bytes_they_encode_to() {
    let store = AppStore::open(notes(), NOTES);
    run(&store, "INSERT INTO notes VALUES('a','first','x'),('b','first','y'),('c','first','z')");
    run(&store, "UPDATE notes SET title='second' WHERE id='b'; DELETE FROM notes WHERE id='c'");
    // A row the SQL changes and puts back has operations and no net change.
    run(&store, "UPDATE notes SET title='third' WHERE id='a'; UPDATE notes SET title='first' WHERE id='a'; UPDATE notes SET body='q' WHERE id='b'");
    let records = queued_records(&store);
    assert_eq!(records.len(), 3);
    let queued: Vec<Vec<u8>> = store
        .on_writer(|writer, _| {
            writer.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| r.get(0))
        })
        .unwrap();
    for (record, queued) in records.iter().zip(&queued) {
        assert_eq!(&coven_format::test_utils::write_plaintext(record).unwrap(), queued);
        for part in &record.parts {
            for row in part.records() {
                let retained: Vec<u8> = store.on_writer(|writer, _| {
                    writer
                        .query_row(
                            "SELECT record FROM _coven_authored_changes WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4",
                            params![
                                merge_fields::encode_write_id(&record.header.position).unwrap(),
                                &row.row().audience,
                                row.row().table,
                                row.row().key
                            ],
                            |r| r.get(0),
                        )
                        .unwrap()
                });
                let expected =
                    KeptForm::new(&store.schema, record.header.schema_version).keep(row).unwrap();
                assert_eq!(retained, expected);
            }
        }
    }
    assert!(records.iter().any(|r| r.parts.iter().any(|p| !p.executions.is_empty())));
}

/// A local write's removals of rows.
mod removal {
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

    fn a_local_child_refuses_its_parents_deletion_atomically(action: &str) {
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

    coven_foundation::test_cases! {
        test;
        a_local_child_refuses_its_parents_deletion_atomically;
        a_local_restrict_child_refuses_its_parents_deletion_atomically("RESTRICT");
        a_local_no_action_child_refuses_its_parents_deletion_atomically("NO ACTION");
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
}
