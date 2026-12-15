use crate::test_support::{local_write, AppStore};
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_database_domains::sending::upload::{self, UploadPlaintext};
use coven_format::dismissal::WriteFrame;
use coven_format::write::{WritePart, WriteRecord};
use coven_format::write_stream::{PartDecoder, WriteHeaderFrame};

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
    write("INSERT INTO notes VALUES('c','two')");
    write("UPDATE notes SET title='three'");
    let statements = store.on_writer(|writer, _| writer.profiled_statements());
    let runs = |text: &str| statements.iter().filter(|s| s.sql.contains(text)).count();
    assert_eq!(runs("SELECT write_id,creator FROM _coven_creations"), 0);
    assert_eq!(runs("SELECT (SELECT record FROM _coven_authored_changes"), 0);
    let all = creations();
    assert_eq!(all.len(), 3);
    assert_eq!(all[..2], first[..], "an update leaves the earlier creations");
}

/// The records of the queued writes, oldest first.
fn queued_records(store: &AppStore) -> Vec<WriteRecord> {
    store
        .on_writer(|writer, _| {
            writer.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| {
                r.get::<_, Vec<u8>>(0)
            })
        })
        .unwrap()
        .into_iter()
        .map(|bytes| coven_format::write_stream::decode_plaintext(&bytes).unwrap())
        .collect()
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
        for i in 0..2000 {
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
