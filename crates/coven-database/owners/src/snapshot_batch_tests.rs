use super::*;
use crate::database::input_database::staging::Phase;
use crate::database::Migration;
use crate::test_support::snapshots::{decode, edit_cells, encode, frames, id, SnapshotFrames};
use crate::test_support::{notes, sql, MadeStores, TestStore, NOTES};
use coven_database_base::snapshot_error::StagedDigest;
use coven_format::loss::{Loss, LossCause, LossValues};
use coven_format::snapshot::{SnapshotHeader, SnapshotRecord};
use coven_format::value::Value;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;

const NOTE_COUNT: usize = 60;

/// A store of notes and its snapshot, whose rows fill several runs.
async fn fixture() -> (TestStore, SnapshotFrames) {
    static MADE: MadeStores<1, SnapshotFrames> = MadeStores::new();
    let ([store], snapshot) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let db = store.schema(notes(), NOTES).await.unwrap();
            let body = "a line of a long note ".repeat(150);
            let rows: Vec<_> = (0..NOTE_COUNT).map(|n| format!("('{n:03}','{body}','')")).collect();
            sql(&db, "INSERT INTO notes VALUES('before','an earlier write','')").await.unwrap();
            sql(&db, format!("INSERT INTO notes VALUES{}", rows.join(",")).leak()).await.unwrap();
            let snapshot = frames(&db, Audience::Store).await;
            ([db], snapshot)
        })
        .await;
    assert!(snapshot.concat().len() > 4 * RUN_BYTES);
    (store, snapshot)
}

/// What a staging of a body in one batch comes to.
struct Staged {
    /// The digest that it ended with, and the section and the text of the
    /// loader's refusal; or its failure.
    result: Result<(StagedDigest, Option<(usize, String)>), DbError>,
    /// The digest of what the disk has.
    disk: StagedDigest,
    /// How many records the disk has.
    records: u64,
}

/// Stage `body` on `cores` threads, in one batch.
async fn stage_on(store: &TestStore, body: &SnapshotFrames, cores: usize) -> Staged {
    let db = store
        .builder(notes(), vec![Migration::addition(1, "schema", NOTES)])
        .cores(NonZeroUsize::new(cores).unwrap())
        .open()
        .await
        .unwrap();
    let mut staging = db
        .begin_load()
        .await
        .unwrap()
        .stage_snapshot(id(Audience::Store), body.prefix.clone())
        .await
        .unwrap();
    let result = async {
        staging.stage(body.concat()).await?;
        staging.finish().await?;
        let Phase::Staged { digests, refusal, .. } = &staging.phase else {
            unreachable!("the staging ended")
        };
        Ok((
            digests.records,
            refusal.as_ref().map(|(section, error)| (*section, error.to_string())),
        ))
    }
    .await;
    let staged = Staged {
        result,
        disk: staging.digest().await.unwrap(),
        records: db.staged_snapshot_records().await.unwrap(),
    };
    staging.discard().await.unwrap();
    db.close().await.unwrap();
    staged
}

/// Stage `body` on one thread and on four, which must come to the same.
async fn stage_both(store: &TestStore, body: &SnapshotFrames) -> Staged {
    let one = stage_on(store, body, 1).await;
    let four = stage_on(store, body, 4).await;
    assert_eq!(format!("{:?}", one.result), format!("{:?}", four.result));
    assert_eq!(one.disk, four.disk);
    assert_eq!(one.records, four.records);
    four
}

/// The failure of a staging of the fixture's snapshot after `edit` changed its
/// records and `damage` its frames.
async fn failure(
    edit: impl FnOnce(&mut SnapshotHeader, &mut Vec<SnapshotRecord>),
    damage: impl FnOnce(&mut SnapshotFrames),
) -> DbError {
    let (store, snapshot) = fixture().await;
    let (mut header, mut records) = decode(&snapshot);
    edit(&mut header, &mut records);
    let mut body = encode(header, records);
    damage(&mut body);
    let staged = stage_both(&store, &body).await;
    staged.result.unwrap_err()
}

/// Give the frame `at` a section that no snapshot has, `section`.
fn undecodable(body: &mut SnapshotFrames, at: usize, section: u8) {
    body.frames[at][coven_format::FRAME_PREFIX_LEN] = section;
}

fn is_undecodable(error: &DbError, section: u8) -> bool {
    matches!(
        error,
        DbError::Snapshot(SnapshotError::Format(coven_format::Error::UnknownTag { tag, .. }))
            if *tag == section
    )
}

fn is_unlisted(error: &DbError) -> bool {
    matches!(
        error,
        DbError::Snapshot(SnapshotError::Inconsistent(reason)) if reason.contains("doesn't list")
    )
}

/// The frame of the note `n`'s merge row, counted from the header's.
fn note_frame(body: &SnapshotFrames, n: usize) -> usize {
    let merge = |frame: &Vec<u8>| {
        frame.get(coven_format::FRAME_PREFIX_LEN) == Some(&(section::MERGE as u8))
    };
    1 + body.frames[1..].iter().position(merge).unwrap() + n
}

/// Add a loss of a note that the snapshot doesn't list.
fn lose_an_unlisted_note(_: &mut SnapshotHeader, records: &mut Vec<SnapshotRecord>) {
    let at = records
        .iter()
        .rposition(|record| matches!(record, SnapshotRecord::Merge(_)))
        .expect("the snapshot has notes");
    let SnapshotRecord::Merge(note) = &records[at] else { unreachable!() };
    let mut row = note.state.row().clone();
    row.key = coven_format::key::encode_key(&[Value::Text("gone".into())]).unwrap();
    let body = note.state.cells()["body"].clone();
    let write = body.write;
    let loss = Loss {
        row,
        generation: 1,
        frozen: true,
        values: LossValues::Row([("body".to_owned(), body)].into()),
        cause: LossCause::Excluded { write, version: 1 },
    };
    records.insert(at + 1, SnapshotRecord::Loss(loss));
}

fn note_key(n: usize) -> Vec<u8> {
    coven_format::key::encode_key(&[Value::Text(format!("{n:03}"))]).unwrap()
}

/// Give the note `n` a cell of a column that the schema doesn't have, which the
/// loader refuses.
fn refuse_note(records: &mut [SnapshotRecord], n: usize) {
    let key = note_key(n);
    edit_cells(
        records,
        |row| row.key == key,
        |cells| {
            let body = cells["body"].clone();
            cells.insert("gone".into(), body);
        },
    );
}

/// Of two frames that can't be decoded, the first in the body is the failure,
/// however many runs are between them.
#[tokio::test]
async fn the_first_of_two_undecodable_frames_is_reported() {
    let refused = failure(
        |_, _| {},
        |body| {
            let (first, last) = (note_frame(body, 1), note_frame(body, NOTE_COUNT - 1));
            undecodable(body, first, 0xf0);
            undecodable(body, last, 0xf1);
        },
    )
    .await;
    assert!(is_undecodable(&refused, 0xf0), "{refused:?}");
}

#[tokio::test]
async fn an_unlisted_loss_is_reported_before_a_later_undecodable_frame() {
    let refused = failure(lose_an_unlisted_note, |body| {
        let last = body.frames.len() - 2;
        undecodable(body, last, 0xf0);
    })
    .await;
    assert!(is_unlisted(&refused), "{refused:?}");
}

#[tokio::test]
async fn an_undecodable_frame_is_reported_before_a_later_unlisted_loss() {
    let refused = failure(lose_an_unlisted_note, |body| {
        let first = note_frame(body, 0);
        undecodable(body, first, 0xf0);
    })
    .await;
    assert!(is_undecodable(&refused, 0xf0), "{refused:?}");
}

/// The header of a newer schema is refused before a record is staged.
#[tokio::test]
async fn a_newer_schema_is_reported_before_a_later_undecodable_frame() {
    let (store, snapshot) = fixture().await;
    let (mut header, records) = decode(&snapshot);
    header.schema_version += 1;
    let mut body = encode(header, records);
    let last = note_frame(&body, NOTE_COUNT - 1);
    undecodable(&mut body, last, 0xf0);
    let staged = stage_both(&store, &body).await;
    let refused = staged.result.unwrap_err();
    assert!(matches!(&refused, DbError::Snapshot(SnapshotError::Schema { .. })), "{refused:?}");
    assert_eq!(staged.records, 0);
}

/// A batch that ends with the header, before a record is whole, still refuses
/// a newer schema: a later fault of the body doesn't take its place.
#[tokio::test]
async fn a_newer_schema_is_reported_by_a_batch_with_no_record() {
    let refused =
        failure(|header, _| header.schema_version += 1, |body| body.frames.truncate(1)).await;
    assert!(matches!(&refused, DbError::Snapshot(SnapshotError::Schema { .. })), "{refused:?}");
}

/// The header is checked once the record after it is decoded, so a frame there
/// that can't be is the failure.
#[tokio::test]
async fn an_undecodable_first_record_is_reported_before_a_newer_schema() {
    let refused =
        failure(|header, _| header.schema_version += 1, |body| undecodable(body, 1, 0xf0)).await;
    assert!(is_undecodable(&refused, 0xf0), "{refused:?}");
}

#[tokio::test]
async fn an_undecodable_frame_is_reported_before_an_earlier_record_the_schema_refuses() {
    let refused = failure(
        |_, records| refuse_note(records, 0),
        |body| {
            let last = note_frame(body, NOTE_COUNT - 1);
            undecodable(body, last, 0xf0);
        },
    )
    .await;
    assert!(is_undecodable(&refused, 0xf0), "{refused:?}");
}

#[tokio::test]
async fn invalid_writes_are_reported_before_a_row_that_is_not_listed() {
    let refused = failure(
        |_, records| {
            let listed = records
                .iter()
                .position(|record| matches!(record, SnapshotRecord::Listed(_)))
                .unwrap();
            records.remove(listed);
            // The second write read the first and is stamped before it.
            let mut writes: Vec<_> = records
                .iter_mut()
                .filter_map(|record| match record {
                    SnapshotRecord::Write(write) => Some(write),
                    _ => None,
                })
                .collect();
            let [first, second] = writes.as_mut_slice() else { panic!("two writes landed") };
            std::mem::swap(&mut first.timestamp, &mut second.timestamp);
        },
        |_| {},
    )
    .await;
    assert!(
        matches!(
            &refused,
            DbError::Snapshot(SnapshotError::Format(coven_format::Error::Merge(
                coven_merge::MergeError::CausalTimestamp(_)
            )))
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_row_that_is_not_listed_is_reported() {
    let refused = failure(
        |_, records| {
            let listed = records
                .iter()
                .rposition(|record| matches!(record, SnapshotRecord::Listed(_)))
                .unwrap();
            records.remove(listed);
        },
        |_| {},
    )
    .await;
    assert!(is_unlisted(&refused), "{refused:?}");
}

/// A body that the schema refuses is still decoded to its end, and a later
/// loss isn't checked. Its stagings write the same records and digest them
/// alike on one thread and on several, so they agree on the refusal (§19.1).
#[tokio::test]
async fn a_refused_body_has_one_digest_on_one_thread_and_on_several() {
    let (store, snapshot) = fixture().await;
    let (mut header, mut records) = decode(&snapshot);
    refuse_note(&mut records, NOTE_COUNT / 2);
    lose_an_unlisted_note(&mut header, &mut records);
    let staged = stage_both(&store, &encode(header, records)).await;
    let (digest, refusal) = staged.result.unwrap();
    assert_eq!(digest, staged.disk);
    let (at, reason) = refusal.unwrap();
    assert_eq!(at, section::MERGE);
    assert!(reason.contains("unknown column"), "{reason}");
}

/// The list isn't searched for the row of a record that the schema refuses.
#[tokio::test]
async fn a_record_the_schema_refuses_is_reported_though_its_row_is_not_listed() {
    let (store, snapshot) = fixture().await;
    let (header, mut records) = decode(&snapshot);
    refuse_note(&mut records, NOTE_COUNT / 2);
    let key = note_key(NOTE_COUNT / 2);
    records.retain(|record| !matches!(record, SnapshotRecord::Listed(row) if row.key == key));
    let staged = stage_both(&store, &encode(header, records)).await;
    let (_, refusal) = staged.result.unwrap();
    let (at, reason) = refusal.unwrap();
    assert_eq!(at, section::MERGE);
    assert!(reason.contains("unknown column"), "{reason}");
}

/// The references of one past change come in the order of their foreign keys,
/// which isn't the order of the keys' encodings. What staging wrote and what the
/// disk has are digested alike.
#[tokio::test]
async fn past_changes_are_read_back_in_the_order_they_were_written() {
    use coven_format::snapshot_rows::{PastChange, PastReference, Stop, WrittenReference};
    let (store, snapshot) = fixture().await;
    let (header, mut records) = decode(&snapshot);
    let note = records.iter().find_map(|record| match record {
        SnapshotRecord::Merge(note) => Some(note.state.clone()),
        _ => None,
    });
    let note = note.expect("the snapshot has notes");
    let change = coven_format::write_sources::ChangeId {
        write: note.cells()["body"].write,
        row: note.row().clone(),
    };
    let keys = ["bb", "c"].map(|parent| coven_merge::ForeignKey::new(["body"], parent, ["id"]));
    let encoded =
        keys.each_ref().map(|key| coven_format::merge_fields::encode_foreign_key(key).unwrap());
    assert!(keys[0] < keys[1] && encoded[0] > encoded[1]);
    let at = records.iter().position(|record| record.section() > section::PAST_CHANGE);
    let at = at.unwrap_or(records.len());
    records.splice(
        at..at,
        keys.map(|foreign_key| {
            SnapshotRecord::PastChange(PastChange {
                change: change.clone(),
                reference: Some(PastReference {
                    column: "body".into(),
                    foreign_key,
                    incarnation: 1,
                    written: WrittenReference { value: Value::Integer(1), parent: None },
                }),
                ended: Stop::Pending,
            })
        }),
    );
    let staged = stage_both(&store, &encode(header, records)).await;
    let (digest, refusal) = staged.result.unwrap();
    assert_eq!(refusal, None);
    assert_eq!(digest, staged.disk);
}

/// A disk that fills at the first note is reported before the frame of the
/// `later` note, which can't be decoded, on one thread and on several.
async fn a_full_disk_is_reported_before_a_later_undecodable_frame(cores: usize, later: usize) {
    let (store, mut body) = fixture().await;
    let at = note_frame(&body, later);
    undecodable(&mut body, at, 0xf0);
    let db = store
        .builder(notes(), vec![Migration::addition(1, "schema", NOTES)])
        .cores(NonZeroUsize::new(cores).unwrap())
        .open()
        .await
        .unwrap();
    let mut staging = db
        .begin_load()
        .await
        .unwrap()
        .stage_snapshot(id(Audience::Store), body.prefix.clone())
        .await
        .unwrap();
    // The tables have their first pages, and room for no other.
    db.inspect_connections(|connection| {
        let pages: i64 = connection.query_row("PRAGMA temp.page_count", [], |r| r.get(0)).unwrap();
        if pages > 0 {
            connection.batch(&format!("PRAGMA temp.max_page_count={pages}")).unwrap();
        }
    });
    let refused = staging.stage(body.concat()).await.unwrap_err();
    assert!(refused.is_disk_full(), "{refused:?}");
    staging.discard().await.unwrap();
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_full_disk_is_reported_before_a_later_undecodable_frame;
    a_full_disk_on_one_thread_is_reported_before_a_fault_of_its_run(1, 1);
    a_full_disk_on_one_thread_is_reported_before_a_fault_of_a_later_run(1, NOTE_COUNT - 1);
    a_full_disk_on_four_threads_is_reported_before_a_fault_of_its_run(4, 1);
    a_full_disk_on_four_threads_is_reported_before_a_fault_of_a_later_run(4, NOTE_COUNT - 1);
}

fn four() -> NonZeroUsize {
    NonZeroUsize::new(4).unwrap()
}

/// The results are taken in the order of the items, also when the first item
/// is done last.
#[test]
fn results_are_taken_in_the_order_of_the_items() {
    let (later, done) = mpsc::channel();
    let done = Mutex::new(done);
    let mut taken = Vec::new();
    in_order(
        four(),
        vec![0, 1, 2],
        |item| {
            if item == 0 {
                let done = done.lock().unwrap();
                done.recv().unwrap();
                done.recv().unwrap();
            } else {
                later.send(()).unwrap();
            }
            item
        },
        |item| {
            taken.push(item);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(taken, [0, 1, 2]);
}

/// A panic on one of the threads is the bug that the call returns, after the
/// results before it were taken.
#[test]
fn a_panic_on_a_thread_is_the_calls_bug() {
    let mut taken = Vec::new();
    let result = in_order(
        four(),
        vec![0, 1, 2],
        |item| if item == 1 { panic!("the work of a test") } else { item },
        |item| {
            taken.push(item);
            Ok(())
        },
    );
    assert!(matches!(result, Err(DbError::Bug(_))), "{result:?}");
    assert_eq!(taken, [0]);
}
