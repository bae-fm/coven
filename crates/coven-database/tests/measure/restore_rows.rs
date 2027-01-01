//! What restoring a snapshot of many rows costs in coven's own staging and
//! load, over a body that a generator writes in the snapshot's format.

use coven_database::test_support::snapshots::{id, load_staged, prefix};
use coven_database::test_support::TestStore;
use coven_database::test_utils::{report_cost, stage_plaintext, TestAuthorship};
use coven_database::{Fill, Migration, RowIdentity, SyncedTable};
use coven_format::key::encode_key;
use coven_format::snapshot::{section, SnapshotEncoder, SnapshotHeader, SnapshotRecord, SECTIONS};
use coven_format::snapshot_rows::{AppliedWrite, ListedRow, MergeRow, SyncedColumn};
use coven_format::value::Value;
use coven_foundation::id_source::DeviceId;
use coven_merge::{
    Audience, Cell, ColumnValue, ForeignKey, MergeError, Parent, RowId, RowState, Slot, Timestamp,
    WriteId, WriteOracle,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::Arc;
use std::time::Instant;

const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,artist TEXT NOT NULL,year INTEGER);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,album_id TEXT NOT NULL REFERENCES albums(id) ON DELETE CASCADE,title TEXT NOT NULL,position INTEGER NOT NULL,duration INTEGER,created TEXT NOT NULL);
CREATE INDEX tracks_album ON tracks(album_id,position);
CREATE INDEX tracks_title ON tracks(title);";

/// A listing of the tracks, which three triggers keep.
const LISTING: &str = "
CREATE TABLE listing(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,album TEXT NOT NULL);
CREATE INDEX listing_title ON listing(title,id);
CREATE TRIGGER listing_in AFTER INSERT ON tracks BEGIN
  INSERT INTO listing
    VALUES(new.id,lower(new.title),(SELECT title FROM albums WHERE id=new.album_id));
END;
CREATE TRIGGER listing_changed AFTER UPDATE OF title,album_id ON tracks BEGIN
  UPDATE listing
    SET title=lower(new.title),album=(SELECT title FROM albums WHERE id=new.album_id)
    WHERE id=new.id;
END;
CREATE TRIGGER listing_out AFTER DELETE ON tracks BEGIN DELETE FROM listing WHERE id=old.id; END;";

const LISTED: Fill = Fill {
    name: "listing",
    triggers: &["listing_in", "listing_changed", "listing_out"],
    tables: &["listing"],
    sql: "DELETE FROM listing;
          INSERT INTO listing SELECT t.id,lower(t.title),a.title
          FROM tracks AS t JOIN albums AS a ON a.id=t.album_id",
};

const DEVICE: DeviceId = DeviceId(7);
/// How many rows each write made.
const WRITE_ROWS: u64 = 500;

/// The generated writes, each stamped by its number.
struct Writes;
impl WriteOracle for Writes {
    type Error = coven_format::Error;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, coven_format::Error> {
        Ok(Some(stamp(id.number)))
    }
    fn had_read(&self, _: WriteId, _: WriteId) -> Result<bool, coven_format::Error> {
        Err(MergeError::MissingWrite(WriteId { device: DEVICE, number: 0 }).into())
    }
}

fn stamp(number: u64) -> Timestamp {
    Timestamp::new(1_000_000 + number, 0, DEVICE).unwrap()
}

fn row(table: &str, id: String) -> RowId {
    RowId {
        table: table.into(),
        key: encode_key(&[Value::Text(id)]).unwrap(),
        audience: Audience::Store,
    }
}

fn album(n: u64) -> String {
    format!("a{n:015x}")
}
fn track(n: u64) -> String {
    format!("t{n:015x}")
}
/// A permutation-like spread, so that values are out of the key's order.
fn spread(n: u64) -> u64 {
    (n.wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 20
}

fn merged(row: RowId, write: u64, values: Vec<(&str, ColumnValue<Value>)>) -> SnapshotRecord {
    let write = WriteId { device: DEVICE, number: write };
    SnapshotRecord::Merge(MergeRow {
        state: RowState::from_parts(
            row,
            BTreeMap::from([(1, write)]),
            values
                .into_iter()
                .map(|(name, value)| (name.to_owned(), Cell { write, value }))
                .collect(),
            BTreeMap::new(),
            &Writes,
        )
        .unwrap(),
    })
}

fn plain(value: Value) -> ColumnValue<Value> {
    ColumnValue { value, parents: BTreeMap::new() }
}

/// A generated body, read as its generator writes it, so that the measurement
/// doesn't hold it in memory. `bytes` counts what was read.
struct Body {
    chunks: Receiver<Vec<u8>>,
    current: std::io::Cursor<Vec<u8>>,
    bytes: Arc<AtomicU64>,
}
impl std::io::Read for Body {
    /// Fills `out`, as a restore gives staging one opened chunk at a time.
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let mut filled = 0;
        while filled < out.len() {
            let read = self.current.read(&mut out[filled..])?;
            filled += read;
            if read > 0 {
                continue;
            }
            match self.chunks.recv() {
                Ok(chunk) => self.current = std::io::Cursor::new(chunk),
                Err(_) => break,
            }
        }
        self.bytes.fetch_add(filled as u64, Ordering::Relaxed);
        Ok(filled)
    }
}

fn header(albums: u64, tracks: u64) -> SnapshotHeader {
    let mut counts = [0; SECTIONS];
    let writes = (albums + tracks).div_ceil(WRITE_ROWS);
    counts[section::WRITE] = writes;
    counts[section::COLUMN] = 10;
    counts[section::LISTED] = albums + tracks;
    counts[section::MERGE] = albums + tracks;
    counts[section::CREATION] = albums + tracks;
    SnapshotHeader { id: id(Audience::Store), schema_version: 1, after: 0, through: writes, counts }
}

fn generate(albums: u64, tracks: u64, header: SnapshotHeader, send: impl Fn(Vec<u8>)) {
    let writes = header.counts[section::WRITE];
    let (mut encoder, mut out) = SnapshotEncoder::start(header).unwrap();
    let mut put = |record: SnapshotRecord| {
        out.extend(encoder.record(record).unwrap());
        if out.len() > 1 << 20 {
            send(std::mem::take(&mut out));
        }
    };
    for number in 1..=writes {
        put(SnapshotRecord::Write(AppliedWrite {
            id: WriteId { device: DEVICE, number },
            slot: Slot::new(number).unwrap(),
            timestamp: stamp(number),
            read_through: number - 1,
            schema_version: 1,
        }));
    }
    for (table, columns) in [
        ("albums", &["artist", "id", "title", "year"][..]),
        ("tracks", &["album_id", "created", "duration", "id", "position", "title"]),
    ] {
        for column in columns {
            put(SnapshotRecord::Column(SyncedColumn {
                table: table.into(),
                column: (*column).into(),
            }));
        }
    }
    let rows = (0..albums).map(|n| row("albums", album(n)));
    for RowId { table, key, .. } in rows.chain((0..tracks).map(|n| row("tracks", track(n)))) {
        put(SnapshotRecord::Listed(ListedRow { table, key }));
    }
    // The rows of one write are spread over the keys.
    let writer = |n: u64| spread(n) % writes + 1;
    for n in 0..albums {
        put(merged(
            row("albums", album(n)),
            writer(n),
            vec![
                ("id", plain(Value::Text(album(n)))),
                ("title", plain(Value::Text(format!("Album {:010x}", spread(n))))),
                ("artist", plain(Value::Text(format!("Artist {:05}", spread(n) % 20_000)))),
                ("year", plain(Value::Integer(1950 + (n % 75) as i64))),
            ],
        ));
    }
    for n in 0..tracks {
        let of = spread(n) % albums;
        put(merged(
            row("tracks", track(n)),
            writer(albums + n),
            vec![
                ("id", plain(Value::Text(track(n)))),
                (
                    "album_id",
                    ColumnValue {
                        value: Value::Text(album(of)),
                        parents: BTreeMap::from([(
                            ForeignKey::new(["album_id"], "albums", ["id"]),
                            Parent { row: row("albums", album(of)), generation: 1 },
                        )]),
                    },
                ),
                ("title", plain(Value::Text(format!("Track number {:011x}", spread(n))))),
                ("position", plain(Value::Integer((n % 20) as i64))),
                ("duration", plain(Value::Integer(120_000 + (n % 400_000) as i64))),
                ("created", plain(Value::Text("2026-01-01T00:00:00Z".into()))),
            ],
        ));
    }
    let created = |row: RowId, number| {
        let write = WriteId { device: DEVICE, number };
        SnapshotRecord::Creation(coven_format::authorship::Creation {
            row: row.clone(),
            write,
            creator: coven_format::write_sources::ChangeId { write, row },
        })
    };
    for n in 0..albums {
        put(created(row("albums", album(n)), writer(n)));
    }
    for n in 0..tracks {
        put(created(row("tracks", track(n)), writer(albums + n)));
    }
    out.extend(encoder.finish().unwrap());
    send(out);
}

/// Restore `rows` rows, one album in 20.
pub(crate) async fn restore_rows(rows: u64) {
    let albums = rows / 20;
    restore(albums, rows - albums, SCHEMA, None, &format!("restore_rows/{rows}")).await;
}

/// Restore 100,000 tracks, whose listing three triggers keep, first with the
/// triggers running for each row and then with a fill in their place.
pub(crate) async fn restore_fill() {
    let schema: &'static str = Box::leak(format!("{SCHEMA}{LISTING}").into_boxed_str());
    restore(5_000, 100_000, schema, None, "restore_fill/triggers").await;
    restore(5_000, 100_000, schema, Some(LISTED), "restore_fill/fill").await;
}

/// Restore `albums` and `tracks` into a store of `schema` with `fill`, and
/// report what it costs under `metrics`.
async fn restore(
    albums: u64,
    tracks: u64,
    schema: &'static str,
    fill: Option<Fill>,
    metrics: &str,
) {
    let store = TestStore::new();
    let builder = store.builder(
        ["albums", "tracks"].map(|table| SyncedTable::new(table, RowIdentity::SharedKey)).to_vec(),
        vec![Migration::addition(1, "schema", schema)],
    );
    let database = fill.into_iter().fold(builder, |b, fill| b.fill(fill)).open().await.unwrap();
    let header = header(albums, tracks);
    let (send, chunks) = sync_channel(8);
    let generated = header.clone();
    let generator = std::thread::spawn(move || {
        generate(albums, tracks, generated, |chunk| send.send(chunk).unwrap());
    });
    let bytes = Arc::new(AtomicU64::new(0));
    let body = Body { chunks, current: std::io::Cursor::new(Vec::new()), bytes: bytes.clone() };
    let started = Instant::now();
    let staged = stage_plaintext(
        &database.begin_load().await.unwrap(),
        header.id.clone(),
        prefix(&header),
        body,
    )
    .await
    .unwrap();
    let staging = started.elapsed();
    let started = Instant::now();
    load_staged(&database, header.id, header.through, staged, Arc::new(TestAuthorship))
        .await
        .unwrap();
    let load = started.elapsed();
    generator.join().unwrap();
    let shown: i64 = database
        .read(|sql| {
            Ok::<_, coven_database::DbError>(sql.query_row(
                "SELECT count(*) FROM tracks",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    let stored: i64 = database.inspect_writer(|db, _| {
        db.query_row(
            "SELECT page_count*page_size FROM pragma_page_count,pragma_page_size",
            [],
            |r| r.get(0),
        )
        .unwrap()
    });
    assert_eq!(shown as u64, tracks);
    let report = |metric: &str, value: f64, unit: &str| {
        report_cost(&format!("{metrics}/{metric}"), value, unit)
    };
    report("staging_ms", staging.as_secs_f64() * 1e3, "ms");
    report("load_ms", load.as_secs_f64() * 1e3, "ms");
    report("body_kb", (bytes.load(Ordering::Relaxed) / 1024) as f64, "count");
    report("store_kb", (stored / 1024) as f64, "count");
    database.close().await.unwrap();
}
