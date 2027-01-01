//! What a reader that reads in order has fetched ahead of it (§17.7).
use super::*;
use coven_format::file::FILE_HEADER_LEN;
use coven_foundation::files::FileLease;

const MIB: u64 = 1024 * 1024;

/// A chunk with its authentication tag, as storage has it.
const SEALED: u64 = CHUNK as u64 + 16;

/// Where the plaintext up to `offset`, the end of a chunk, ends in the object.
fn sealed_to(offset: u64) -> u64 {
    FILE_HEADER_LEN as u64 + offset / CHUNK as u64 * SEALED
}

/// A file of `mebibytes` whose bytes are in storage alone, on a device that
/// reaches storage through a relay.
async fn relayed(mebibytes: u64) -> (Fixture, FileRef) {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![69; (mebibytes * MIB) as usize]).await;
    f.storage.set_through_relay(true);
    (f, file)
}

/// Wait until a request reached the end of the plaintext up to `offset`.
async fn fetched_to(f: &Fixture, offset: u64) {
    let mut requests = f.storage.subscribe_requests();
    let reached = async {
        while !f.storage.ranges().await.iter().any(|range| range.end() == sealed_to(offset)) {
            requests.changed().await.unwrap();
        }
    };
    tokio::time::timeout(HANG_GUARD, reached).await.unwrap();
}

#[tokio::test]
async fn sequential_reading_starts_read_ahead_and_streams_the_whole_file() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let bytes = vec![69; CHUNK * 20];
    let file = f.uploaded("ahead", bytes.clone()).await;
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    stream.read_at(0, CHUNK as u64).await.unwrap();
    let mut requests = f.storage.subscribe_requests();
    stream.read_at(CHUNK as u64, CHUNK as u64).await.unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let ranges = f.storage.ranges().await;
            if ranges.iter().any(|range| range.start() == 11 + 2 * (CHUNK as u64 + 16)) {
                break;
            }
            requests.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let mut range = stream.read_range(0, bytes.len() as u64).unwrap();
    let mut offset = 0;
    while let Some(part) = range.next().await.unwrap() {
        assert!(part.len() <= 1024 * 1024);
        assert_eq!(part, bytes[offset..offset + part.len()]);
        offset += part.len();
    }
    assert_eq!(offset, bytes.len());
    f.close().await;
}

/// A song is read to its end through a relay, a mebibyte at a time. The first
/// read in order has the next 16 MiB fetched in one run, and the relay sleeps
/// until the reader has less than 2 MiB ahead. The second run fetches the rest.
/// Each byte is asked for once.
#[tokio::test]
async fn a_song_read_through_a_relay_comes_in_runs_with_rests_between_them() {
    let (f, file) = relayed(20).await;
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    let read = async |at: u64| {
        assert_eq!(stream.read_at(at * MIB, MIB).await.unwrap(), vec![69; MIB as usize]);
    };
    read(0).await;
    read(1).await;
    fetched_to(&f, 18 * MIB).await;
    let run = f.storage.request_count();
    for at in 2..16 {
        read(at).await;
    }
    assert_eq!(f.storage.request_count(), run, "the relay sleeps between the runs");
    read(16).await;
    fetched_to(&f, 20 * MIB).await;
    let runs = f.storage.request_count();
    for at in 17..20 {
        read(at).await;
    }
    assert_eq!(f.storage.request_count(), runs);
    let asked: u64 = f.storage.ranges().await.iter().map(|range| range.end() - range.start()).sum();
    assert_eq!(asked, sealed_to(20 * MIB));
    f.close().await;
}

/// The reader goes elsewhere in the song while a run is under way. The run ends
/// there: a read of what it had yet to fetch asks for its own chunk.
#[tokio::test]
async fn a_read_elsewhere_ends_a_run() {
    let (f, file) = relayed(6).await;
    let stream = f.files.open_file_stream(&file, &FileLease::for_test().await).await.unwrap();
    stream.read_at(0, MIB).await.unwrap();
    // The second read asks twice, and the run waits at the gate after one
    // request.
    let gate = Arc::new(tokio::sync::Semaphore::new(3));
    f.storage.gate_reads(gate.clone()).await;
    stream.read_at(MIB, MIB).await.unwrap();
    let (elsewhere, ()) =
        tokio::join!(stream.read_at(5 * MIB, CHUNK as u64), async { gate.add_permits(1000) });
    elsewhere.unwrap();
    // Reads of one file take turns, so a run that went on would end during
    // these.
    for chunk in (0..32).rev() {
        stream.read_at(4 * MIB + chunk * CHUNK as u64, CHUNK as u64).await.unwrap();
    }
    stream.read_at(3 * MIB + MIB / 2, CHUNK as u64).await.unwrap();
    let start = sealed_to(3 * MIB + MIB / 2);
    let ranges = f.storage.ranges().await;
    let own = ranges.iter().filter(|range| range.start() == start);
    assert_eq!(own.map(|range| range.end() - range.start()).collect::<Vec<_>>(), [SEALED]);
    f.close().await;
}
