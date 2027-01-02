//! What a reader that reads in order has fetched ahead of it (§17.7).
use super::*;
use coven_foundation::files::FileLease;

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
