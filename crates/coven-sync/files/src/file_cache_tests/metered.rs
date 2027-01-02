//! A pin on a metered network: the network holds its download, as the stored
//! setting says, and a read goes on.

use super::*;

/// How many requests the provider has seen.
fn requests(f: &Fixture) -> usize {
    f.storage.request_trace().len()
}

/// The pin of `file` waits in the queue, and no try of it failed.
async fn assert_held(f: &Fixture, file: &FileRef) {
    let (download, record) = f.download(&asked(file)).await.expect("the app asks for the pin");
    assert_eq!((download.state, record), (coven_database::DownloadState::Queued, None));
}

/// Ben's phone is on cellular, and his app moves files only on unmetered
/// networks. Pinning a song asks storage for nothing, lists no download and
/// records nothing, and playing the song still streams it. Once the phone
/// joins Wi-Fi the pin downloads it (§17.8, §17.9).
#[tokio::test]
async fn a_metered_network_holds_a_pins_download_but_not_a_read() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK * 3]).await;
    f.files.stop_background_for_counts().await;
    f.set_unmetered_only(true).await;
    f.network.set_metered(true);
    let before = requests(&f);
    f.ask_pin(&file).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert_eq!(requests(&f), before, "a held pin asks storage for nothing");
    assert_held(&f, &file).await;
    assert!(downloading(&f).await.is_empty());
    assert!(file_records(&f).await.is_empty());
    assert_eq!(f.files.read_file(&file, &lease().await).await.unwrap(), vec![5; CHUNK * 3]);
    f.network.join(false);
    f.pin(&file).await.unwrap();
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(true)]);
    f.close().await;
}

/// A pin's download under way stops once the network turns metered, and goes
/// on once the setting goes off (§17.8).
#[tokio::test]
async fn a_pins_download_stops_on_a_metered_network() {
    let f = Fixture::new(Provenance::AppProvided).await;
    // Twenty chunks take two requests of up to 1 MiB.
    let bytes = (0..CHUNK * 20).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let file = f.uploaded("album", bytes.clone()).await;
    f.files.stop_background_for_counts().await;
    f.set_unmetered_only(true).await;
    f.ask_pin(&file).await.unwrap();
    f.stopped_at(&file, 1, async { f.network.set_metered(true) }).await;
    assert_held(&f, &file).await;
    let stopped = requests(&f);
    f.files.inner.run_downloads().await.unwrap();
    assert_eq!(requests(&f), stopped);
    f.set_unmetered_only(false).await;
    f.pin(&file).await.unwrap();
    assert_eq!(f.files.read_file(&file, &lease().await).await.unwrap(), bytes);
    f.close().await;
}

/// The setting persists: a pin in the queue as the store reopens on a metered
/// network waits (§17.8).
#[tokio::test]
async fn a_pin_after_reopening_holds_as_the_stored_setting_says() {
    let mut f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![6; CHUNK]).await;
    f.set_unmetered_only(true).await;
    f.network.set_metered(true);
    f.ask_pin(&file).await.unwrap();
    let before = requests(&f);
    f.reopen().await;
    f.files.stop_background_for_counts().await;
    f.files.inner.run_downloads().await.unwrap();
    assert_eq!(requests(&f), before);
    f.network.set_metered(false);
    f.pin(&file).await.unwrap();
    f.close().await;
}
