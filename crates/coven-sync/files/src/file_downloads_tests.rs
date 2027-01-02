//! The download worker (§17.8): when it runs what the app asked for, what
//! stops a run, and what a failure leaves.

use super::*;
use crate::files::file_downloads::next_download;
use crate::files::file_error::{DownloadError, FileFault};
use crate::DownloadEnded;
use coven_database::{
    DbError, Download, DownloadId, DownloadKind, DownloadState, DownloadWork, RetrySubject,
};
use coven_foundation::clock::{within, Clock, FixedClock};
use coven_foundation::files::FileError;
use coven_foundation::id_source::FileId;
use coven_storage::test_utils::{Faults, MemoryRequest};
use coven_storage::{CloudProvider, StorageFailure};
use coven_sync_base::{
    FileMissingReason, LocalFailure, PendingReason, PendingRecord, PendingSubject, Retry,
};

/// The size of a request to storage, which a download moves in steps of.
const REQUEST: usize = 1024 * 1024;

/// The bytes of a file that takes two requests.
fn two_requests() -> Vec<u8> {
    (0..CHUNK * 20).map(|i| (i % 251) as u8).collect()
}

fn waiting(wait: &str) -> (String, Option<String>) {
    ("waiting".to_owned(), Some(wait.to_owned()))
}

async fn pinned(f: &Fixture, file: &FileRef) -> bool {
    f.database.files_pinned(vec![file.id()]).await.unwrap() == [Some(true)]
}

/// Ask to pin `files` as one download, named `name`.
async fn ask_group(f: &Fixture, name: &'static str, files: &[&FileRef]) {
    let work = DownloadWork::Pin(files.iter().map(|file| file.id()).collect());
    f.database.write(move |sql| sql.ask_download(name, &work)).await.unwrap();
}

/// Storage answers its next request with 503.
fn server_error() -> Faults {
    Faults { fail_next: 1, failure: StorageFailure::Network, response: Some(503), ..Faults::none() }
}

/// Wait until the download worker has nothing to run now.
async fn parked(f: &Fixture) {
    within(f.files.downloads_parked_from_now()).await.unwrap();
}

/// Ana's phone loses its network in the middle of a file. The download stops
/// at once and records nothing, and goes on from its bytes when the network
/// returns (§6.7).
#[tokio::test]
async fn a_dropped_connection_waits_and_goes_on_from_its_bytes() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("album", two_requests()).await;
    let mut ends = f.files.subscribe_download_ends().unwrap();
    let (observed, held) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    f.storage.hold_body_at(f.path(&file), REQUEST as u64 + 1, observed, resumed).await;
    f.ask_pin(&file).await.unwrap();
    within(held).await.unwrap().unwrap();
    f.network.lose();
    parked(&f).await;
    let (download, record) = f.download(&asked(&file)).await.unwrap();
    assert_eq!((download.state, record), (DownloadState::Queued, None), "nothing failed");
    let before = f.storage.request_trace().len();
    f.network.join(false);
    assert_eq!(within(ends.next()).await.unwrap().unwrap().end, DownloadEnded::Finished);
    let path = f.path(&file);
    let again: Vec<_> = f.storage.request_trace()[before..]
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Read(read, _) if *read == path))
        .cloned()
        .collect();
    assert_eq!(again.len(), 1, "only the rest is fetched: {again:?}");
    assert!(pinned(&f, &file).await);
    f.close().await;
}

/// Storage gives no answer though the device is online: the download is tried
/// again once its wait on the shared schedule is over, and not before.
#[tokio::test]
async fn a_request_with_no_answer_is_tried_again_on_the_schedule() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    let mut ends = f.files.subscribe_download_ends().unwrap();
    f.storage.set_online(false);
    f.ask_pin(&file).await.unwrap();
    parked(&f).await;
    assert_eq!(f.download_phases().await, [waiting("retrying")]);
    let (download, record) = f.download(&asked(&file)).await.unwrap();
    let record = record.unwrap();
    assert!(record.reason.offline(), "{record:?}");
    assert_eq!(record.retry(), Retry::Automatic);
    let wait = download.retry.unwrap();
    assert_eq!(wait.failures, 1);
    f.storage.set_online(true);
    let before = f.storage.request_count();
    parked(&f).await;
    assert_eq!(f.storage.request_count(), before, "no try comes before its time");
    clock.advance(wait.not_before.duration_since(clock.now()).unwrap());
    assert_eq!(within(ends.next()).await.unwrap().unwrap().end, DownloadEnded::Finished);
    assert!(f.database.retry_waits().await.unwrap().is_empty());
    f.close().await;
}

/// While the platform says that there is no usable network, a download makes
/// no try, and neither the worker nor its schedule asks storage for anything.
#[tokio::test]
async fn no_download_is_tried_while_the_device_is_offline() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.network.lose();
    let before = f.storage.request_count();
    f.ask_pin(&file).await.unwrap();
    parked(&f).await;
    assert_eq!(f.storage.request_count(), before);
    let (download, record) = f.download(&asked(&file)).await.unwrap();
    assert_eq!((download.state, record), (DownloadState::Queued, None));
    f.close().await;
}

/// The computer that keeps the store is on the phone's own network, whose
/// router lost its line: a network the platform calls unusable holds nothing
/// back, and only being on no network does (§6.7).
#[tokio::test]
async fn a_keeping_computer_is_reached_over_a_network_without_internet() {
    let f = Fixture::with_provider(
        Provenance::AppProvided,
        still_clock(),
        CHUNK as u64,
        CloudProvider::OwnComputer,
    )
    .await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.network.lose();
    f.ask_pin(&file).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(!pinned(&f, &file).await);
    f.network.join_without_internet();
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &file).await);
    f.close().await;
}

/// A download asked for before sync starts waits, and runs once it starts
/// (§17.8).
#[tokio::test]
async fn a_download_waits_for_sync_to_start() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.inner.waits.sync_stopped().await.unwrap();
    let before = f.storage.request_count();
    f.ask_pin(&file).await.unwrap();
    parked(&f).await;
    assert_eq!(f.storage.request_count(), before);
    let (download, record) = f.download(&asked(&file)).await.unwrap();
    assert_eq!((download.state, record), (DownloadState::Queued, None));
    let mut ends = f.files.subscribe_download_ends().unwrap();
    f.files.inner.waits.sync_started().await.unwrap();
    assert_eq!(within(ends.next()).await.unwrap().unwrap().end, DownloadEnded::Finished);
    f.close().await;
}

/// Downloads that the app paused stay paused after a reopen, though sync
/// starts, and resuming them runs them.
#[tokio::test]
async fn paused_downloads_stay_paused_after_a_reopen() {
    let mut f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.set_downloads_paused(true).await;
    f.ask_pin(&file).await.unwrap();
    f.reopen().await;
    let before = f.storage.request_count();
    parked(&f).await;
    assert_eq!(f.storage.request_count(), before);
    let (download, _) = f.download(&asked(&file)).await.unwrap();
    assert_eq!(download.state, DownloadState::Queued);
    let mut ends = f.files.subscribe_download_ends().unwrap();
    f.set_downloads_paused(false).await;
    assert_eq!(within(ends.next()).await.unwrap().unwrap().end, DownloadEnded::Finished);
    f.close().await;
}

/// A group pins as a whole: with one file's bytes whole here and the other's
/// still on their way, neither is pinned.
#[tokio::test]
async fn a_group_pins_as_a_whole() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", two_requests()).await;
    f.files.stop_background_for_counts().await;
    f.files.set_transfer_limits(crate::TransferLimits {
        uploads: std::num::NonZeroUsize::MIN,
        downloads: std::num::NonZeroUsize::MIN,
    });
    ask_group(&f, "album", &[&first, &second]).await;
    let stop = async {
        assert!(!pinned(&f, &first).await && !pinned(&f, &second).await);
        f.set_downloads_paused(true).await;
    };
    f.stopped_at(&second, REQUEST as u64 + 1, stop).await;
    assert!(!pinned(&f, &first).await, "a stopped group pins nothing");
    f.set_downloads_paused(false).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &first).await && pinned(&f, &second).await);
    assert!(f.download("album").await.is_none());
    f.close().await;
}

/// Storage answers 503 once: the download waits, lets the one behind it go
/// on, and never fails.
#[tokio::test]
async fn a_server_error_waits_and_lets_the_next_download_go_on() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.storage.set_faults(server_error()).await;
    ask_group(&f, "first", &[&first]).await;
    ask_group(&f, "second", &[&second]).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &second).await);
    let (download, _) = f.download("first").await.unwrap();
    assert_eq!(download.state, DownloadState::Retrying);
    clock.advance(download.retry.unwrap().not_before.duration_since(clock.now()).unwrap());
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &first).await);
    f.close().await;
}

/// The app asks again for a download whose second try runs: the run goes on,
/// with its bytes, and the download stays the one it was. A record of a move
/// that runs again keeps its copies, which a new move would lose.
async fn a_running_second_try_is_left_alone(kind: DownloadKind) {
    let f = Fixture::new(Provenance::UserProvided).await;
    let file = stored(&f, "song", &two_requests()).await;
    f.files.stop_background_for_counts().await;
    let folder = tempfile::tempdir().unwrap();
    let paths = [(file.id(), "track"), (file.id(), "another")];
    let ask = async |asked_again: bool| match kind {
        DownloadKind::Pin => ask_group(&f, "album", &[&file]).await,
        DownloadKind::Move => {
            f.ask_move("album", folder.path(), &paths[usize::from(asked_again)..][..1])
                .await
                .unwrap();
        }
    };
    ask(false).await;
    f.storage.set_faults(server_error()).await;
    f.files.inner.run_downloads().await.unwrap();
    let (first, _) = f.download("album").await.unwrap();
    assert_eq!(first.state, DownloadState::Retrying);
    f.files.inner.waits.end_wait(RetrySubject::Download(first.id)).await.unwrap();
    let meanwhile = async {
        ask(true).await;
        let (running, _) = f.download("album").await.unwrap();
        assert_eq!((running.id, &running.work), (first.id, &first.work));
        assert_eq!(f.download_phases().await, [("downloading".to_owned(), None)]);
        f.set_downloads_paused(true).await;
    };
    f.stopped_at(&file, REQUEST as u64 + 1, meanwhile).await;
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_running_second_try_is_left_alone;
    a_running_second_try_of_a_pin_is_left_alone(DownloadKind::Pin);
    a_running_second_try_of_a_move_is_left_alone(DownloadKind::Move);
}

/// A download's wait ends while the app's pause holds it: the worker has seen
/// it, and waits for the app and not for the wait again.
#[tokio::test]
async fn an_ended_wait_of_a_paused_download_wakes_no_worker() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.storage.set_faults(server_error()).await;
    ask_group(&f, "album", &[&file]).await;
    f.files.inner.run_downloads().await.unwrap();
    f.set_downloads_paused(true).await;
    let (download, _) = f.download("album").await.unwrap();
    clock.advance(download.retry.unwrap().not_before.duration_since(clock.now()).unwrap());
    f.files.inner.run_downloads().await.unwrap();
    assert!(f.files.inner.next_download_retry().is_none());
    f.set_downloads_paused(false).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &file).await);
    f.close().await;
}

/// A download whose wait is over stays behind one that got no answer: only the
/// first one's wait wakes the worker.
#[tokio::test]
async fn an_ended_wait_behind_an_unanswered_download_wakes_no_worker() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "first", &[&first]).await;
    ask_group(&f, "second", &[&second]).await;
    // Each fails with an answer, and then the first gets none.
    f.storage.set_faults(Faults { fail_next: 2, ..server_error() }).await;
    f.files.inner.run_downloads().await.unwrap();
    let wait = f.download("second").await.unwrap().0.retry.unwrap();
    f.storage.set_online(false);
    let id = f.download("first").await.unwrap().0.id;
    f.files.inner.waits.end_wait(RetrySubject::Download(id)).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    clock.advance(wait.not_before.duration_since(clock.now()).unwrap());
    f.files.inner.run_downloads().await.unwrap();
    let wake = f.files.inner.next_download_retry().unwrap();
    assert!(
        futures_util::FutureExt::now_or_never(wake).is_none(),
        "the first download still waits"
    );
    f.close().await;
}

/// A provider's cooldown is shorter than one download's own wait: the worker
/// wakes as the cooldown ends, for the others.
#[tokio::test]
async fn the_end_of_a_cooldown_wakes_the_worker_before_a_longer_wait() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let missing = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    let problem = StorageFailure::Original(coven_foundation::files::OriginalProblem::Missing);
    let read_failures = [(f.path(&missing), problem)].into();
    f.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    ask_group(&f, "first", &[&missing]).await;
    f.files.inner.run_downloads().await.unwrap();
    let cooldown = Duration::from_secs(5);
    coven_storage::Cooldown::record(f.files.inner.waits.as_ref(), cooldown).await.unwrap();
    ask_group(&f, "second", &[&second]).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(!pinned(&f, &second).await);
    let wake = f.files.inner.next_download_retry().unwrap();
    clock.advance(cooldown);
    within(wake).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &second).await);
    f.close().await;
}

/// No answer came for the first download: the one behind it, which would meet
/// the same, is not tried.
#[tokio::test]
async fn a_download_with_no_answer_holds_the_ones_behind_it() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.storage.set_online(false);
    ask_group(&f, "first", &[&first]).await;
    ask_group(&f, "second", &[&second]).await;
    f.files.inner.run_downloads().await.unwrap();
    assert_eq!(f.download_phases().await, [waiting("retrying"), waiting("queued")]);
    f.close().await;
}

/// The app reads which of its downloads runs by its name, and none once it
/// stopped (§4).
#[tokio::test]
async fn the_download_that_runs_is_named_while_it_runs() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "first", &[&first]).await;
    ask_group(&f, "second", &[&second]).await;
    let meanwhile = async {
        assert_eq!(running(&f).await, ["second"]);
        f.set_downloads_paused(true).await;
    };
    f.stopped_at(&second, 1, meanwhile).await;
    assert!(running(&f).await.is_empty());
    f.close().await;
}

/// A run that fails ends in the commit that records what it left: from then on
/// each read has the download as the run left it, though its end is not told
/// yet (§4).
async fn a_failed_run_ends_with_its_record(error: FileReadError, phase: &str) {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "album", &[&file]).await;
    let _telling = failed_while_it_runs(&f, "album", error).await;
    assert!(running(&f).await.is_empty());
    let [(shown, _)] = f.download_phases().await.try_into().unwrap();
    assert_eq!(shown, phase);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_failed_run_ends_with_its_record;
    a_run_that_waits_for_its_next_try_ends_with_its_record(
        StorageFailure::Network.with_source("no answer").into(), "waiting");
    a_run_that_met_an_unreadable_original_ends_with_its_record(
        FileReadError::OriginalUnavailable {
            id: "song".to_owned(),
            device: coven_foundation::id_source::DeviceId(7),
            problem: coven_foundation::files::OriginalProblem::Missing,
        },
        "original_unavailable");
    a_run_that_trying_again_cannot_help_ends_with_its_record(FileReadError::NoStorage, "failed");
}

/// Run the download `name` and fail the run with `error`, and give the run's
/// guard, as the worker has it until it told the download's end.
async fn failed_while_it_runs(f: &Fixture, name: &str, error: FileReadError) -> impl Drop {
    let (download, _) = f.download(name).await.unwrap();
    let inner = &f.files.inner;
    let run = inner.database.running_download(download.id).unwrap();
    assert_eq!(running(f).await, [name]);
    let reports = inner.waits.network_reported();
    inner.download_failed(&download, FileFault::of(None, error), reports).await.unwrap();
    run
}

/// The names that `coven_running_download` lists.
async fn running(f: &Fixture) -> Vec<String> {
    f.database
        .read(|sql| {
            Ok::<_, coven_database::DbError>(sql.query(
                "SELECT name FROM coven_running_download",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

/// The computer that keeps the store can't read a file's original: its
/// download waits with that file, a minute after the first failure, and the
/// one behind it goes on (§20.3).
#[tokio::test]
async fn an_unreadable_original_waits_and_lets_the_next_download_go_on() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    let missing = StorageFailure::Original(coven_foundation::files::OriginalProblem::Missing);
    let read_failures = [(f.path(&first), missing)].into();
    f.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    ask_group(&f, "first", &[&first]).await;
    ask_group(&f, "second", &[&second]).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &second).await);
    let (download, record) = f.download("first").await.unwrap();
    assert_eq!(download.state, DownloadState::OriginalUnavailable);
    assert!(record.unwrap().reason.original_unavailable());
    let at = download.retry.unwrap().not_before.duration_since(clock.now()).unwrap();
    assert_eq!(at, Duration::from_secs(60));
    let failed_on: FileId = f
        .database
        .read(|sql| {
            Ok::<_, coven_database::DbError>(sql.query_row(
                "SELECT file FROM coven_download_phases WHERE name='first'",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(failed_on, first.id());
    f.storage.set_faults(Faults::none()).await;
    clock.advance(at);
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &first).await);
    f.close().await;
}

/// A store whose computer can't read the original of the download "first",
/// with the worker stopped, so each test runs the tries itself.
struct Unplugged {
    f: Fixture,
    clock: Arc<FixedClock>,
    first: FileRef,
}

impl Unplugged {
    const MISSING: StorageFailure =
        StorageFailure::Original(coven_foundation::files::OriginalProblem::Missing);

    async fn new() -> Self {
        let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(100)));
        let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
        let first = f.uploaded("first", vec![5; CHUNK]).await;
        f.files.stop_background_for_counts().await;
        ask_group(&f, "first", &[&first]).await;
        Self { f, clock, first }
    }

    async fn failing(&self, failure: StorageFailure) {
        let read_failures = [(self.f.path(&self.first), failure)].into();
        self.f.storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    }

    async fn first(&self) -> (Download, Option<PendingRecord>) {
        self.f.download("first").await.unwrap()
    }

    /// Try the download, which `failure` stops, and return the seconds until
    /// its next try, once they have passed.
    async fn fails_with(&self, failure: StorageFailure) -> u64 {
        self.failing(failure).await;
        self.f.files.inner.run_downloads().await.unwrap();
        let retry = self.first().await.0.retry.unwrap();
        let wait = retry.not_before.duration_since(self.clock.now()).unwrap();
        self.clock.advance(wait);
        wait.as_secs()
    }
}

/// The computer's drive is unplugged, and then the computer goes to sleep. A try
/// of the download that waits for the original gets no answer, which says
/// nothing of the original: the download keeps the file and what was wrong with
/// it, and lets the ones behind it go on.
#[tokio::test]
async fn a_try_with_no_answer_leaves_a_download_waiting_for_its_original() {
    let store = Unplugged::new().await;
    let f = &store.f;
    store.fails_with(Unplugged::MISSING).await;
    let (_, missing) = store.first().await;
    store.failing(StorageFailure::Network).await;
    let second = f.uploaded("second", vec![6; CHUNK]).await;
    ask_group(f, "second", &[&second]).await;
    f.files.inner.run_downloads().await.unwrap();

    let (download, record) = store.first().await;
    assert_eq!((download.state, record), (DownloadState::OriginalUnavailable, missing));
    assert!(pinned(f, &second).await);
    store.f.close().await;
}

/// The waits for an original and those after a try with no answer count their
/// own failures: each begins at its first wait when the other kind ends.
#[tokio::test]
async fn each_kind_of_wait_counts_its_own_failures() {
    let store = Unplugged::new().await;
    let mut waits = Vec::new();
    for failure in [
        Unplugged::MISSING,
        Unplugged::MISSING,
        StorageFailure::Network,
        StorageFailure::Network,
        StorageFailure::Network,
        Unplugged::MISSING,
        Unplugged::MISSING,
    ] {
        waits.push(store.fails_with(failure).await);
    }
    assert_eq!(waits, [60, 120, 1, 2, 4, 60, 120]);
    store.f.close().await;
}

/// The app retries a download that waits for an original while a try of it
/// runs, and that try then gets no answer. The retry ended the wait for the
/// original, so the download waits for an answer.
#[tokio::test]
async fn a_retry_during_a_try_ends_the_wait_for_an_original() {
    let store = Unplugged::new().await;
    store.fails_with(Unplugged::MISSING).await;
    let (waiting, _) = store.first().await;
    store.f.database.write(|sql| sql.retry_download("first")).await.unwrap();
    let fault = FileFault::of(
        Some(store.first.id()),
        FileReadError::Storage(StorageFailure::Network.into()),
    );
    let reports = store.f.files.inner.waits.network_reported();
    store.f.files.inner.download_failed(&waiting, fault, reports).await.unwrap();

    let (download, record) = store.first().await;
    assert_eq!(download.state, DownloadState::Retrying);
    assert!(record.unwrap().reason.offline());
    store.f.close().await;
}

/// A file that isn't in the cloud is asked for and queues as any other, and its
/// run fails: storage has no bytes of it.
async fn a_file_not_in_the_cloud_fails_its_download(kind: DownloadKind) {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let file = f.original("song", b"on this device only").await;
    let folder = tempfile::tempdir().unwrap();
    match kind {
        DownloadKind::Pin => ask_group(&f, "album", &[&file]).await,
        DownloadKind::Move => {
            f.ask_move("album", folder.path(), &[(file.id(), "track")]).await.unwrap();
        }
    }
    let (queued, _) = f.download("album").await.unwrap();
    assert_eq!(queued.state, DownloadState::Queued);
    f.files.inner.run_downloads().await.unwrap();
    let (failed, record) = f.download("album").await.unwrap();
    assert_eq!(failed.state, DownloadState::Failed);
    let reason = record.unwrap().reason;
    assert_eq!(reason, PendingReason::FileUnavailable(FileMissingReason::NotStored));
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_file_not_in_the_cloud_fails_its_download;
    a_file_not_in_the_cloud_fails_its_pin(DownloadKind::Pin);
    a_file_not_in_the_cloud_fails_its_move(DownloadKind::Move);
}

/// The disk has no room for a download's bytes: the download fails, its end is
/// told, and no schedule tries it again until the app does.
#[tokio::test]
async fn a_full_disk_fails_a_download() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "album", &[&file]).await;
    let mut ends = f.files.subscribe_download_ends().unwrap();
    let (download, _) = f.download("album").await.unwrap();
    let full = DownloadError::from(FileError::Io {
        operation: "write cache",
        path: "cache".into(),
        source: Box::new(std::io::Error::from(std::io::ErrorKind::StorageFull)),
    });
    let reports = f.files.inner.waits.network_reported();
    let fault = FileFault::of(Some(file.id()), full);
    f.files.inner.download_failed(&download, fault, reports).await.unwrap();
    let end = within(ends.next()).await.unwrap().unwrap();
    let DownloadEnded::Failed(record) = end.end else { panic!("the download failed") };
    assert_eq!(record.reason, PendingReason::Failed(LocalFailure::DiskFull));
    let (failed, kept) = f.download("album").await.unwrap();
    assert_eq!((failed.state, failed.retry, kept), (DownloadState::Failed, None, Some(record)));
    assert!(f.files.inner.next_download_retry().is_none());
    let before = f.storage.request_count();
    f.files.inner.run_downloads().await.unwrap();
    assert_eq!(f.storage.request_count(), before);
    let files = f.files.clone();
    assert!(f.database.write(move |sql| files.retry_download(&sql, "album")).await.unwrap());
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &file).await);
    f.close().await;
}

/// With no storage set up, each download fails, whether or not sync started,
/// and its end is told; once storage is connected, a retry finishes it.
#[tokio::test]
async fn a_download_with_no_storage_set_up_fails_until_retried() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("song", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    f.files.inner.waits.sync_stopped().await.unwrap();
    let mut ends = f.files.subscribe_download_ends().unwrap();
    ask_group(&f, "album", &[&file]).await;
    f.files.inner.run_downloads().await.unwrap();
    let end = within(ends.next()).await.unwrap().unwrap();
    assert_eq!(end.name, "album");
    assert!(matches!(
        end.end,
        DownloadEnded::Failed(PendingRecord { reason: PendingReason::NoStorage, .. })
    ));
    assert_eq!(f.download_phases().await, [("failed".to_owned(), None)]);
    f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    f.files.inner.waits.sync_started().await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(!pinned(&f, &file).await, "only the app's retry tries a failed download again");
    let files = f.files.clone();
    f.database.write(move |sql| files.retry_failed_downloads(&sql)).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(pinned(&f, &file).await);
    f.close().await;
}

/// A person's own file of `bytes`, once it is stored.
async fn stored(f: &Fixture, id: &str, bytes: &[u8]) -> FileRef {
    let file = f.original(id, bytes).await;
    f.drain().await;
    f.database.file_ref(file.id()).await.unwrap()
}

/// Each download as `Fixture::download_queue` gives it.
fn queue(rows: &[(&str, &str, &str)]) -> Vec<(String, String, String)> {
    rows.iter()
        .map(|(name, kind, state)| (name.to_string(), kind.to_string(), state.to_string()))
        .collect()
}

/// The bytes of partial downloads that the store keeps for pins.
async fn partial_bytes(f: &Fixture) -> i64 {
    f.database
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row(
                "SELECT sum(pinning) FROM coven_cache_bytes",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

/// A stopped pin that is asked to move to this device becomes the move at its
/// place, and the bytes it downloaded go.
#[tokio::test]
async fn a_pin_asked_to_move_becomes_the_move_in_its_place() {
    let f = Fixture::new(Provenance::UserProvided).await;
    let file = stored(&f, "first", &two_requests()).await;
    let behind = stored(&f, "second", &[5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "album", &[&file]).await;
    ask_group(&f, "next", &[&behind]).await;
    f.stopped_at(&file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    assert_ne!(partial_bytes(&f).await, 0, "the stopped pin keeps its bytes");
    let folder = tempfile::tempdir().unwrap();
    f.ask_move("album", folder.path(), &[(file.id(), "track")]).await.unwrap();
    assert_eq!(
        f.download_queue().await,
        queue(&[("album", "move", "queued"), ("next", "pin", "queued")])
    );
    assert_eq!(partial_bytes(&f).await, 0);
    f.close().await;
}

/// A move that is queued and is asked to pin stays as it is, and one that
/// failed becomes a queued pin at its place.
#[tokio::test]
async fn only_a_failed_move_becomes_a_pin() {
    let f = Fixture::new(Provenance::UserProvided).await;
    let file = stored(&f, "first", &[5; CHUNK]).await;
    let behind = stored(&f, "second", &[6; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    let folder = tempfile::tempdir().unwrap();
    std::fs::write(folder.path().join("track"), b"there").unwrap();
    f.ask_move("album", folder.path(), &[(file.id(), "track")]).await.unwrap();
    ask_group(&f, "album", &[&file]).await;
    assert_eq!(f.download_queue().await, queue(&[("album", "move", "queued")]));
    f.files.inner.run_downloads().await.unwrap();
    f.set_downloads_paused(true).await;
    ask_group(&f, "next", &[&behind]).await;
    ask_group(&f, "album", &[&file]).await;
    assert_eq!(
        f.download_queue().await,
        queue(&[("album", "pin", "queued"), ("next", "pin", "queued")])
    );
    f.close().await;
}

/// A download that the app asks for as the other kind keeps its row among the
/// transfers of the kind it was, unfinished.
#[tokio::test]
async fn a_pin_asked_to_move_stays_unfinished_among_the_pins() {
    let f = Fixture::new(Provenance::UserProvided).await;
    let file = stored(&f, "first", &[5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    ask_group(&f, "album", &[&file]).await;
    let folder = tempfile::tempdir().unwrap();
    f.ask_move("album", folder.path(), &[(file.id(), "track")]).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(f.download_queue().await.is_empty());
    assert_eq!(pins(&f).await, [("album".to_owned(), false)]);
    f.close().await;
}

/// A download that failed is asked for again before its run has told its end:
/// it is queued anew, in a row of transfers that begins anew, and doesn't count
/// as running.
#[tokio::test]
async fn a_failed_download_is_asked_again_before_its_end_is_told() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let (kept, lost) =
        (f.uploaded("kept", vec![5; CHUNK]).await, f.uploaded("lost", vec![6; CHUNK]).await);
    f.files.stop_background_for_counts().await;
    ask_group(&f, "one", &[&kept]).await;
    ask_group(&f, "two", &[&lost]).await;
    assert!(f.database.write(|sql| sql.cancel_download("one")).await.unwrap());
    assert_eq!(pins(&f).await, [("one".to_owned(), false), ("two".to_owned(), false)]);
    let _telling = failed_while_it_runs(&f, "two", FileReadError::NoStorage).await;
    ask_group(&f, "two", &[&lost]).await;
    assert_eq!(f.download_queue().await, queue(&[("two", "pin", "queued")]));
    assert_eq!(pins(&f).await, [("two".to_owned(), false)]);
    f.close().await;
}

/// The transfers asked for since pins were last idle outlast the queue, one
/// that was cancelled unfinished, and the next pin after that begins anew.
#[tokio::test]
async fn transfers_stay_until_one_begins_after_their_kind_was_idle() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let mut files = Vec::new();
    for name in ["first", "second", "third"] {
        files.push(f.uploaded(name, vec![5; CHUNK]).await);
    }
    f.files.stop_background_for_counts().await;
    ask_group(&f, "one", &[&files[0]]).await;
    ask_group(&f, "two", &[&files[1]]).await;
    assert!(f.database.write(|sql| sql.cancel_download("two")).await.unwrap());
    f.files.inner.run_downloads().await.unwrap();
    assert!(f.download_queue().await.is_empty());
    assert_eq!(pins(&f).await, [("one".to_owned(), true), ("two".to_owned(), false)]);
    ask_group(&f, "three", &[&files[2]]).await;
    assert_eq!(pins(&f).await, [("three".to_owned(), false)]);
    f.close().await;
}

/// The pins among the transfers, with whether each finished.
async fn pins(f: &Fixture) -> Vec<(String, bool)> {
    f.database
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT name,finished FROM coven_transfers WHERE kind='pin' ORDER BY name",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap()
}

/// Closing the store ends the subscriptions to the ends, and none begins
/// after it.
#[tokio::test]
async fn closing_ends_the_subscriptions_to_the_ends() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let mut ends = f.files.subscribe_download_ends().unwrap();
    f.files.close().await;
    assert!(within(ends.next()).await.unwrap().is_none());
    assert!(f.files.subscribe_download_ends().is_err());
    f.database.close().await.unwrap();
}

/// The download numbered `n`, which has failed or is queued.
fn a_download(n: i64, failed: bool) -> Download {
    Download {
        id: DownloadId(n),
        name: n.to_string(),
        state: if failed { DownloadState::Failed } else { DownloadState::Queued },
        unanswered: false,
        retry: None,
        // A move is held here where the case holds a download.
        work: DownloadWork::Pin(Vec::new()),
    }
}

/// Which download runs next, against the model's `next`: each queue of up to
/// three downloads, over every state one can be in.
#[test]
#[ignore = "requires COVEN_IO_LEAN"]
fn io_differential_download_next() {
    /// Failed, held, due and unanswered.
    type Judged = (bool, bool, bool, bool);
    let bits = [false, true];
    let mut states: Vec<Judged> = Vec::new();
    for failed in bits {
        for held in bits {
            for due in bits {
                for unanswered in bits {
                    states.push((failed, held, due, unanswered));
                }
            }
        }
    }
    let mut queues: Vec<Vec<Judged>> = vec![Vec::new()];
    for length in 0..3 {
        let longer: Vec<_> = queues
            .iter()
            .filter(|queue| queue.len() == length)
            .flat_map(|queue| states.iter().map(|state| [queue.as_slice(), &[*state]].concat()))
            .collect();
        queues.extend(longer);
    }
    let mut inputs = Vec::new();
    let mut actual = Vec::new();
    for queue in queues {
        let downloads = queue
            .iter()
            .enumerate()
            .map(|(place, (failed, held, _, unanswered))| {
                let mut download = a_download(place as i64, *failed);
                if *held {
                    download.work =
                        DownloadWork::Move { folder: "/Music".into(), files: Vec::new() };
                }
                let record = unanswered.then(|| {
                    PendingRecord::new(
                        PendingSubject::Download { id: download.id },
                        PendingReason::Storage {
                            failure: StorageFailure::Network,
                            provider: CloudProvider::S3,
                            answered: false,
                        },
                    )
                });
                (download, record)
            })
            .collect();
        let next = next_download(
            downloads,
            |kind| kind == DownloadKind::Move,
            |download| queue[usize::try_from(download.id.0).unwrap()].2,
        );
        actual.push(serde_json::json!(next.map(|download| download.id.0)));
        let queue: Vec<_> = queue
            .iter()
            .map(|(failed, held, due, unanswered)| {
                serde_json::json!({"failed": failed, "held": held, "due": due,
                    "unanswered": unanswered})
            })
            .collect();
        inputs.push(serde_json::json!({"check": "download_next", "queue": queue}));
    }
    assert_eq!(actual, coven_sync_base::test_support::io_runner(&inputs));
}
