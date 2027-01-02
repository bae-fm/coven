//! Moving cloud files to this device (§17.3): what a run of a move leaves in
//! the folder the person picked as it stops, fails or is cancelled.

use super::*;
use crate::files::file_move::MovePoint;
use crate::DownloadEnded;
use coven_database::{DbError, DownloadState};
use coven_foundation::clock::within;
use coven_foundation::id_source::FileId;
use coven_storage::test_utils::MemoryRequest;
use coven_sync_base::{CopyProblem, PendingReason, PendingRecord};

/// The size of a request to storage, which a download moves in steps of.
const REQUEST: usize = 1024 * 1024;

/// The bytes of a track that takes two requests.
fn track() -> Vec<u8> {
    (0..CHUNK * 20).map(|i| (i % 251) as u8).collect()
}

/// A device with one stored file of `bytes`, no worker, and an empty folder.
async fn stored_track(bytes: &[u8]) -> (Fixture, FileRef, tempfile::TempDir) {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let file = f.original("song", bytes).await;
    f.drain().await;
    let file = f.database.file_ref(file.id()).await.unwrap();
    (f, file, tempfile::tempdir().unwrap())
}

/// A second stored file.
async fn stored_second(f: &Fixture) -> FileRef {
    let file = f.original("second", b"the second").await;
    f.drain().await;
    f.database.file_ref(file.id()).await.unwrap()
}

/// The names in `folder`.
fn names(folder: &std::path::Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// The one file under a temporary name in `folder`.
fn partial(folder: &std::path::Path) -> std::path::PathBuf {
    let names = names(folder);
    let [name] = names.as_slice() else { panic!("one partial copy: {names:?}") };
    assert!(name.starts_with(".coven-"), "{name}");
    folder.join(name)
}

/// Whether the file is on this device only.
async fn is_here(f: &Fixture, file: FileId) -> bool {
    matches!(f.database.file_ref(file).await.unwrap().place(), FilePlace::DeviceOnly { .. })
}

async fn cancel(f: &Fixture, name: &'static str) {
    assert!(f.database.write(move |sql| sql.cancel_download(name)).await.unwrap());
}

/// Where each request for `file`'s bytes since the first `from` requests
/// started.
fn starts_since(f: &Fixture, file: &FileRef, from: usize) -> Vec<u64> {
    f.storage
        .request_trace()
        .into_iter()
        .skip(from)
        .filter_map(|request| match request {
            MemoryRequest::Read(path, Some(range)) if path == f.path(file) => Some(range.start()),
            _ => None,
        })
        .collect()
}

/// A live query joins what a running move placed and downloads to the app's
/// rows by file. The last write switches every file at once and ends the
/// move.
#[tokio::test]
async fn a_live_query_shows_a_moves_placed_copies_and_its_current_download() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let first = f.original("first", &vec![61; CHUNK + 7]).await;
    let second = f.original("second", &vec![62; CHUNK + 7]).await;
    f.drain().await;
    let second = f.database.file_ref(second.id()).await.unwrap();
    let music = tempfile::tempdir().unwrap();
    let mut rows: coven_database::LiveQuery<_, DbError> =
        f.database.subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT f.id,p.file IS NOT NULL,d.file IS NOT NULL FROM files AS f
             LEFT JOIN coven_device_only_placed AS p ON p.file=f.file
             LEFT JOIN coven_downloading AS d ON d.file=f.file ORDER BY f.id",
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, bool>(2)?)),
        ));
    let expected = |placed, downloading| {
        [("first".to_owned(), placed, false), ("second".to_owned(), false, downloading)]
    };
    assert_eq!(rows.next_inline().await.unwrap().unwrap(), expected(false, false));
    let files = [(first.id(), "first.flac"), (second.id(), "second.flac")];
    f.ask_move("album", music.path(), &files).await.unwrap();
    let (observed, held) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage.hold_next_read(f.path(&second), observed, resumed).await;
    let run = f.files.inner.run_downloads();
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => panic!("the second download was not held: {result:?}"),
        result = held => result.unwrap(),
    }
    assert!(rows.is_marked_for_rerun());
    assert_eq!(rows.next_inline().await.unwrap().unwrap(), expected(true, true));
    assert!(!is_here(&f, first.id()).await, "nothing is switched until the whole move is");
    resume.send(()).unwrap();
    run.await.unwrap();
    assert!(rows.is_marked_for_rerun());
    assert_eq!(rows.next_inline().await.unwrap().unwrap(), expected(false, false));
    assert!(is_here(&f, first.id()).await && is_here(&f, second.id()).await);
    assert!(f.download("album").await.is_none());
    assert_eq!(names(music.path()), ["first.flac", "second.flac"]);
    f.close().await;
}

/// The store closes while a track's second request is on its way. Opened
/// again, the move goes on from the bytes its copy has.
#[tokio::test]
async fn a_move_goes_on_from_its_bytes_after_a_reopen() {
    let (mut f, file, music) = stored_track(&track()).await;
    f.ask_move("album", music.path(), &[(file.id(), "Disc 1/song.flac")]).await.unwrap();
    f.stopped_at(&file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    f.reopen().await;
    let had = std::fs::metadata(partial(&music.path().join("Disc 1"))).unwrap().len();
    assert!(had > 0);
    f.files.stop_background_for_counts().await;
    f.set_downloads_paused(false).await;
    let before = f.storage.request_trace().len();
    f.files.inner.run_downloads().await.unwrap();
    let starts = starts_since(&f, &file, before);
    assert!(
        !starts.is_empty() && starts.iter().all(|start| *start >= had),
        "only the bytes after the first {had} are fetched: {starts:?}"
    );
    assert!(is_here(&f, file.id()).await);
    assert_eq!(std::fs::read(music.path().join("Disc 1/song.flac")).unwrap(), track());
    f.close().await;
}

/// Run a move of one file to `song.flac`, and put a file of someone else's at
/// that path once the copy is recorded placed and before its rename, which
/// fails: the state that a quit there leaves, but for that file.
async fn stopped_before_its_rename(f: &Fixture, file: &FileRef, music: &std::path::Path) {
    f.ask_move("album", music, &[(file.id(), "song.flac")]).await.unwrap();
    at_point(f, MovePoint::Recorded, async {
        std::fs::write(music.join("song.flac"), b"someone else's").unwrap();
    })
    .await;
    let (download, _) = f.download("album").await.unwrap();
    assert_eq!(download.state, DownloadState::Retrying);
}

/// Run the downloads, doing `meanwhile` while a move's run is held at `point`.
async fn at_point(f: &Fixture, point: MovePoint, meanwhile: impl std::future::Future<Output = ()>) {
    let (reached, reaching) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.files.inner.move_gate.lock().unwrap() = Some((point, reached, resumed));
    let run = f.files.inner.run_downloads();
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => panic!("the move never got there: {result:?}"),
        reached = reaching => reached.unwrap(),
    }
    meanwhile.await;
    resume.send(()).unwrap();
    run.await.unwrap();
}

/// A run ended after a copy's record said it was placed and before its
/// rename: the next run renames the bytes the copy has and fetches none.
#[tokio::test]
async fn a_copy_recorded_and_not_renamed_is_placed_by_the_next_run() {
    let (f, file, music) = stored_track(&track()).await;
    stopped_before_its_rename(&f, &file, music.path()).await;
    std::fs::remove_file(music.path().join("song.flac")).unwrap();
    let files = f.files.clone();
    assert!(f.database.write(move |sql| files.retry_download(&sql, "album")).await.unwrap());
    let before = f.storage.request_trace().len();
    f.files.inner.run_downloads().await.unwrap();
    assert!(starts_since(&f, &file, before).is_empty());
    assert!(is_here(&f, file.id()).await);
    assert_eq!(std::fs::read(music.path().join("song.flac")).unwrap(), track());
    f.close().await;
}

/// A move cancelled after such a run leaves nothing of its copy, and leaves
/// the file that is someone else's at its path.
#[tokio::test]
async fn cancelling_removes_a_copy_recorded_and_not_renamed() {
    let (f, file, music) = stored_track(&track()).await;
    stopped_before_its_rename(&f, &file, music.path()).await;
    cancel(&f, "album").await;
    assert_eq!(names(music.path()), ["song.flac"]);
    assert_eq!(std::fs::read(music.path().join("song.flac")).unwrap(), b"someone else's");
    f.close().await;
}

/// The bytes that an earlier run wrote were damaged on the disk: the copy's
/// hash says so, and the copy starts over.
#[tokio::test]
async fn a_damaged_partial_copy_starts_over() {
    let (f, file, music) = stored_track(&track()).await;
    f.ask_move("album", music.path(), &[(file.id(), "song.flac")]).await.unwrap();
    f.stopped_at(&file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    let path = partial(music.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[5] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();
    f.set_downloads_paused(false).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(is_here(&f, file.id()).await);
    assert_eq!(std::fs::read(music.path().join("song.flac")).unwrap(), track());
    f.close().await;
}

/// Something the person has is at a copy's path: the move fails, names the
/// path, leaves the person's file alone and makes nothing. Retried once the
/// file is gone, it goes through.
#[tokio::test]
async fn a_move_fails_over_a_file_that_is_there_and_leaves_it() {
    let (f, file, music) = stored_track(b"the song").await;
    let taken = music.path().join("song.flac");
    std::fs::write(&taken, b"someone else's").unwrap();
    f.ask_move("album", music.path(), &[(file.id(), "song.flac")]).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    let (download, record) = f.download("album").await.unwrap();
    assert_eq!(download.state, DownloadState::Failed);
    let record = record.unwrap();
    assert!(matches!(&record.reason, PendingReason::Copy { .. }), "{record:?}");
    assert_eq!(std::fs::read(&taken).unwrap(), b"someone else's");
    assert_eq!(names(music.path()), ["song.flac"]);
    std::fs::remove_file(&taken).unwrap();
    let files = f.files.clone();
    assert!(f.database.write(move |sql| files.retry_download(&sql, "album")).await.unwrap());
    f.files.inner.run_downloads().await.unwrap();
    assert!(is_here(&f, file.id()).await);
    f.close().await;
}

/// Something that is no folder takes the place of a folder that a stopped move
/// made: the move fails and names it, since no try can go past it.
#[tokio::test]
async fn a_stopped_move_fails_where_its_folder_is_no_folder_any_more() {
    let (f, file, music) = stored_track(&track()).await;
    f.ask_move("album", music.path(), &[(file.id(), "Album/song.flac")]).await.unwrap();
    f.stopped_at(&file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    let album = music.path().join("Album");
    std::fs::remove_dir_all(&album).unwrap();
    std::fs::write(&album, b"someone else's").unwrap();
    f.set_downloads_paused(false).await;
    f.files.inner.run_downloads().await.unwrap();
    let (download, record) = f.download("album").await.unwrap();
    assert_eq!(download.state, DownloadState::Failed);
    assert_eq!(
        record.unwrap().reason,
        PendingReason::Copy { path: album.clone(), problem: CopyProblem::NotAFolder }
    );
    assert_eq!(std::fs::read(&album).unwrap(), b"someone else's");
    f.close().await;
}

/// Storage lost a move's second file: the move fails, its first copy and the
/// folder made for it go, and each file stays in the cloud.
#[tokio::test]
async fn a_move_that_fails_removes_each_copy_and_folder() {
    let (f, first, music) = stored_track(b"the first").await;
    let second = stored_second(&f).await;
    f.storage.delete(&f.path(&second)).await.unwrap();
    let mut ends = f.files.subscribe_download_ends().unwrap();
    let files = [(first.id(), "Disc 1/first.flac"), (second.id(), "Disc 1/second.flac")];
    f.ask_move("album", music.path(), &files).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    let end = within(ends.next()).await.unwrap().unwrap();
    assert!(matches!(
        end.end,
        DownloadEnded::Failed(PendingRecord { reason: PendingReason::FileUnavailable(_), .. })
    ));
    assert!(names(music.path()).is_empty());
    assert!(!is_here(&f, first.id()).await);
    f.close().await;
}

/// A read that panics makes its move wait for its next try, as a bug does,
/// and the app's sink hears the bug. Cancelled, the move leaves nothing.
#[tokio::test]
async fn a_move_whose_read_panics_waits_and_reports_the_bug() {
    let (f, file, music) = stored_track(b"the song").await;
    let mut faults = coven_storage::test_utils::Faults::none();
    faults.read_panics.insert(f.path(&file));
    f.storage.set_faults(faults).await;
    f.ask_move("album", music.path(), &[(file.id(), "Disc 1/song.flac")]).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    let (download, record) = f.download("album").await.unwrap();
    assert_eq!(download.state, DownloadState::Retrying);
    assert_eq!(record.unwrap().reason, PendingReason::Failed(coven_sync_base::LocalFailure::Bug));
    let bugs = f.bugs.take();
    assert!(matches!(bugs.as_slice(), [bug] if bug.message.starts_with("a read of")), "{bugs:?}");
    cancel(&f, "album").await;
    assert!(names(music.path()).is_empty());
    f.close().await;
}

/// The app asks for a stopped move again with one more file: the bytes of the
/// first go, and the new move makes its copies anew.
#[tokio::test]
async fn a_stopped_move_asked_again_with_one_more_file_brings_both() {
    let (f, first, music) = stored_track(&track()).await;
    let second = stored_second(&f).await;
    let paths = [(first.id(), "Album/first.flac"), (second.id(), "Album/second.flac")];
    f.ask_move("album", music.path(), &paths[..1]).await.unwrap();
    at_point(&f, MovePoint::Recorded, async {
        std::fs::write(music.path().join("Album/first.flac"), b"someone else's").unwrap();
    })
    .await;
    std::fs::remove_file(music.path().join("Album/first.flac")).unwrap();
    f.ask_move("album", music.path(), &paths).await.unwrap();
    f.files.inner.run_downloads().await.unwrap();
    assert!(is_here(&f, first.id()).await && is_here(&f, second.id()).await);
    assert_eq!(names(&music.path().join("Album")), ["first.flac", "second.flac"]);
    f.close().await;
}

/// Cancelling a move that was stopped partway removes its copy and the
/// folder it made, and leaves the folder that was there.
#[tokio::test]
async fn cancelling_a_stopped_move_removes_its_copies_and_folders() {
    let (f, file, music) = stored_track(&track()).await;
    std::fs::create_dir(music.path().join("Albums")).unwrap();
    let path = "Albums/Disc 1/song.flac";
    f.ask_move("album", music.path(), &[(file.id(), path)]).await.unwrap();
    f.stopped_at(&file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    partial(&music.path().join("Albums/Disc 1"));
    cancel(&f, "album").await;
    assert_eq!(names(music.path()), ["Albums"]);
    assert!(names(&music.path().join("Albums")).is_empty());
    assert!(!is_here(&f, file.id()).await);
    f.close().await;
}

/// The app cancels a move while a run of it is at `point`, in a step that has
/// the copy open. The step ends with the run holding the copy's name, so the
/// cancelling write's removal leaves the copy alone, which Windows would
/// refuse to delete; as the run ends, the copy goes (Appendix C.3).
async fn a_cancelled_moves_step_ends_before_its_copy_goes(point: MovePoint) {
    let (f, file, music) = stored_track(&[62; CHUNK + 7]).await;
    f.ask_move("album", music.path(), &[(file.id(), "song.flac")]).await.unwrap();
    at_point(&f, point, async {
        cancel(&f, "album").await;
        assert_eq!(names(music.path()).len(), 1, "a write removed a copy that a step has open");
    })
    .await;
    assert!(names(music.path()).is_empty());
    assert!(!is_here(&f, file.id()).await);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_cancelled_moves_step_ends_before_its_copy_goes;
    a_cancelled_moves_append_ends_before_its_copy_goes(MovePoint::Appended);
    a_cancelled_moves_rename_ends_before_its_copy_goes(MovePoint::Recorded);
}

/// A move waits for a place before it reads anything or makes anything in the
/// person's folder; once a place comes back, it downloads.
#[tokio::test]
async fn a_move_waits_for_a_place_before_it_reads() {
    let (f, file, music) = stored_track(&[63; CHUNK + 7]).await;
    let budget = f.files.inner.files.clone();
    let watch = budget.watch();
    let everything = budget.lease(budget.size()).await.unwrap();
    let waited = watch.lease_waits_from_now(1);
    f.ask_move("album", music.path(), &[(file.id(), "song.flac")]).await.unwrap();
    let run = f.files.inner.run_downloads();
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => panic!("the move did not wait for a place: {result:?}"),
        waited = within(waited) => waited.unwrap(),
    }
    assert!(names(music.path()).is_empty());
    drop(everything);
    within(run).await.unwrap().unwrap();
    assert!(is_here(&f, file.id()).await);
    assert_eq!(watch.holding(), 0);
    f.close().await;
}
