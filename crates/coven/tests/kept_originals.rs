//! The person's originals on the computer that keeps their store (§20.3): each
//! file is stored as it is staged, other devices read it from the original
//! where it is, and no second copy of it exists.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_crypto::custody::CustodyChoice;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::files::StoreDirAccess;
use coven_storage::ObjectPath;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[path = "support/photo_rows.rs"]
mod photo_rows;
use photo_rows::{photo, stored};

#[path = "support/kept_computer.rs"]
mod kept_computer;
use kept_computer::Computer;

#[path = "support/photo_storage.rs"]
mod photo_storage;
use photo_storage::{builder, read_from_storage};

#[path = "support/elsewhere.rs"]
mod elsewhere;
use elsewhere::Elsewhere;

#[path = "support/served_computer.rs"]
mod served_computer;
use served_computer::{serving, Route};

/// Bytes that differ from chunk to chunk, of a few chunks and a part of one.
fn music() -> Vec<u8> {
    (0..3 * CHUNK_SIZE as u32 + 9).map(|at| (at % 251 + at / CHUNK_SIZE as u32) as u8).collect()
}

/// Write `bytes` as the original `name` in `folder`, and stage it where
/// `place` says for a new photo row of that name.
async fn track(
    handle: &CovenHandle,
    folder: &Path,
    name: &str,
    bytes: &[u8],
    place: Place,
) -> FileRef {
    let path = folder.join(name);
    std::fs::write(&path, bytes).unwrap();
    let original = prepare_user_file(&path, &FileLease::for_test().await, |_| {}).await.unwrap();
    let id = name.to_owned();
    let file = handle
        .test_staged_write(
            move |batch| Ok::<_, CovenError>(batch.put_user_file("tracks", original, place)),
            move |sql, file| {
                sql.execute("INSERT INTO photos(id,file) VALUES(?1,?2)", (id, file))?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    handle.file_ref(file).await.unwrap()
}

async fn read(handle: &CovenHandle, file: &FileRef) -> Result<Vec<u8>, FileReadError> {
    handle.read_file(file, &FileLease::for_test().await).await
}

/// What the app's SQL says that `file` is, and how many uploads wait.
async fn source(handle: &CovenHandle, file: FileId) -> (Option<String>, i64) {
    handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT source,(SELECT count(*) FROM coven_uploads)
                 FROM coven_file_reads WHERE file=?1",
                [file],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .await
        .unwrap()
}

/// Check that `file` is stored here, with nothing on its way.
async fn assert_stored_here(handle: &CovenHandle, file: FileId) -> ObjectPath {
    assert_eq!(source(handle, file).await, (Some("stored_here".into()), 0));
    let file = handle.file_ref(file).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else { panic!("{file:?} is stored") };
    assert_eq!(handle.file_status(&file).await.unwrap(), FileStatus::Available);
    location.path(handle.store_id())
}

/// The file that has the object at `path` in the folder of the store that
/// `mac` keeps.
fn object(mac: &CovenHandle, path: &ObjectPath) -> PathBuf {
    let storage = mac.test_kept_storage();
    let name = path.as_str().rsplit('/').next().unwrap().to_owned();
    files_under(storage.path())
        .into_iter()
        .find(|file| file.file_name().is_some_and(|found| found == name.as_str()))
        .unwrap_or_else(|| panic!("{path:?} is in the folder"))
}

fn length(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

/// Wait until `handle` has applied what the other device sent.
async fn arrived(from: &CovenHandle, to: &CovenHandle) {
    wait_for_sent(from).await;
    passed(to).await;
}

/// Ana adds a track from her Mac's disk, in each place that an app can name,
/// and a cover that the app made. Each is stored at once: nothing is queued,
/// and the folder has a few bytes for the track. Her phone plays the whole
/// track and a part across two chunks, and the Mac plays it with sync stopped
/// and through a handle that only reads.
#[tokio::test]
async fn a_track_is_stored_and_played_from_where_it_is() {
    let (computer, mac, route) = serving().await;
    let music = music();
    let folder = tempfile::tempdir().unwrap();
    for (name, place) in [("local", Place::DeviceOnly), ("kept", Place::CloudKeptHere)] {
        let file = track(&mac, folder.path(), name, &music, place).await;
        assert_stored_here(&mac, file.id()).await;
    }
    let song = track(&mac, folder.path(), "song", &music, Place::Cloud).await;
    let path = assert_stored_here(&mac, song.id()).await;
    let cover = photo(&mac, "cover", vec![7; 3000]).await;
    let cover_path = assert_stored_here(&mac, cover.id()).await;
    assert!(length(&object(&mac, &cover_path)) > 3000);
    assert!(length(&object(&mac, &path)) < 1000, "the folder describes the track");

    let phone = Elsewhere::restored(&mac, &route).await;
    arrived(&mac, &phone.handle).await;
    assert!(read_from_storage(&phone.handle, "song").await == music, "the phone plays the track");
    assert_eq!(read_from_storage(&phone.handle, "cover").await, vec![7; 3000]);
    let remote = phone.handle.file_ref(song.id()).await.unwrap();
    assert_eq!(phone.handle.file_status(&remote).await.unwrap(), FileStatus::Available);
    phone.handle.evict_file(song.id()).await.unwrap();
    let lease = FileLease::for_test().await;
    let stream = phone.handle.open_file_stream(&remote, &lease).await.unwrap();
    let across = CHUNK_SIZE - 5..CHUNK_SIZE + 7;
    assert_eq!(stream.read_at(across.start as u64, 12).await.unwrap(), music[across]);
    drop(stream);
    phone.close().await;

    mac.stop_sync().await.unwrap();
    assert!(read(&mac, &song).await.unwrap() == music);
    assert_eq!(read(&mac, &cover).await.unwrap(), vec![7; 3000]);
    let late = track(&mac, folder.path(), "late", b"stopped", Place::Cloud).await;
    let art = photo(&mac, "art", vec![8; 300]).await;
    for (file, bytes) in [(&late, b"stopped".to_vec()), (&art, vec![8; 300])] {
        assert_stored_here(&mac, file.id()).await;
        assert_eq!(read(&mac, file).await.unwrap(), bytes);
    }
    let reader = builder(&computer.app).open_read_only(mac.store_id()).await.unwrap();
    assert!(reader.read_file(&song, &lease).await.unwrap() == music);
    reader.close().await.unwrap();
    let bytes = mac.local_bytes().await.unwrap();
    assert!(bytes.namespaces.iter().all(|cached| cached.cached == 0), "{bytes:?}");
    mac.close().await.unwrap();
}

/// What happens to an original while it is away.
#[derive(Clone, Copy, Debug)]
enum Away {
    /// Its drive is unplugged.
    Gone,
    /// An editor wrote other bytes and a new modification time.
    Edited,
    /// An editor wrote other bytes of the same length, and set the
    /// modification time back.
    EditedInPlace,
}

impl Away {
    fn problem(self) -> OriginalProblem {
        match self {
            Self::Gone => OriginalProblem::Missing,
            Self::Edited | Self::EditedInPlace => OriginalProblem::Changed,
        }
    }
}

/// Ana's original goes away while her phone asks for it. The phone's status
/// says why at once, and its pin waits with a record that does. The Mac lists
/// the original. Once the original is back as it was, the pin finishes when
/// its next try comes, and the Mac's next check empties the list.
async fn an_original_goes_away_and_comes_back(away: Away) {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let music = music();
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music, Place::Cloud).await;
    arrived(&mac, &phone.handle).await;
    let remote = phone.handle.file_ref(song.id()).await.unwrap();

    let (path, aside) = (folder.path().join("song"), folder.path().join("aside"));
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::rename(&path, &aside).unwrap();
    let mut edited = music.clone();
    *edited.last_mut().unwrap() ^= 1;
    if !matches!(away, Away::Gone) {
        std::fs::write(&path, &edited).unwrap();
        let time = match away {
            Away::EditedInPlace => modified,
            _ => modified + Duration::from_secs(60),
        };
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(time).unwrap();
    }

    let problem = away.problem();
    let unavailable = |failed: &FileReadError| matches!(failed, FileReadError::OriginalUnavailable { problem: found, .. } if *found == problem);
    let ends = phone.handle.subscribe_download_ends().unwrap();
    phone.handle.pin("song", &[song.id()]).await.unwrap();
    download_reaches(&phone.handle, "song", "original_unavailable", None).await;
    let reason = PendingReason::FileUnavailable(FileMissingReason::Original(problem));
    let pending = phone.handle.pending().await.unwrap();
    assert!(pending.iter().any(|record| record.reason == reason), "{pending:?}");
    let status = phone.handle.file_status(&remote).await.unwrap();
    // Size and time say nothing of an edit that kept both.
    if matches!(away, Away::EditedInPlace) {
        assert_eq!(status, FileStatus::Available);
    } else {
        let reason = FileMissingReason::Original(problem);
        assert_eq!(status, FileStatus::Missing { device: mac.device_id(), reason });
    }
    let here = read(&mac, &song).await.unwrap_err();
    assert!(unavailable(&here), "{here:?}");
    let listed = [UnavailableOriginal { path: path.clone(), problem, files: vec![song.id()] }];
    assert_eq!(mac.original_problems().await.unwrap(), listed);
    assert_eq!(mac.check_originals().await.unwrap(), listed);

    let mut watch = mac.watch_original_problems();
    std::fs::rename(&aside, &path).unwrap();
    assert_eq!(mac.check_originals().await.unwrap(), []);
    assert!(within(watch.changed()).await.unwrap());
    assert!(phone.handle.write(|sql| sql.retry_download("song")).await.unwrap());
    download_ended(ends, "song").await.unwrap();
    assert!(phone.handle.pending().await.unwrap().is_empty());
    assert!(read(&phone.handle, &remote).await.unwrap() == music);
    phone.close().await;
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_original_goes_away_and_comes_back;
    a_missing_original_comes_back(Away::Gone);
    an_edited_original_comes_back(Away::Edited);
    an_original_edited_in_place_comes_back(Away::EditedInPlace);
}

/// The drive with Ana's music is unplugged while the app is closed. The Mac
/// lists the track as the store opens, before anything asks for it.
#[tokio::test]
async fn opening_lists_an_original_that_went() {
    let (computer, mac) = Computer::keeping().await;
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music(), Place::Cloud).await;
    mac.close().await.unwrap();
    let path = folder.path().join("song");
    std::fs::remove_file(&path).unwrap();
    let mac = computer.open().await;
    let mut watch = mac.watch_original_problems();
    while mac.original_problems().await.unwrap().is_empty() {
        assert!(within(watch.changed()).await.unwrap());
    }
    let problem = OriginalProblem::Missing;
    let listed = [UnavailableOriginal { path, problem, files: vec![song.id()] }];
    assert_eq!(mac.original_problems().await.unwrap(), listed);
    mac.close().await.unwrap();
    assert!(!within(watch.changed()).await.unwrap(), "the close ends the watch");
}

/// The disk cut the cover's object short. Its status and its read both say
/// that the file is damaged.
#[tokio::test]
async fn a_cut_object_is_damage_to_status_and_reads() {
    let (_computer, mac) = Computer::keeping().await;
    let cover = photo(&mac, "cover", vec![7; 3000]).await;
    let path = object(&mac, &assert_stored_here(&mac, cover.id()).await);
    let whole = length(&path);
    std::fs::File::options().write(true).open(&path).unwrap().set_len(whole - 1).unwrap();
    let status = mac.file_status(&cover).await;
    assert!(matches!(status, Err(FileReadError::Integrity { .. })), "{status:?}");
    let read = read(&mac, &cover).await;
    assert!(matches!(read, Err(FileReadError::Integrity { .. })), "{read:?}");
    mac.close().await.unwrap();
}

/// How Ana's Mac comes back as a new device.
#[derive(Clone, Copy, Debug)]
enum Again {
    /// She resets it.
    Reset,
    /// Its database is damaged, and she resets it.
    ResetDamaged,
    /// She restores it in place from her code.
    Restored,
}

/// Ana's Mac comes back as a new device, and the folder stays. Her phone plays
/// the track from the original and shows the cover, and so does the Mac. What
/// she adds next is stored at once.
async fn a_new_installation_goes_on_serving(again: Again) {
    let (computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let music = music();
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music, Place::Cloud).await;
    photo(&mac, "cover", vec![7; 3000]).await;
    arrived(&mac, &phone.handle).await;
    let code = mac.restore_code().await.unwrap();
    let device = mac.device_id();
    mac.close().await.unwrap();

    let store = computer.directory.id();
    if matches!(again, Again::ResetDamaged) {
        std::fs::write(computer.directory.database_path(), vec![b'A'; 8192]).unwrap();
    }
    let opening = builder(&computer.app);
    let mac = match again {
        Again::Reset | Again::ResetDamaged => {
            opening.reset_device(store, "Ana’s Mac", |_| ()).await.unwrap()
        }
        Again::Restored => opening
            .identity_custody(CustodyChoice::InMemory)
            .restore_device(store, &code, None, "Ana’s Mac", |_| Ok(()), |_| {}, &uncancelled())
            .await
            .unwrap(),
    };
    assert_ne!(mac.device_id(), device);
    mac.start_sync().await.unwrap();
    passed(&mac).await;
    assert_stored_here(&mac, song.id()).await;
    assert!(read_from_storage(&mac, "song").await == music, "the Mac plays its original");
    assert_eq!(read_from_storage(&mac, "cover").await, vec![7; 3000]);
    let next = track(&mac, folder.path(), "next", b"after", Place::Cloud).await;
    assert_stored_here(&mac, next.id()).await;
    route.serve(&mac).await;
    phone.handle.retry_now().await.unwrap().await;
    arrived(&mac, &phone.handle).await;
    assert!(read_from_storage(&phone.handle, "song").await == music, "the phone plays it too");
    assert_eq!(read_from_storage(&phone.handle, "cover").await, vec![7; 3000]);
    assert_eq!(read_from_storage(&phone.handle, "next").await, b"after");
    phone.close().await;
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_new_installation_goes_on_serving;
    a_reset_goes_on_serving(Again::Reset);
    a_reset_of_a_damaged_database_goes_on_serving(Again::ResetDamaged);
    a_restore_in_place_goes_on_serving(Again::Restored);
}

/// The ids of the gifts rows.
const GIFTS: [&str; 2] =
    ["00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000002"];

/// Put a file over `from`'s bytes into the gift `id`, for `audience`.
async fn gift(handle: &CovenHandle, id: &'static str, from: FileId, audience: String) -> FileId {
    handle
        .write(move |sql| {
            let file = sql.existing_file(from);
            sql.execute(
                "INSERT INTO gifts(id,file,audience) VALUES(?1,?2,?3)",
                (id, file, audience),
            )?;
            Ok::<_, CovenError>(file)
        })
        .await
        .unwrap()
}

async fn delete(handle: &CovenHandle, table: &str, id: &'static str) {
    let sql = format!("DELETE FROM {table} WHERE id=?1");
    handle
        .write(move |write| {
            write.execute(&sql, [id])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
}

/// Ana's phone puts the track in a gift before it hears that she deleted the
/// track's own row on the Mac, and she moves the gift to a circle. Each gift
/// plays from the original.
#[tokio::test]
async fn the_object_stays_while_a_record_names_it() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let music = music();
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music, Place::Cloud).await;
    let path = assert_stored_here(&mac, song.id()).await;
    let description = object(&mac, &path);
    arrived(&mac, &phone.handle).await;

    let first = gift(&phone.handle, GIFTS[0], song.id(), "store".into()).await;
    delete(&mac, "photos", "song").await;
    wait_for_sent(&mac).await;
    arrived(&phone.handle, &mac).await;
    let family = circle(&mac, "Family").await;
    let second = gift(&mac, GIFTS[1], first, family.to_string()).await;
    delete(&mac, "gifts", GIFTS[0]).await;
    arrived(&mac, &phone.handle).await;
    passed(&mac).await;
    for handle in [&mac, &phone.handle] {
        let file = handle.file_ref(second).await.unwrap();
        assert!(read(handle, &file).await.unwrap() == music, "the circle's gift plays");
    }
    assert!(description.exists());

    phone.close().await;
    mac.close().await.unwrap();
}

/// Ana deletes the track's last row. Once retention has deleted the history
/// that names the object, the object goes, and the original stays.
#[tokio::test]
async fn the_object_goes_with_its_last_record_and_the_original_stays() {
    let computer = Computer::kept().await;
    let clock = Arc::new(FixedClock::new(SystemTime::now()));
    let opening = builder(&computer.app).clock(clock.clone());
    let mac = opening.open(computer.directory.id(), |_| ()).await.unwrap();
    mac.start_sync().await.unwrap();
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music(), Place::Cloud).await;
    let path = assert_stored_here(&mac, song.id()).await;
    let description = object(&mac, &path);
    wait_for_sent(&mac).await;
    delete(&mac, "photos", "song").await;
    wait_for_sent(&mac).await;
    for _ in 0..3 {
        clock.set(clock.now() + Duration::from_secs(31 * 24 * 60 * 60));
        passed(&mac).await;
    }
    assert!(!description.exists(), "no history names the object");
    assert!(std::fs::read(folder.path().join("song")).unwrap() == music());
    mac.close().await.unwrap();
}

/// Stage the original at `path` and a cover, and name neither in a row.
async fn staged(handle: &CovenHandle, path: &Path) -> StagedFiles<[FileId; 2]> {
    let original = prepare_user_file(path, &FileLease::for_test().await, |_| {}).await.unwrap();
    handle
        .stage_files(|batch| {
            Ok::<_, CovenError>([
                batch.put_user_file("tracks", original, Place::Cloud),
                batch.put_file("photos", vec![7; 3000], Place::Cloud),
            ])
        })
        .await
        .unwrap()
}

/// Put `staged` into two rows.
async fn put(handle: &CovenHandle, staged: StagedFiles<[FileId; 2]>) -> CovenResult<()> {
    handle
        .write(move |sql| {
            for file in sql.put_staged(staged)? {
                sql.execute("INSERT INTO photos(id,file) VALUES(?1,?1)", [file])?;
            }
            Ok(())
        })
        .await
}

/// Ana's app stages a track and a cover, and no write names them: it drops
/// them, or it ends first, as a crash ends it. Their objects are in the folder
/// by then, and the next write or the next opening removes them. The original
/// stays.
#[tokio::test]
async fn a_staging_that_no_write_names_leaves_no_object() {
    let (computer, mac) = Computer::keeping().await;
    passed(&mac).await;
    mac.stop_sync().await.unwrap();
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("song");
    std::fs::write(&path, music()).unwrap();
    let storage = mac.test_kept_storage().path().to_owned();
    let before = files_under(&storage);

    let dropped = staged(&mac, &path).await;
    assert_eq!(files_under(&storage).len(), before.len() + 2);
    drop(dropped);
    mac.write(|_| Ok::<_, CovenError>(())).await.unwrap();
    assert_eq!(files_under(&storage), before);

    let crashed = staged(&mac, &path).await;
    mac.close().await.unwrap();
    assert_eq!(files_under(&storage).len(), before.len() + 2);
    let mac = computer.open().await;
    assert_eq!(files_under(&storage), before);
    let refused = put(&mac, crashed).await;
    assert!(
        matches!(refused, Err(CovenError::Database(DbError::PreparedElsewhere))),
        "{refused:?}"
    );
    assert!(std::fs::read(&path).unwrap() == music());
    mac.close().await.unwrap();
}

/// Ana's app stages files, she has the Mac keep the store, and a write then
/// names them. The write is refused, since the folder has no objects of them,
/// and files staged again are stored.
#[tokio::test]
async fn files_staged_before_the_setup_are_staged_again() {
    let computer = Computer::new().await;
    let mac = computer.open().await;
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("song");
    std::fs::write(&path, music()).unwrap();
    let early = staged(&mac, &path).await;
    mac.setup_own_computer_storage(|_| {}).await.unwrap();
    let refused = put(&mac, early).await;
    assert!(
        matches!(refused, Err(CovenError::Database(DbError::StagedBeforeSetup))),
        "{refused:?}"
    );
    let again = staged(&mac, &path).await;
    put(&mac, again).await.unwrap();
    mac.close().await.unwrap();
}

/// Each call that would copy a file that the Mac has, its own or one that the
/// phone sent, answers that the file is here.
#[tokio::test]
async fn no_call_copies_a_file_that_is_here() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music(), Place::Cloud).await;
    let sent = track(&phone.handle, folder.path(), "sent", &music(), Place::Cloud).await;
    stored(&phone.handle, &sent).await;
    arrived(&phone.handle, &mac).await;
    for file in [song.id(), sent.id()] {
        let here = |error: &DbError| matches!(error, DbError::StoredHere { file: found } if *found == file);
        assert_eq!(source(&mac, file).await.0.as_deref(), Some("stored_here"));
        let moved = mac
            .write(move |sql| {
                sql.move_to_cloud(vec![MoveFile::User(file)])?;
                Ok::<_, CovenError>(())
            })
            .await;
        assert!(matches!(&moved, Err(CovenError::Database(error)) if here(error)), "{moved:?}");
        let pinned = mac.pin("pin", &[file]).await;
        assert!(matches!(&pinned, Err(CovenError::Database(error)) if here(error)), "{pinned:?}");
        let copies = tempfile::tempdir().unwrap();
        let name = RelativePath::new(["copy.flac"]).unwrap();
        let made = mac.make_device_only("move", copies.path(), vec![(file, name)]).await;
        assert!(matches!(&made, Err(CovenError::Database(error)) if here(error)), "{made:?}");
        assert_eq!(std::fs::read_dir(copies.path()).unwrap().count(), 0);
    }
    phone.close().await;
    mac.close().await.unwrap();
}

/// The files of a store with no storage yet, when Ana has her Mac keep it.
struct Before {
    computer: Computer,
    mac: CovenHandle,
    folder: tempfile::TempDir,
    song: FileId,
    cover: FileId,
    gone: FileId,
}

/// A track whose move to the cloud waits, a cover that the app stages for the
/// cloud, and a track on this Mac only whose original is gone.
async fn before_setup() -> Before {
    let computer = Computer::new().await;
    let mac = computer.open().await;
    let folder = tempfile::tempdir().unwrap();
    let song = track(&mac, folder.path(), "song", &music(), Place::DeviceOnly).await.id();
    mac.write(move |sql| {
        sql.move_to_cloud(vec![MoveFile::UserKeptHere(song)])?;
        Ok::<_, CovenError>(())
    })
    .await
    .unwrap();
    let cover = photo(&mac, "cover", vec![7; 3000]).await.id();
    let gone = track(&mac, folder.path(), "gone", b"unplugged", Place::DeviceOnly).await.id();
    std::fs::remove_file(folder.path().join("gone")).unwrap();
    assert_eq!(source(&mac, song).await.1, 2, "the track and the cover are queued");
    Before { computer, mac, folder, song, cover, gone }
}

impl Before {
    /// Check that each file is stored here, that the missing original is
    /// listed, and that another device reads the other two.
    async fn assert_stored(self) {
        let Self { computer: _computer, mac, folder, song, cover, gone } = self;
        for file in [song, cover] {
            assert_stored_here(&mac, file).await;
        }
        assert_eq!(source(&mac, gone).await, (Some("stored_here".into()), 0));
        let waiting: i64 = mac
            .read(|sql| {
                Ok::<_, CovenError>(sql.query_row(
                    "SELECT (SELECT count(*) FROM coven_moves)+(SELECT count(*) FROM coven_pin_requests)",
                    [],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(waiting, 0, "the move and the request to keep the track ended");
        let problem = OriginalProblem::Missing;
        let path = folder.path().join("gone");
        let mut watch = mac.watch_original_problems();
        while mac.original_problems().await.unwrap().is_empty() {
            assert!(within(watch.changed()).await.unwrap());
        }
        let listed = [UnavailableOriginal { path, problem, files: vec![gone] }];
        assert_eq!(mac.original_problems().await.unwrap(), listed);
        within(wait_for_sent(&mac)).await.unwrap();

        let route = Route::default();
        route.serve(&mac).await;
        let phone = Elsewhere::restored(&mac, &route).await;
        assert!(read_from_storage(&phone.handle, "song").await == music());
        assert_eq!(read_from_storage(&phone.handle, "cover").await, vec![7; 3000]);
        let remote = phone.handle.file_ref(gone).await.unwrap();
        let reason = FileMissingReason::Original(problem);
        assert_eq!(
            phone.handle.file_status(&remote).await.unwrap(),
            FileStatus::Missing { device: mac.device_id(), reason }
        );
        std::fs::write(folder.path().join("gone"), b"unplugged").unwrap();
        phone.close().await;
        mac.close().await.unwrap();
    }
}

/// Ana has her Mac keep a store that has files already. Each becomes stored
/// where it is, what waited to be uploaded ends, and the write that waited for
/// the cover is sent.
#[tokio::test]
async fn setup_stores_the_files_that_are_here() {
    let before = before_setup().await;
    before.mac.setup_own_computer_storage(|_| {}).await.unwrap();
    before.assert_stored().await;
}

/// Ana's app is killed during the setup, past its point of no return. Once
/// the store opens and syncs, each file is stored as after a whole setup.
async fn a_setup_cut_partway_stores_the_files(at: coven_base::SetupStop) {
    let mut before = before_setup().await;
    before.mac.test_setup_hook(coven_base::SetupHook::Crash(at));
    before.mac.setup_own_computer_storage(|_| {}).await.unwrap_err();
    before.mac.close().await.unwrap();
    before.mac = before.computer.open().await;
    before.mac.start_sync().await.unwrap();
    synced(&before.mac).await;
    before.assert_stored().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_cut_partway_stores_the_files;
    a_setup_cut_before_its_claim_stores_the_files(coven_base::SetupStop::Claiming);
    a_setup_cut_after_slot_one_landed_stores_the_files(coven_base::SetupStop::Created);
    a_setup_cut_before_it_stored_the_files_stores_them(coven_base::SetupStop::Keeping);
    a_setup_cut_after_it_stored_the_files_keeps_them(coven_base::SetupStop::Committed);
}

/// A setup that is undone leaves each file as it was, on this Mac with its
/// upload queued.
#[tokio::test]
async fn an_undone_setup_leaves_the_files() {
    let before = before_setup().await;
    before.mac.test_setup_hook(coven_base::SetupHook::Crash(coven_base::SetupStop::Checked));
    before.mac.setup_own_computer_storage(|_| {}).await.unwrap_err();
    before.mac.close().await.unwrap();
    let mac = before.computer.open().await;
    assert_eq!(source(&mac, before.song).await, (Some("here".into()), 2));
    let song = mac.file_ref(before.song).await.unwrap();
    assert!(read(&mac, &song).await.unwrap() == music());
    mac.close().await.unwrap();
}
