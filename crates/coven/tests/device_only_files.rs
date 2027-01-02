//! Making cloud files device-only (§17.3): the copies and the one write
//! switching them, the paths refused, what a failing or cancelled call leaves,
//! what other devices drop when the switch arrives, the stored bytes becoming
//! deletion candidates, and two devices making one file device-only at once.
//! Who may is in `device_only_permissions.rs`.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::within;
use coven_storage::ObjectPath;
use coven_storage::Storage;
use std::path::Path;

#[path = "support/device_only.rs"]
mod device_only;
use device_only::{household, import, names, path, stage};

/// Where a read on `device` takes `file`'s bytes from, as the app's SQL
/// reads it from `coven_file_reads`: `stored`, `here`, or none (E4).
async fn read_source(device: &Device, file: FileId) -> Option<String> {
    device
        .handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT source FROM coven_file_reads WHERE file=?1",
                [file],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

/// Carol makes two of Ana's tracks local in her music folder. Each copy is
/// whole at its path, one write switches both, and no app row changes. When
/// it reaches Ana's laptop, her pin and cached bytes go, her record of her
/// own original goes and the original stays, and the stored bytes become
/// deletion candidates on her laptop, the uploader. When they go is in
/// `handle_writes_tests.rs` (§17.10).
#[tokio::test]
async fn copies_land_and_every_file_switches_in_one_write() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let one = import(ana, "tracks", "one", originals.path(), vec![1; 100_000]).await;
    let two = import(ana, "tracks", "two", originals.path(), vec![2; 3000]).await;
    network.sync(0).await;
    network.sync(1).await;
    let stored = [ana.handle.file_ref(one).await.unwrap(), ana.handle.file_ref(two).await.unwrap()];
    assert_eq!(read_source(ana, one).await.as_deref(), Some("stored"));
    pin(&ana.handle, &[one]).await.unwrap();
    assert_eq!(
        ana.handle.read_file(&stored[1], &coven::FileLease::for_test().await).await.unwrap(),
        vec![2; 3000]
    );
    assert_eq!(ana.handle.files_pinned(&[one]).await.unwrap(), [Some(true)]);
    assert!(cached(ana) > 0);

    let music = tempfile::tempdir().unwrap();
    let queued = carol.handle.test_queued_writes().await.unwrap().len();
    // Carol's running sync would send the switch, out of her queue, before
    // the test reads it there: her pass waits at its first read, the
    // floor's, before it sends anything. Ana's sync stops meanwhile, so the
    // held read is Carol's.
    ana.stop_sync().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    carol.storage.hold_next_read(ObjectPath::floor(carol.store), entered, released).await;
    move_here(
        &carol.handle,
        music.path(),
        vec![
            (one, path("Album Title/01 First Track.flac")),
            (two, path("Album Title/02 Second Track.flac")),
        ],
    )
    .await
    .unwrap();
    entering.await.unwrap();
    let album = music.path().join("Album Title");
    assert_eq!(
        names(&album),
        ["01 First Track.flac", "02 Second Track.flac"],
        "no temporary name is left"
    );
    let device = carol.handle.device_id();
    for (file, name, bytes) in [
        (one, "01 First Track.flac", vec![1; 100_000]),
        (two, "02 Second Track.flac", vec![2; 3000]),
    ] {
        assert_eq!(std::fs::read(album.join(name)).unwrap(), bytes);
        let local = carol.handle.file_ref(file).await.unwrap();
        assert_eq!(local.place(), FilePlace::DeviceOnly { device });
        assert_eq!(read_source(carol, file).await.as_deref(), Some("here"));
        assert_eq!(carol.handle.user_file(file).await.unwrap().unwrap().path, album.join(name));
        assert_eq!(
            carol.handle.read_file(&local, &coven::FileLease::for_test().await).await.unwrap(),
            bytes
        );
    }
    let writes = carol.handle.test_queued_writes().await.unwrap();
    assert_eq!(writes.len(), queued + 1, "one write switches both files");
    let changed: Vec<&str> = writes[queued]
        .parts
        .iter()
        .flat_map(|part| &part.rows)
        .map(|row| row.row.table.as_str())
        .collect();
    assert_eq!(changed, ["coven_files", "coven_files"], "no app row changes");
    release.send(()).unwrap();
    ana.handle.start_sync().await.unwrap();

    network.sync(1).await;
    network.sync(0).await;
    for file in [one, two] {
        let elsewhere = ana.handle.file_ref(file).await.unwrap();
        assert_eq!(elsewhere.place(), FilePlace::DeviceOnly { device });
        assert!(matches!(
            ana.handle.read_file(&elsewhere, &coven::FileLease::for_test().await).await,
            Err(FileReadError::DeviceOnly { .. })
        ));
        assert_eq!(read_source(ana, file).await, None);
        assert_eq!(ana.handle.user_file(file).await.unwrap(), None);
    }
    assert_eq!(
        std::fs::read(originals.path().join("one")).unwrap(),
        vec![1; 100_000],
        "an original the person gave coven is never touched"
    );
    assert_eq!(ana.handle.files_pinned(&[one, two]).await.unwrap(), [Some(false), Some(false)]);
    assert_eq!(cached(ana), 0, "the switch takes the cached bytes");
    // No record names the stored bytes now: on Ana's laptop, which uploaded
    // them, they are deletion candidates nothing local protects.
    let candidates: Vec<(DeviceId, ObjectId)> = ana
        .handle
        .test_database()
        .file_candidates([ana.handle.device_id()].into())
        .await
        .unwrap()
        .into_iter()
        .filter(|candidate| !candidate.protected)
        .map(|candidate| (candidate.device, candidate.object))
        .collect();
    for file in &stored {
        let FilePlace::Cloud { location, .. } = file.place() else { unreachable!() };
        assert!(candidates.contains(&(location.uploader(), location.object())));
    }
    network.close().await;
}

/// Ana imports a track whose name isn't UTF-8, as Linux allows. Its name
/// travels as the text that shows it, which Carol's app names her copy by:
/// one name, its backslash written as `＼` as on every platform. Each
/// device's SQL shows its own original's path the way `path_text` does.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_name_that_isnt_utf8_travels_as_the_text_that_shows_it() {
    use std::os::unix::ffi::OsStrExt;
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let original = originals.path().join(std::ffi::OsStr::from_bytes(b"Caf\xE9.flac"));
    std::fs::write(&original, b"latin-1 track").unwrap();
    let prepared =
        prepare_user_file(&original, &coven::FileLease::for_test().await, |_| {}).await.unwrap();
    let name = path_text(Path::new(original.file_name().unwrap()));
    assert_eq!(name, r"Caf\xE9.flac");
    let file = ana
        .handle
        .test_staged_write(
            move |batch| Ok(batch.put_user_file("tracks", prepared, Place::Cloud)),
            move |sql, file| {
                sql.execute("INSERT INTO tracks(id,file) VALUES(?1,?2)", (&name, file))?;
                Ok::<_, CovenError>(file)
            },
        )
        .await
        .unwrap();
    wait_for_empty_queue(&ana.handle).await;
    network.sync(0).await;
    network.sync(1).await;
    let shown = |device: &Device| {
        let handle = device.handle.clone();
        async move {
            handle
                .read(|sql| {
                    Ok::<_, CovenError>(sql.query(
                        "SELECT u.path,coven_path_text(u.path) FROM tracks AS t
                         JOIN coven_user_files AS u ON u.file=t.file",
                        [],
                        |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?)),
                    )?)
                })
                .await
                .unwrap()
        }
    };
    assert_eq!(
        shown(ana).await,
        [(original.as_os_str().as_bytes().to_vec(), path_text(&original))]
    );
    let synced: String = carol
        .handle
        .read(|sql| Ok::<_, CovenError>(sql.query_row("SELECT id FROM tracks", [], |r| r.get(0))?))
        .await
        .unwrap();
    let music = tempfile::tempdir().unwrap();
    move_here(&carol.handle, music.path(), vec![(file, RelativePath::new([synced]).unwrap())])
        .await
        .unwrap();
    assert_eq!(names(music.path()), ["Caf＼xE9.flac"]);
    let copy = music.path().join("Caf＼xE9.flac");
    assert_eq!(std::fs::read(&copy).unwrap(), b"latin-1 track");
    assert_eq!(carol.handle.user_file(file).await.unwrap().unwrap().path, copy);
    assert_eq!(
        shown(carol).await,
        [(copy.as_os_str().as_bytes().to_vec(), copy.to_str().unwrap().to_owned())]
    );
    network.close().await;
}

/// A synced name lands as the one rule writes it, alike on every platform:
/// none splits at a `\`, names a stream at a `:` or opens a device. Each
/// copy is recorded as the original at the path written.
#[tokio::test]
async fn each_synced_name_lands_as_a_name_valid_everywhere() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let mut tracks = Vec::new();
    for (synced, local, byte) in [
        (r"Caf\xE9.flac", "Caf＼xE9.flac", 1),
        ("Live: Tokyo.flac", "Live： Tokyo.flac", 2),
        ("CON.flac", "ＣＯＮ.flac", 3),
    ] {
        let file = import(ana, "tracks", local, originals.path(), vec![byte; 300]).await;
        tracks.push((file, synced, local, byte));
    }
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    let album = |name| RelativePath::new(["Artist/Name", "Album Title...", name]).unwrap();
    let files = tracks.iter().map(|&(file, synced, ..)| (file, album(synced)));
    move_here(&carol.handle, music.path(), files.collect()).await.unwrap();
    assert_eq!(names(music.path()), ["Artist／Name"]);
    let folder = music.path().join("Artist／Name").join("Album Title..．");
    let written: Vec<&str> = tracks.iter().map(|&(_, _, local, _)| local).collect();
    assert_eq!(names(&folder), written, "sorted as they are listed");
    for (file, _, local, byte) in tracks {
        assert_eq!(std::fs::read(folder.join(local)).unwrap(), vec![byte; 300]);
        let recorded = carol.handle.user_file(file).await.unwrap().unwrap();
        assert_eq!(recorded.path, folder.join(local));
    }
    network.close().await;
}

/// A path is refused before anything is downloaded: one through a symbolic
/// link below the folder, where something is already, or differing from
/// another only in case, is refused. So is an app file, a file not in the cloud, and one file named
/// twice. The folder is left as it was.
#[tokio::test]
async fn refused_paths_and_files_leave_the_folder_alone() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let track = import(ana, "tracks", "track", originals.path(), vec![5; 700]).await;
    let other = import(ana, "tracks", "other", originals.path(), vec![6; 700]).await;
    let local_path = originals.path().join("local");
    std::fs::write(&local_path, b"on Ana's laptop only").unwrap();
    let prepared =
        prepare_user_file(&local_path, &coven::FileLease::for_test().await, |_| {}).await.unwrap();
    let local = ana
        .handle
        .test_staged_write(
            move |batch| Ok(batch.put_user_file("tracks", prepared, Place::DeviceOnly)),
            move |sql, file| {
                sql.execute("INSERT INTO tracks(id,file) VALUES('local',?1)", [file])?;
                Ok::<_, CovenError>(file)
            },
        )
        .await
        .unwrap();
    let cover = ana
        .handle
        .test_staged_write(
            |batch| Ok::<_, CovenError>(batch.put_file("files", b"cover".to_vec(), Place::Cloud)),
            |sql, file| {
                sql.execute("INSERT INTO covers(id,file) VALUES('cover',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    wait_for_empty_queue(&ana.handle).await;
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    std::fs::write(music.path().join("taken.flac"), b"the person's").unwrap();
    let before = names(music.path());
    let call = |files: Vec<(FileId, RelativePath)>| {
        let handle = carol.handle.clone();
        let folder = music.path().to_owned();
        async move { move_here(&handle, &folder, files).await }
    };
    // What is wrong with a copy's path, and the path its record names.
    let refused = |result: Result<(), NotDownloaded>| match result {
        Err(NotDownloaded::Failed(PendingRecord {
            reason: PendingReason::Copy { path, problem },
            ..
        })) => (path, problem),
        result => panic!("the move: {result:?}"),
    };
    assert_eq!(
        refused(call(vec![(track, path("taken.flac"))]).await),
        (music.path().join("taken.flac"), CopyProblem::Taken)
    );
    assert_eq!(std::fs::read(music.path().join("taken.flac")).unwrap(), b"the person's");
    #[cfg(unix)]
    {
        let elsewhere = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), music.path().join("linked")).unwrap();
        assert_eq!(
            refused(call(vec![(track, path("linked/track.flac"))]).await),
            (music.path().join("linked"), CopyProblem::Link)
        );
        assert!(names(elsewhere.path()).is_empty());
        std::fs::remove_file(music.path().join("linked")).unwrap();
    }
    assert!(matches!(
        call(vec![(cover, path("cover.jpg"))]).await,
        Err(NotDownloaded::Refused(CovenError::Database(DbError::NamespaceKind { namespace, .. })))
            if namespace == "files"
    ));
    assert!(matches!(
        call(vec![(local, path("local.flac"))]).await,
        Err(NotDownloaded::Failed(PendingRecord {
            reason: PendingReason::FileUnavailable(FileMissingReason::NotStored),
            ..
        }))
    ));
    assert!(matches!(
        call(vec![(track, path("a.flac")), (track, path("b.flac"))]).await,
        Err(NotDownloaded::Refused(CovenError::Database(DbError::RepeatedFile { file })))
            if file == track
    ));
    // Two paths that differ only in case are one name on the default macOS
    // and Windows volumes: refused before anything is made, on every volume.
    let clashing = vec![(track, path("Album/Track.flac")), (other, path("album/track.flac"))];
    assert_eq!(refused(call(clashing).await).1, CopyProblem::Clash);
    assert_eq!(names(music.path()), before);
    assert!(matches!(carol.handle.file_ref(track).await.unwrap().place(), FilePlace::Cloud { .. }));
    network.close().await;
}

/// A failed download, or a cancel while one waits for bytes, removes every
/// copy the move made, the ones already whole included, and every folder it
/// made; a folder that was there stays. No file switches.
#[tokio::test]
async fn a_failure_or_cancel_before_the_switch_leaves_nothing() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let one = import(ana, "tracks", "one", originals.path(), vec![6; 2000]).await;
    let two = import(ana, "tracks", "two", originals.path(), vec![7; 200_000]).await;
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    std::fs::create_dir(music.path().join("Existing")).unwrap();
    let files = || {
        vec![(one, path("Existing/New Album/one.flac")), (two, path("Existing/New Album/two.flac"))]
    };
    let unswitched = || async {
        for file in [one, two] {
            assert!(matches!(
                carol.handle.file_ref(file).await.unwrap().place(),
                FilePlace::Cloud { .. }
            ));
            assert_eq!(carol.handle.user_file(file).await.unwrap(), None);
        }
        assert_eq!(names(music.path()), ["Existing"]);
        assert!(names(&music.path().join("Existing")).is_empty());
    };
    // The second track's stored bytes are damaged.
    let damaged = stored_path(carol.store, &carol.handle.file_ref(two).await.unwrap());
    let size = carol.storage.status(&damaged).await.unwrap().unwrap().size;
    let original = carol.storage.read(&damaged).await.unwrap();
    carol.storage.corrupt_byte(&damaged, size as usize - 1).await.unwrap();
    let failed = move_here(&carol.handle, music.path(), files()).await;
    assert!(
        matches!(
            failed,
            Err(NotDownloaded::Failed(PendingRecord {
                reason: PendingReason::Refused(Refusal::Decryption { .. }),
                ..
            }))
        ),
        "{failed:?}"
    );
    let failed_on: Option<FileId> = carol
        .handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT file FROM coven_download_phases",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(failed_on, Some(two));
    unswitched().await;
    carol.storage.delete(&damaged).await.unwrap();
    carol.storage.create(&damaged, &original).await.unwrap();
    // A cancel while the second track's bytes are on their way.
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    carol.storage.hold_body_at(damaged.clone(), 70_000, entered, resumed).await;
    let mut transfers = carol.handle.subscribe_download_transfers();
    carol.handle.make_device_only("move", music.path(), files()).await.unwrap();
    within(entering).await.unwrap().unwrap();
    assert!(carol.handle.write(|sql| sql.cancel_download("move")).await.unwrap());
    within(async {
        while !transfers
            .next()
            .await
            .unwrap()
            .iter()
            .any(|change| matches!(change, TransferChange::Removed { file, .. } if *file == two))
        {
        }
    })
    .await
    .unwrap();
    // The run that held the copies ends before the next download runs.
    pin(&carol.handle, &[one]).await.unwrap();
    unswitched().await;
    // With nothing in the way, the same move finishes.
    move_here(&carol.handle, music.path(), files()).await.unwrap();
    assert_eq!(names(&music.path().join("Existing").join("New Album")), ["one.flac", "two.flac"]);
    network.close().await;
}

/// Ana and Carol make the same tracks device-only at once. Carol's write is
/// the later one, so it wins on both devices. Ana's download lost: her copies
/// stay while a reset may still undo Carol's write (§17.11). Then the copy
/// she didn't touch goes, with the folder coven made for it once empty, and
/// the one she edited meanwhile is hers and stays.
#[tokio::test]
async fn two_devices_at_once_the_later_write_wins_and_the_losing_copy_goes() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let one = import(ana, "tracks", "one", originals.path(), vec![8; 3000]).await;
    let two = import(ana, "tracks", "two", originals.path(), vec![9; 3000]).await;
    let three = import(ana, "tracks", "three", originals.path(), vec![10; 3000]).await;
    network.sync(0).await;
    network.sync(1).await;
    let anas_music = tempfile::tempdir().unwrap();
    move_here(
        &ana.handle,
        anas_music.path(),
        vec![
            (one, path("Album/one.flac")),
            (two, path("Edited/two.flac")),
            (three, path("Edited/three.flac")),
        ],
    )
    .await
    .unwrap();
    network.clock.set(network.clock.now() + std::time::Duration::from_secs(10));
    let carols_music = tempfile::tempdir().unwrap();
    move_here(
        &carol.handle,
        carols_music.path(),
        vec![(one, path("one.flac")), (two, path("two.flac")), (three, path("three.flac"))],
    )
    .await
    .unwrap();
    // Ana edits one of her copies before Carol's switch arrives.
    let edited = anas_music.path().join("Edited").join("two.flac");
    std::fs::write(&edited, b"Ana's edit").unwrap();
    network.sync(0).await;
    network.sync(1).await;
    network.sync(0).await;
    assert_eq!(names(anas_music.path()), ["Album", "Edited"], "a reset may undo Carol's write");
    // Ana's reset captures Carol's write, so no later reset can undo it.
    ana.handle.reset_store().await.unwrap();
    network.sync(0).await;
    network.sync(1).await;
    let winner = carol.handle.device_id();
    for device in [ana, carol] {
        for file in [one, two, three] {
            assert_eq!(
                device.handle.file_ref(file).await.unwrap().place(),
                FilePlace::DeviceOnly { device: winner }
            );
        }
    }
    for file in [one, two, three] {
        assert_eq!(ana.handle.user_file(file).await.unwrap(), None);
    }
    assert_eq!(names(anas_music.path()), ["Edited"]);
    assert_eq!(names(&anas_music.path().join("Edited")), ["two.flac"]);
    assert_eq!(std::fs::read(&edited).unwrap(), b"Ana's edit");
    assert_eq!(names(carols_music.path()), ["one.flac", "three.flac", "two.flac"]);
    assert_eq!(
        carol.handle.user_file(two).await.unwrap().unwrap().path,
        carols_music.path().join("two.flac")
    );
    let read = carol.handle.file_ref(two).await.unwrap();
    assert_eq!(
        carol.handle.read_file(&read, &coven::FileLease::for_test().await).await.unwrap(),
        vec![9; 3000]
    );
    // Ana's switch is lost values of each record, on both devices.
    for device in [ana, carol] {
        let lost = device.handle.lost_values().await.unwrap();
        assert_eq!(lost.len(), 6, "a coordinates and a hash cell of each");
        assert!(lost.iter().all(|value| value.table == "coven_files"
            && matches!(&value.lost, Lost::Cell(cell) if cell.set_by.device == ana.handle.device_id())));
    }
    network.close().await;
}

/// Ana imports a track to keep on her laptop, and her laptop is still
/// downloading it to keep when Carol makes it device-only. Carol's switch
/// arriving ends Ana's request to keep it, and the download that finishes
/// after it keeps nothing: no pin, no cached bytes no record names.
#[tokio::test]
async fn a_switch_ends_a_request_to_keep_the_file_and_the_keeping_in_flight() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let other = import(ana, "tracks", "other", originals.path(), vec![13; 300]).await;
    ana.handle.set_uploads_paused(true).await.unwrap();
    let track = stage(
        ana,
        "kept",
        originals.path(),
        vec![12; 100_000],
        Place::CloudKeptHere,
        |sql, file| {
            sql.execute("INSERT INTO tracks(id,file) VALUES('kept',?1)", [file])?;
            Ok(())
        },
    )
    .await;
    let requests = || async {
        coven_database::FileDatabase::new(ana.handle.test_database().clone())
            .pin_requests()
            .await
            .unwrap()
    };
    let queued = ana.handle.test_database().upload_queue().await.unwrap();
    let location = &queued.uploads[0].location;
    let object = location.path(ana.store);
    // The download keeping it is held after its first read.
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ana.storage.hold_next_read(object, entered, resumed).await;
    let mut downloads = ana.handle.subscribe_download_transfers();
    ana.handle.set_uploads_paused(false).await.unwrap();
    entering.await.unwrap();
    assert_eq!(requests().await[0].file, track);
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    move_here(&carol.handle, music.path(), vec![(track, path("kept.flac"))]).await.unwrap();
    network.sync(1).await;
    network.sync(0).await;
    assert_eq!(
        ana.handle.file_ref(track).await.unwrap().place(),
        FilePlace::DeviceOnly { device: carol.handle.device_id() }
    );
    assert!(requests().await.is_empty(), "the switch ends the request");
    resume.send(()).unwrap();
    // Until the download in flight ends.
    loop {
        let changes = downloads.next().await.unwrap();
        if changes
            .iter()
            .any(|change| matches!(change, TransferChange::Removed { file, .. } if *file == track))
        {
            break;
        }
    }
    // The download's end is not the keeping's: that ends in the write
    // refusing its copy, whose bytes go as it decides. Downloads run one at a
    // time, so the app's own pin waits for it.
    pin(&ana.handle, &[other]).await.unwrap();
    ana.handle.unpin(&[other]).await.unwrap();
    assert_eq!(ana.handle.files_pinned(&[track]).await.unwrap(), [Some(false)]);
    assert_eq!(cached(ana), 0, "the download keeps no bytes no record names");
    assert!(ana
        .handle
        .pending()
        .await
        .unwrap()
        .iter()
        .all(|record| !matches!(record.subject, PendingSubject::Keep { .. })));
    network.close().await;
}

/// Carol asks for a track of Ana's in the write that changes a row of hers,
/// and the track's row goes before its bytes come: no file is left to switch,
/// so the move fails and leaves no copy (§17.3).
#[tokio::test]
async fn a_move_whose_file_goes_meanwhile_fails() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let originals = tempfile::tempdir().unwrap();
    let track = import(ana, "tracks", "one", originals.path(), vec![1; 100_000]).await;
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    let folder = music.path().to_owned();
    let ends = carol.handle.subscribe_download_ends().unwrap();
    carol
        .handle
        .write(move |sql| {
            sql.set_downloads_paused(true)?;
            sql.execute("INSERT INTO covers(id) VALUES('made local')", [])?;
            sql.make_device_only("album", &folder, vec![(track, path("Album/01.flac"))])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    download_reaches(&carol.handle, "album", "waiting", Some("paused")).await;
    carol
        .handle
        .write(|sql| {
            sql.execute("DELETE FROM tracks WHERE id='one'", [])?;
            sql.set_downloads_paused(false)?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let failed = download_ended(ends, "album").await.unwrap_err();
    assert_eq!(failed.reason, PendingReason::FileUnavailable(FileMissingReason::NotStored));
    assert!(names(music.path()).is_empty());
    network.close().await;
}
