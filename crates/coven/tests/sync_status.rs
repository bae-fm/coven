//! The sync state an app shows (§19.1, E5), as a live query of
//! `coven_sync_state` follows it: synced means data and bound files are in
//! storage, a queued bound file names what it waits for, a queued write
//! waits for the next pass, a trailing file never reaches the state and
//! shows what it waits for or its failure as its phase in the upload queue,
//! offline with a bound file or a write queued is offline with unsent
//! changes, a location without credentials is signed out, and the last
//! synced time survives every state and every reopen without going
//! backward.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::within;
use coven_storage::test_utils::{Faults, MemoryRequest, MemoryStorage};
use coven_storage::ObjectPath;
use coven_storage::Storage;
use coven_storage::StorageFailure;
use std::num::NonZeroU64;
use std::time::Duration;

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("covers", RowIdentity::SharedKey)
            .file_column(FileColumn::new("file").bound()),
        SyncedTable::new("photos", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
        SyncedTable::new("notes", RowIdentity::SharedKey),
    ]
}

const SCHEMA: &str = "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY, file TEXT);
    CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);";

/// Ana's Household store on S3.
async fn household() -> Network {
    static MADE: MadeNetwork = MadeNetwork::new();
    let make = || async {
        let migrations = vec![Migration::addition(1, "covers", SCHEMA)];
        (Network::with_schema(CloudProvider::S3, tables(), migrations).await, ())
    };
    MADE.copy(make).await.0
}

async fn state(device: &Device, expected: impl Fn(&SyncState) -> bool) -> SyncStatus {
    device.handle.test_sync_status().wait_for(|status| expected(&status.state)).await
}

/// What each file in the upload queue is doing, oldest first. The app's
/// SQL reads the same phases from `coven_upload_phases` (E4).
async fn phases(device: &Device) -> Vec<UploadPhase> {
    let files = device.handle.uploads().await.unwrap().files;
    let mut given: Vec<(FileId, String, Option<String>)> = files
        .iter()
        .map(|file| {
            let (phase, wait) = match &file.phase {
                UploadPhase::Waiting(wait) => ("waiting", Some(wait.kind().to_owned())),
                UploadPhase::Uploading => ("uploading", None),
                UploadPhase::Stored => ("stored", None),
                UploadPhase::Failed(_) => ("failed", None),
            };
            (file.file, phase.to_owned(), wait)
        })
        .collect();
    given.sort();
    let mut shown: Vec<(FileId, String, Option<String>)> = device
        .handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query(
                "SELECT file,phase,wait FROM coven_upload_phases",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .await
        .unwrap();
    shown.sort();
    assert_eq!(shown, given);
    files.into_iter().map(|file| file.phase).collect()
}

/// Wait until the upload queue is empty: every upload stored its file.
async fn wait_for_uploads(device: &Device) {
    let mut unsent =
        coven_database::test_utils::Followed::new(device.handle.subscribe_unsent_work());
    unsent.wait_for(|work| work.files == 0).await;
}

/// Ana pauses uploads and takes a photo: its row goes out with the photo on
/// her phone only, and she is synced, since a photo is a trailing file that
/// no state names. Her upload queue says why the photo waits. Once she
/// resumes, the photo uploads, and she stays synced (§17.4, §17.9, §19.1).
#[tokio::test]
async fn a_paused_photo_never_holds_the_state_and_waits_in_its_phase() {
    let network = household().await;
    let ana = &network.devices[0];
    ana.handle.set_uploads_paused(true).await.unwrap();
    let photo = stage(ana, "photos", "beach", vec![7; 4096]).await;
    wait_for_sent(&ana.handle).await;
    state(ana, |state| *state == SyncState::Synced).await;
    assert_eq!(phases(ana).await, [UploadPhase::Waiting(TransferWait::Paused)]);
    assert!(!file_stored(ana, photo).await);
    ana.handle.set_uploads_paused(false).await.unwrap();
    wait_for_uploads(ana).await;
    assert!(file_stored(ana, photo).await);
    // The completion is a write, which the next pass sends.
    state(ana, |state| *state == SyncState::Synced).await;
    network.close().await;
}

/// Ben moves files only on unmetered networks. On cellular his photo waits
/// for the metered network, in its phase, while his cover, bound, uploads,
/// and his state is synced once it has; the app reads the same from
/// `coven_network` and `coven_uploads`. Once his phone joins Wi-Fi the photo
/// uploads with no call of his app's (§17.9, §19.1).
#[tokio::test]
async fn a_photo_waits_for_an_unmetered_network_and_a_cover_does_not() {
    let network = household().await;
    let ben = &network.devices[0];
    ben.handle.set_unmetered_only(true).await.unwrap();
    ben.app.join_network(true);
    let photo = stage(ben, "photos", "beach", vec![7; 4096]).await;
    let cover = stage(ben, "covers", "album", vec![8; 4096]).await;
    wait_for_sent(&ben.handle).await;
    // The cover is stored; the photo alone waits in the queue.
    let mut unsent = coven_database::test_utils::Followed::new(ben.handle.subscribe_unsent_work());
    unsent.wait_for(|work| work.files == 1).await;
    assert!(file_stored(ben, cover).await);
    state(ben, |state| *state == SyncState::Synced).await;
    assert_eq!(phases(ben).await, [UploadPhase::Waiting(TransferWait::Metered)]);
    let shown: (bool, bool, bool, bool) = ben
        .handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT n.usable,n.metered,n.unmetered_only,u.metered
                 FROM coven_network AS n, coven_uploads AS u WHERE u.file=?1",
                [photo],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(shown, (true, true, true, true));
    assert_eq!(ben.handle.retry_uploads_now().await.unwrap(), DrainOutcome::Metered);
    ben.app.join_network(false);
    wait_for_uploads(ben).await;
    assert!(file_stored(ben, photo).await);
    // The completion is a write, which the next pass sends.
    state(ben, |state| *state == SyncState::Synced).await;
    network.close().await;
}

/// Ben's phone stops answering what its network is after his store opened:
/// it may be cellular, so his photo waits as it would on a metered network,
/// in its phase, and `coven_network` says it can't tell. Once the phone
/// answers again, unmetered, the photo uploads (§6.7, §17.9).
#[tokio::test]
async fn a_photo_waits_while_coven_cannot_tell_the_network() {
    let network = household().await;
    let ben = &network.devices[0];
    ben.handle.set_unmetered_only(true).await.unwrap();
    ben.app.network_cannot_tell();
    let photo = stage(ben, "photos", "beach", vec![7; 4096]).await;
    wait_for_sent(&ben.handle).await;
    state(ben, |state| *state == SyncState::Synced).await;
    assert_eq!(phases(ben).await, [UploadPhase::Waiting(TransferWait::Metered)]);
    let shown: (Option<bool>, bool) = ben
        .handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT usable,metered FROM coven_network",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(shown, (None, true));
    ben.app.set_network_metered(false);
    wait_for_uploads(ben).await;
    assert!(file_stored(ben, photo).await);
    network.close().await;
}

/// A cover is bound, so the pause doesn't hold it. While sync is stopped it
/// waits on that; once a server error fails its upload, it waits on its own
/// backoff, paused or not, and the error names nothing of its own (§17.4,
/// §6.7).
#[tokio::test]
async fn a_bound_file_waits_on_its_retry_while_uploads_are_paused() {
    let network = household().await;
    let ana = &network.devices[0];
    ana.handle.stop_sync().await.unwrap();
    ana.handle.set_uploads_paused(true).await.unwrap();
    let cover = stage(ana, "covers", "album", vec![6; 4096]).await;
    state(ana, |state| *state == SyncState::WaitingToSync(SyncWait::NotSyncing)).await;
    let mut faults = Faults::none();
    faults.create_failures.insert(upload_path(ana, cover).await, (StorageFailure::Network, 503));
    ana.storage.set_faults(faults).await;
    ana.handle.start_sync().await.unwrap();
    let waiting =
        state(ana, |state| matches!(state, SyncState::WaitingToSync(SyncWait::Retrying { .. })))
            .await;
    let SyncState::WaitingToSync(SyncWait::Retrying { at }) = waiting.state else {
        unreachable!("waited for a retry")
    };
    assert!(at > network.clock.now(), "it retries after its backoff: {at:?}");
    ana.storage.set_faults(Faults::none()).await;
    // The pause doesn't hold the cover, so the retry tries it, whenever it
    // is asked: before or after the run that found the cover waiting ends.
    assert_eq!(
        ana.handle.retry_uploads_now().await.unwrap(),
        DrainOutcome::Drained { uploaded: 1 }
    );
    assert!(file_stored(ana, cover).await);
    state(ana, |state| *state == SyncState::Synced).await;
    network.close().await;
}

/// With sync running, a test refuses exactly one file upload: the photo's
/// first attempt is refused and its next stores it, with no fault left to
/// clear, while every request of the passes beside it goes through.
#[tokio::test]
async fn one_refused_file_upload_leaves_the_passes_alone() {
    let network = household().await;
    let ana = &network.devices[0];
    let before = ana.storage.request_trace().len();
    ana.storage
        .set_faults(Faults {
            refuse_file_uploads: 1,
            failure: StorageFailure::Network,
            response: Some(500),
            ..Faults::none()
        })
        .await;
    let photo = stage(ana, "photos", "beach", vec![7; 4096]).await;
    // The refused upload's backoff passes as the test moves the clock to
    // its end.
    network.end_wait(upload_wait(&ana.handle, photo, |_| true).await);
    wait_for_uploads(ana).await;
    assert!(file_stored(ana, photo).await);
    // The completion is a write, which the next pass sends.
    state(ana, |state| *state == SyncState::Synced).await;
    let file = ana.handle.file_ref(photo).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else { unreachable!("stored") };
    let path = location.path(ana.store);
    let creates = ana.storage.request_trace()[before..]
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Create(created) if *created == path))
        .count();
    assert_eq!(creates, 2, "one refused create, then the one that stored it");
    network.assert_moved_only_by_the_test();
    network.close().await;
}

/// Dan's track sits on a drive he unplugs before it uploads: his state stays
/// synced, since a track is a trailing file, and the track's phase is failed,
/// naming its move's record, while the track is gone. Once the drive is back
/// and the track uploads, his queue is empty (§17.3, §17.9, §19.1).
#[tokio::test]
async fn a_missing_original_fails_its_phase_not_the_state_until_it_uploads() {
    let network = household().await;
    let dan = &network.devices[0];
    let drive = tempfile::tempdir().unwrap();
    let path = drive.path().join("track.flac");
    std::fs::write(&path, vec![9; 4096]).unwrap();
    let prepared =
        prepare_user_file(&path, &coven::FileLease::for_test().await, |_| {}).await.unwrap();
    dan.handle.set_uploads_paused(true).await.unwrap();
    let track = dan
        .handle
        .test_staged_write(
            move |batch| Ok(batch.put_user_file("tracks", prepared, Place::Cloud)),
            move |sql, track| {
                sql.execute("INSERT INTO photos(id,file) VALUES('track',?1)", [track])?;
                Ok::<_, CovenError>(track)
            },
        )
        .await
        .unwrap();
    let aside = drive.path().join("unplugged");
    std::fs::rename(&path, &aside).unwrap();
    dan.handle.set_uploads_paused(false).await.unwrap();
    upload_wait(&dan.handle, track, |_| true).await;
    state(dan, |state| *state == SyncState::Synced).await;
    let shown = phases(dan).await;
    let [UploadPhase::Failed(record)] = shown.as_slice() else {
        panic!("the move's record fails the track's phase: {shown:?}");
    };
    assert!(matches!(record.subject, PendingSubject::Move { .. }), "{record:?}");
    assert_eq!(
        record.reason,
        PendingReason::Original { path: path.clone(), failure: FileSourceFailure::Missing }
    );
    std::fs::rename(&aside, &path).unwrap();
    dan.handle.retry_uploads_now().await.unwrap();
    wait_for_uploads(dan).await;
    // The completion is a write, which the next pass sends.
    state(dan, |state| *state == SyncState::Synced).await;
    network.close().await;
}

/// Ben's phone loses its network: his state is offline. He takes a photo,
/// and his state is offline with unsent changes, with no pass reaching
/// storage; the last synced time stays where it was (§19.1).
#[tokio::test]
async fn a_photo_taken_offline_shows_unsent_changes() {
    let network = household().await;
    let ben = &network.devices[0];
    let synced = ben.handle.sync_status().await.unwrap().last_synced;
    assert!(synced.is_some(), "setup and its passes synced");
    ben.storage
        .set_faults(Faults {
            fail_next: usize::MAX,
            failure: StorageFailure::Network,
            response: None,
            ..Faults::none()
        })
        .await;
    network.clock.set(network.clock.now() + Duration::from_secs(1));
    let answer = ben.handle.retry_now().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::Failed(PassFailure::Offline { .. })), "{answer:?}");
    let offline = state(ben, |state| matches!(state, SyncState::Offline(_))).await;
    assert_eq!(offline.last_synced, synced);
    stage(ben, "photos", "train", vec![3; 4096]).await;
    let unsent = state(ben, |state| matches!(state, SyncState::OfflineWithUnsentChanges(_))).await;
    assert_eq!(unsent.last_synced, synced);
    network.close().await;
}

/// A provider that answers every request with a server error fails Ben's pass
/// with an answer, not with silence: his state is waiting to sync, retrying
/// at the sync scope's backoff, never failed and never offline. A pass the
/// provider never answers is offline, as before (§6.7, §19.1).
#[tokio::test]
async fn a_server_error_on_a_pass_waits_to_sync_and_no_answer_is_offline() {
    let network = household().await;
    let ben = &network.devices[0];
    let failing = |response| Faults {
        fail_next: usize::MAX,
        failure: StorageFailure::Network,
        response,
        ..Faults::none()
    };
    ben.storage.set_faults(failing(Some(503))).await;
    network.clock.set(network.clock.now() + Duration::from_secs(1));
    let answer = ben.handle.retry_now().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::Failed(_)), "{answer:?}");
    let waiting =
        state(ben, |state| matches!(state, SyncState::WaitingToSync(SyncWait::Retrying { .. })))
            .await;
    let SyncState::WaitingToSync(SyncWait::Retrying { at }) = waiting.state else {
        unreachable!("waited for a retry")
    };
    assert!(at > network.clock.now(), "it retries after its backoff: {at:?}");
    ben.storage.set_faults(failing(None)).await;
    network.clock.set(at);
    let answer = ben.handle.retry_now().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::Failed(PassFailure::Offline { .. })), "{answer:?}");
    state(ben, |state| matches!(state, SyncState::Offline(_))).await;
    network.close().await;
}

/// A store with no storage set up is not synced from its first value. One
/// whose credentials are gone from the keychain is signed out from its
/// first value on reopening, naming its provider with no cause, and keeps
/// the last synced time, which a clock set back never moves back (§19.1).
#[tokio::test]
async fn the_first_value_is_the_state_and_the_last_synced_time_is_kept() {
    let app_dir = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(app_dir.path().into());
    let directory = closed_store(&app).await;
    let alone = app
        .builder()
        .synced_tables(tables())
        .migrations(vec![Migration::addition(1, "covers", SCHEMA)])
        .open(directory.id(), |_| ())
        .await
        .unwrap();
    assert_eq!(
        alone.test_sync_status().next().await,
        SyncStatus { state: SyncState::NotSynced, last_synced: None }
    );
    alone.close().await.unwrap();

    let mut network = household().await;
    let synced = network.devices[0].handle.sync_status().await.unwrap().last_synced;
    network.clock.set(network.clock.now() - Duration::from_secs(500));
    network.pass(0).await;
    assert_eq!(network.devices[0].handle.sync_status().await.unwrap().last_synced, synced);
    let device = &network.devices[0];
    device.handle.close().await.unwrap();
    device.app.lose_storage_credentials(device.store).unwrap();
    let reopened = network.reopen(device).open(device.store, |_| ()).await.unwrap();
    assert_eq!(
        reopened.test_sync_status().next().await,
        SyncStatus {
            state: SyncState::SignedOut { provider: CloudProvider::S3, cause: None },
            last_synced: synced,
        }
    );
    network.devices[0].handle = reopened;
    network.close().await;
}

/// Dan writes a note before he sets up storage. Once setup finishes, the note
/// is next in line for the first pass, here held before its first request, so
/// the state says syncing, sending, and never synced with the note only on his
/// device. Once that pass sends it, he is synced (§19.1).
#[tokio::test]
async fn a_write_before_setup_is_sending_until_the_first_pass_sends_it() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let storage = std::sync::Arc::new(MemoryStorage::builder().build().unwrap());
    let directory = closed_store(&app).await;
    let dan = app
        .builder()
        .storage_connector(storage.clone())
        .synced_tables(tables())
        .migrations(vec![Migration::addition(1, "covers", SCHEMA)])
        .open(directory.id(), |_| ())
        .await
        .unwrap();
    dan.write(|sql| {
        sql.execute("INSERT INTO notes(id,title) VALUES('milk','Buy milk')", [])?;
        Ok::<_, CovenError>(())
    })
    .await
    .unwrap();
    // Setup claims slot 1 and its key copy at slot 2; the first pass after
    // it begins by reading slot 3.
    let next = ObjectPath::slot(directory.id(), NonZeroU64::new(3).unwrap());
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    storage.hold_next_request_of(MemoryRequest::Read(next, None), started, resumed).await;
    dan.setup_s3_storage(
        storage.config(),
        "member-key".into(),
        SecretText::new("secret".into()),
        |_| {},
    )
    .await
    .unwrap();
    held.await.unwrap();
    assert_eq!(dan.sync_status().await.unwrap().state, SyncState::Syncing(SyncActivity::Sending));
    assert_eq!(dan.unsent_work().await.unwrap().writes, 1);
    resume.send(()).unwrap();
    dan.test_sync_status().wait_for(|status| status.state == SyncState::Synced).await;
    assert_eq!(dan.unsent_work().await.unwrap().writes, 0);
    dan.close().await.unwrap();
}

/// Dan's phone, newly set up, sends one note. Its progress is unknown while
/// its first pass reads, then counts the bytes of the slot it claims, and is
/// over once the pass ends (§19.1).
#[tokio::test]
async fn a_pass_reports_the_bytes_of_the_slot_it_claims() {
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let storage = std::sync::Arc::new(MemoryStorage::builder().build().unwrap());
    let directory = closed_store(&app).await;
    let dan = app
        .builder()
        .storage_connector(storage.clone())
        .synced_tables(tables())
        .migrations(vec![Migration::addition(1, "covers", SCHEMA)])
        .open(directory.id(), |_| ())
        .await
        .unwrap();
    dan.write(|sql| {
        sql.execute("INSERT INTO notes(id,title) VALUES('milk','Buy milk')", [])?;
        Ok::<_, CovenError>(())
    })
    .await
    .unwrap();
    // The first pass after setup begins by reading slot 3.
    let next = ObjectPath::slot(directory.id(), NonZeroU64::new(3).unwrap());
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    storage.hold_next_request_of(MemoryRequest::Read(next, None), started, resumed).await;
    dan.setup_s3_storage(
        storage.config(),
        "member-key".into(),
        SecretText::new("secret".into()),
        |_| {},
    )
    .await
    .unwrap();
    let mut watch = dan.subscribe_pass_progress();
    let creations = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    within(async {
        held.await.unwrap();
        assert_eq!(watch.next().await, Some(None));
        storage.gate_creations(creations.clone()).await;
        resume.send(()).unwrap();
        loop {
            if let Some(PassProgress::Sending(sent)) = watch.next().await.unwrap() {
                assert!(sent.bytes_total > 0);
                if sent.bytes_transferred == sent.bytes_total {
                    break;
                }
            }
        }
        creations.add_permits(1000);
        while watch.next().await.unwrap().is_some() {}
    })
    .await
    .expect("the pass reports the slot it claims and ends");
    dan.close().await.unwrap();
}

/// Ana removes Ben's device while his phone is stopped, and he keeps writing:
/// two writes wait in his send queue. His next pass applies the removal, and
/// his state says an admin removed his device and that two writes were never
/// sent; the queue still holds them (§14.1, §19.1).
#[tokio::test]
async fn a_removed_device_names_its_removal_and_what_it_never_sent() {
    let network = Network::new(2).await;
    let (ana, ben) = (&network.devices[0], &network.devices[1]);
    ben.stop_sync().await;
    for id in ["a", "b"] {
        ben.handle
            .write(move |sql| {
                sql.execute("INSERT INTO parents(id,label,value) VALUES(?1,?1,1)", [id])?;
                Ok::<_, CovenError>(())
            })
            .await
            .unwrap();
    }
    let (removal, _) = ana.handle.remove_device(ben.handle.device_id()).await.unwrap();
    landed(&ana.handle, removal).await;
    ben.handle.start_sync().await.unwrap();
    let removed = state(ben, |state| matches!(state, SyncState::Removed { .. })).await;
    assert_eq!(
        removed.state,
        SyncState::Removed { removal: Removal::Device, unsent: UnsentWork { writes: 2, files: 0 } }
    );
    assert_eq!(ben.handle.unsent_work().await.unwrap().writes, 2);
    network.close().await;
}

/// The state's row in `coven_sync_state`, as an app's SQL reads it: its
/// kind, when sync last finished, the pending record that names it, and the
/// whole state.
type ShownRow = (String, Option<i64>, Option<i64>, SyncState);

/// Follow `coven_sync_state`'s row with a live query, as an app does.
fn follow_row(device: &Device) -> coven_database::test_utils::Followed<ShownRow, CovenError> {
    coven_database::test_utils::Followed::new(
        device.handle.subscribe(
            coven_database::test_utils::LiveSql::of(
                "SELECT state,last_synced,pending,detail FROM coven_sync_state",
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .one(),
        ),
    )
}

/// When storage fails a whole pass with a failure that names a state,
/// `coven_sync_state` shows that state: its kind, the pass as its cause, no
/// pending record, and the last synced time the status row keeps (§19.1).
async fn the_view_shows_the_state_a_pass_failure_names(failure: StorageFailure, kind: &str) {
    let network = household().await;
    let ben = &network.devices[0];
    let mut shown = follow_row(ben);
    shown.wait_for(|row| row.0 == "synced").await;
    ben.storage
        .set_faults(Faults { fail_next: 1, failure, response: Some(403), ..Faults::none() })
        .await;
    ben.handle.sync_now();
    let (state, last_synced, pending, detail) = shown.wait_for(|row| row.0 == kind).await;
    assert_eq!(state, kind);
    assert_eq!(pending, None, "{failure:?}");
    let cause = match &detail {
        SyncState::SignedOut { cause, .. } => cause.clone(),
        SyncState::NoAccess(cause)
        | SyncState::StorageFull(cause)
        | SyncState::FolderMissing(cause)
        | SyncState::ClockWrong(cause) => Some(cause.clone()),
        other => panic!("{failure:?} shows {other:?}"),
    };
    assert!(
        matches!(
            cause,
            Some(SyncCause::Pass(LastPass::Failed { failure: StatusFailure::Storage(named), .. }))
                if named == failure
        ),
        "{failure:?}: {detail:?}"
    );
    let status = ben.handle.sync_status().await.unwrap();
    assert_eq!(status.state, detail);
    assert_eq!(
        status.last_synced,
        last_synced.map(|millis| std::time::UNIX_EPOCH + Duration::from_millis(millis as u64))
    );
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    the_view_shows_the_state_a_pass_failure_names;
    the_view_shows_signed_out_when_a_pass_fails_with_it(
        StorageFailure::Authentication,
        "signed_out"
    );
    the_view_shows_no_access_when_a_pass_fails_with_it(
        StorageFailure::PermissionDenied,
        "no_access"
    );
    the_view_shows_storage_full_when_a_pass_fails_with_it(
        StorageFailure::QuotaExceeded,
        "storage_full"
    );
    the_view_shows_folder_missing_when_a_pass_fails_with_it(
        StorageFailure::ContainerNotFound,
        "folder_missing"
    );
    the_view_shows_clock_wrong_when_a_pass_fails_with_it(StorageFailure::ClockSkew, "clock_wrong");
}

/// Storage refuses Ana's cover, a bound file, with a permission error: the
/// upload's pending record names no access, and `coven_sync_state.pending`
/// gives the record's position, which a join to `coven_pending` reads
/// (§19.1).
#[tokio::test]
async fn the_view_names_the_pending_record_behind_its_state() {
    let network = household().await;
    let ana = &network.devices[0];
    ana.handle.stop_sync().await.unwrap();
    let cover = stage(ana, "covers", "album", vec![6; 4096]).await;
    let mut faults = Faults::none();
    faults
        .create_failures
        .insert(upload_path(ana, cover).await, (StorageFailure::PermissionDenied, 403));
    ana.storage.set_faults(faults).await;
    ana.handle.start_sync().await.unwrap();
    let mut shown = follow_row(ana);
    let (_, _, pending, detail) = shown.wait_for(|row| row.0 == "no_access").await;
    let SyncState::NoAccess(SyncCause::Pending(record)) = &detail else {
        panic!("the cover's record names no access: {detail:?}");
    };
    assert!(matches!(record.subject, PendingSubject::Upload { .. }), "{record:?}");
    let joined: (i64, String) = ana
        .handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT p.position,p.subject_kind FROM coven_sync_state AS s
                 JOIN coven_pending AS p ON p.position=s.pending",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!((Some(joined.0), joined.1.as_str()), (pending, "upload"));
    network.close().await;
}

/// A read-only handle reads the sync state, the upload phases and the
/// facts they come from, as the writer does. The sync it shows is its own,
/// and it runs none: while Ana's writer syncs, her reader shows sync not
/// running, with the location its open read from the settings file and the
/// keychain, and the last pass the writer recorded (E4, E5).
#[tokio::test]
async fn a_read_only_handle_reads_the_sync_state_of_its_own_handle() {
    let network = household().await;
    let device = &network.devices[0];
    state(device, |state| *state == SyncState::Synced).await;
    let reader = network.reopen(device).open_read_only(device.store).await.unwrap();
    let read = |statement: &'static str| {
        reader.read(move |sql| {
            Ok::<_, CovenError>(sql.query(statement, [], |row| row.get::<_, String>(0))?)
        })
    };
    assert_eq!(read("SELECT state FROM coven_sync_state").await.unwrap(), ["synced"]);
    assert!(read("SELECT phase FROM coven_upload_phases").await.unwrap().is_empty());
    assert_eq!(read("SELECT effect FROM coven_retry_effect").await.unwrap(), ["not_syncing"]);
    assert_eq!(read("SELECT provider FROM coven_sync_status").await.unwrap(), ["S3"]);
    let writer: String = device
        .handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT effect FROM coven_retry_effect",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(writer, "pass");
    reader.close().await.unwrap();
    network.close().await;
}
