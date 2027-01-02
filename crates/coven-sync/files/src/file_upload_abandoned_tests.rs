//! An upload no file waits for any more has its provider session aborted
//! before it retires (§17.9), and `sessions` runs the worker's provider
//! sessions against the storage model.

use super::*;
use coven_foundation::clock::{Clock, FixedClock};
use coven_storage::{test_utils::Faults, CloudProvider};

/// A song too large for one request, staged for row `song`, whose first
/// part fails: its upload keeps the provider session it began.
async fn left_in_parts(provider: CloudProvider, clock: &Arc<FixedClock>) -> (Fixture, FileRef) {
    let f = Fixture::with_provider(Provenance::AppProvided, clock.clone(), CHUNK as u64, provider)
        .await;
    // Only the explicit drains below attempt uploads.
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    f.storage.set_faults(Faults { drop_part: true, ..Faults::none() }).await;
    let song = f.attach("files", "song", vec![7; CHUNK * 3]).await;
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.upload_of(&song).await.unwrap().session.is_some(), "{provider:?}");
    assert_eq!(f.storage.unfinished_uploads().await.len(), 1, "{provider:?}");
    (f, song)
}

async fn delete_song(f: &Fixture) {
    f.database
        .write(|sql| {
            sql.execute("DELETE FROM files WHERE id='song'", [])?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Ana deletes the song while its upload holds a provider session. The
/// worker's next run, once the failed part's wait has passed, aborts the
/// session and then retires the upload, on every provider: retiring it
/// alone would leave the parts at the provider for good (§17.9).
async fn retiring_aborts_the_session_first(provider: CloudProvider) {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let (f, _) = left_in_parts(provider, &clock).await;
    delete_song(&f).await;
    clock.set(clock.now() + Duration::from_secs(60));
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.storage.unfinished_uploads().await.is_empty(), "{provider:?}");
    assert!(f.files.inner.database.all_uploads().await.unwrap().is_empty(), "{provider:?}");
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    retiring_aborts_the_session_first;
    retiring_an_s3_upload_aborts_its_session_first(CloudProvider::S3);
    retiring_a_dropbox_upload_aborts_its_session_first(CloudProvider::Dropbox);
    retiring_a_onedrive_upload_aborts_its_session_first(CloudProvider::OneDrive);
    retiring_a_cloudkit_upload_aborts_its_session_first(CloudProvider::CloudKit);
}

/// The abort fails. The upload stays queued, its session still recorded,
/// and the failure is the song's pending record. The run after its wait
/// aborts the session and retires the upload, and the record goes with it.
#[tokio::test]
async fn a_failed_abort_keeps_the_upload_until_its_retry_aborts_it() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let (f, song) = left_in_parts(CloudProvider::Dropbox, &clock).await;
    let subject = f.upload_subject(&song).await;
    let reason = |f: &Fixture| {
        let subject = subject.clone();
        let database = f.database.clone();
        async move {
            database
                .pending::<coven_sync_base::PendingRecord>()
                .await
                .unwrap()
                .into_iter()
                .find(|record| record.subject == subject)
                .map(|record| record.reason)
        }
    };
    delete_song(&f).await;
    clock.set(clock.now() + Duration::from_secs(60));
    f.storage.set_faults(Faults { abort_failures: 1, ..Faults::none() }).await;
    f.files.inner.drain_uploads().await.unwrap();
    assert_eq!(f.storage.unfinished_uploads().await.len(), 1);
    let left = f.files.inner.database.all_uploads().await.unwrap();
    assert!(left.len() == 1 && left[0].session.is_some());
    assert!(matches!(
        reason(&f).await,
        Some(coven_sync_base::PendingReason::Storage {
            failure: coven_storage::StorageFailure::Network,
            ..
        })
    ));
    let wait = left[0].retry.as_ref().unwrap().wait;
    f.files.inner.drain_uploads().await.unwrap();
    assert_eq!(f.storage.unfinished_uploads().await.len(), 1, "it waits out its retry");
    clock.set(clock.now() + wait);
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.storage.unfinished_uploads().await.is_empty());
    assert!(f.files.inner.database.all_uploads().await.unwrap().is_empty());
    assert_eq!(reason(&f).await, None);
    f.close().await;
}

/// An abandoned upload's recorded session does not read. That is the
/// upload's failure, as a failed abort is: the run goes on, and the song's
/// pending record says why, instead of every run failing before any upload
/// starts.
#[tokio::test]
async fn an_abandoned_session_that_does_not_read_is_that_uploads_failure() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let (f, song) = left_in_parts(CloudProvider::Dropbox, &clock).await;
    let subject = f.upload_subject(&song).await;
    let upload = f.upload_of(&song).await.unwrap();
    f.files
        .inner
        .database
        .record_session(
            upload.id,
            coven_crypto::SecretBytes::new(b"not a session".to_vec()),
            coven_database::UploadProgress { bytes_confirmed: 0, bytes_total: upload.bytes_total },
        )
        .await
        .unwrap();
    delete_song(&f).await;
    clock.set(clock.now() + Duration::from_secs(60));
    f.files.inner.drain_uploads().await.unwrap();
    let records = f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(records.iter().any(|record| record.subject == subject), "{records:?}");
    f.close().await;
}

/// With no storage connected, an upload whose session needs aborting stays
/// queued, while one without a session retires (§17.9).
#[tokio::test]
async fn without_storage_only_an_upload_with_no_session_retires() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let (f, _) = left_in_parts(CloudProvider::Dropbox, &clock).await;
    f.storage.set_faults(Faults { fail_next: 1, ..Faults::none() }).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    f.files.inner.drain_uploads().await.unwrap();
    f.database
        .write(|sql| {
            sql.execute("DELETE FROM files", [])?;
            Ok(())
        })
        .await
        .unwrap();
    f.files.set_storage(None, async { Ok(()) }).await.unwrap();
    f.files.inner.drain_uploads().await.unwrap_err();
    let left = f.files.inner.database.all_uploads().await.unwrap();
    assert!(left.len() == 1 && left[0].session.is_some());
    assert_eq!(f.storage.unfinished_uploads().await.len(), 1);
    f.close().await;
}

/// A song's upload records the plan of its session, and the first part starts
/// the session at the provider, but the reply is lost, or the device stops
/// before recording the session it started: the provider holds a session no
/// record names. The upload's next attempt aborts every session at the plan's
/// place before starting another, and so does the abort of an upload no file
/// waits for any more (§17.9, Appendix E.10).
async fn a_session_no_record_names_is_ended(cut: &str, deleted: bool) {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let mut f = Fixture::with_provider(
        Provenance::AppProvided,
        clock.clone(),
        CHUNK as u64,
        CloudProvider::S3,
    )
    .await;
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    let song = f.attach("files", "song", vec![7; CHUNK * 3]).await;
    f.connect_as(f.location(&song).await.uploader()).await;
    if cut == "reply" {
        f.storage.set_faults(Faults { lose_initiation_reply: true, ..Faults::none() }).await;
        f.files.inner.drain_uploads().await.unwrap();
    } else {
        f.storage.gate_parts(Arc::new(tokio::sync::Semaphore::new(0))).await;
        let mut requests = f.storage.subscribe_requests();
        let inner = f.files.inner.clone();
        let task = tokio::spawn(async move { inner.drain_uploads().await });
        tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
            while f.storage.unfinished_uploads().await.is_empty() {
                requests.changed().await.unwrap();
            }
        })
        .await
        .expect("the first part starts the session");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        f.reopen().await;
        f.files.stop_background_for_counts().await;
        f.set_uploads_paused(false).await;
        let open = tokio::sync::Semaphore::MAX_PERMITS;
        f.storage.gate_parts(Arc::new(tokio::sync::Semaphore::new(open))).await;
    }
    let what = format!("{cut}, deleted: {deleted}");
    assert!(f.upload_of(&song).await.unwrap().session.is_some(), "{what}");
    assert_eq!(f.storage.unfinished_uploads().await.len(), 1, "{what}");
    if deleted {
        delete_song(&f).await;
    }
    clock.set(clock.now() + Duration::from_secs(600));
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, f.files.inner.drain_uploads())
        .await
        .expect("the run ends")
        .unwrap();
    assert!(f.storage.unfinished_uploads().await.is_empty(), "{what}");
    assert!(f.files.inner.database.all_uploads().await.unwrap().is_empty(), "{what}");
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_session_no_record_names_is_ended;
    the_next_attempt_ends_a_session_whose_reply_was_lost("reply", false);
    the_next_attempt_ends_a_session_left_by_a_stop("stop", false);
    retiring_ends_a_session_whose_reply_was_lost("reply", true);
    retiring_ends_a_session_left_by_a_stop("stop", true);
}

/// The upload worker's provider sessions against the storage model's
/// `UploadSession` (§17.9): a file in three parts, through runs that meet a
/// lost reply to a session's start or a part, a dropped part, a crash, an
/// expired session, a lost completion reply, failures of each retry class, a
/// pause before the first part and a refused start, and the abort of a
/// session no file waits for any more. Each case runs at the device's own
/// place, and at one the in-memory provider treats as shared, as a slot is.
mod sessions {
    use super::{Fixture, CHUNK};
    use coven_database::{FileLocation, FilePlace, FileRef, Provenance};
    use coven_foundation::clock::{Clock, FixedClock, HANG_GUARD};
    use coven_storage::{test_utils::Faults, Storage, StorageFailure, UploadSession};
    use serde_json::{json, Value};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    /// A photo whose encrypted bytes take three of the fixture's parts.
    fn photo() -> Vec<u8> {
        (0..150 * 1024).map(|i| (i % 251) as u8).collect()
    }

    const PARTS: u64 = 3;

    /// The provider parts these confirmed bytes fill.
    fn parts(bytes: u64) -> u64 {
        bytes.div_ceil(CHUNK as u64)
    }

    /// A storage failure of each class (api.md E5).
    fn failure_of(class: &str) -> StorageFailure {
        match class {
            "automatic" => StorageFailure::Network,
            "appAction" => StorageFailure::PermissionDenied,
            "never" => StorageFailure::InvalidPath,
            other => panic!("unknown class {other}"),
        }
    }

    fn run(retry: bool, fault: Value) -> Value {
        json!({"op": "run", "retry": retry, "fault": fault})
    }
    fn plain() -> Value {
        run(false, json!({"kind": "none"}))
    }
    fn retried() -> Value {
        run(true, json!({"kind": "none"}))
    }
    fn after(parts: u64, then: &str) -> Value {
        run(false, json!({"kind": "parts", "parts": parts, "then": then}))
    }
    fn failing(class: &str) -> Value {
        run(false, json!({"kind": "fail", "class": class}))
    }
    fn expiring() -> Value {
        run(false, json!({"kind": "expire"}))
    }
    fn losing_begin() -> Value {
        run(false, json!({"kind": "lose_begin"}))
    }
    fn losing_completion() -> Value {
        run(false, json!({"kind": "lose_completion"}))
    }
    /// The app pauses uploads as the run records its plan; only for a run
    /// whose first request records or sweeps a plan.
    fn pausing() -> Value {
        run(false, json!({"kind": "pause"}))
    }
    /// Sync falls behind as the run's start of a planned session waits to go
    /// out: the publication gate refuses it, having sent nothing. A catch-up
    /// wait has no delay of its own; the model's automatic class waits one,
    /// so each case lets it pass before the next run.
    fn refusing() -> Value {
        run(false, json!({"kind": "refuse", "class": "automatic"}))
    }
    /// A new key comes while the run's failing request is out, so the run
    /// finds the upload due and tries it again.
    fn failing_across_a_new_key(class: &str) -> Value {
        json!({"op": "run_across_change", "class": class})
    }
    fn event(op: &str) -> Value {
        json!({"op": op})
    }
    fn elapse() -> Value {
        event("elapse")
    }

    /// One device with the photo queued, its upload worker run only by the
    /// test, and the provider's parts held at a gate each run sets.
    struct Device {
        f: Fixture,
        clock: Arc<FixedClock>,
        file: FileRef,
        location: FileLocation,
        owned: bool,
    }

    impl Device {
        /// `owned`: the connection writes for the photo's device, so its
        /// path is in the connection's own folder; otherwise the in-memory
        /// provider treats the path as shared (Appendix E.10).
        async fn new(owned: bool) -> Self {
            let clock =
                Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
            let mut f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
            f.files.stop_background_for_counts().await;
            f.set_uploads_paused(false).await;
            let file = f.attach("files", "photo", photo()).await;
            let location = f.location(&file).await;
            if owned {
                f.connect_as(location.uploader()).await;
            }
            let item = f.files.inner.database.uploads().await.unwrap().remove(0);
            assert_eq!(parts(item.bytes_total), PARTS);
            Self { f, clock, file, location, owned }
        }

        /// The process stops and the store opens again.
        async fn reopen(&mut self) {
            self.f.reopen().await;
            self.f.files.stop_background_for_counts().await;
            self.f.set_uploads_paused(false).await;
        }

        /// Part requests the provider has been asked for so far.
        fn part_requests(&self) -> usize {
            self.f
                .storage
                .request_trace()
                .iter()
                .filter(|request| {
                    matches!(
                        request,
                        coven_storage::test_utils::MemoryRequest::Other("upload_part")
                    )
                })
                .count()
        }

        /// One run of the upload worker, meeting `fault`. A fault on the part
        /// after `k` confirmed ones acts once that part is asked for; a run that
        /// ends first never meets it. A crash stops the run there, and the store
        /// opens again after it either way.
        async fn run(&mut self, retry: bool, fault: &Value) {
            let kind = fault["kind"].as_str().unwrap();
            let storage = self.f.storage.clone();
            match kind {
                "expire" => {
                    storage.set_faults(Faults { expire_uploads: true, ..Faults::none() }).await
                }
                "fail" => {
                    let failure = failure_of(fault["class"].as_str().unwrap());
                    storage.set_faults(Faults { fail_next: 1, failure, ..Faults::none() }).await;
                }
                "lose_begin" => {
                    storage
                        .set_faults(Faults { lose_initiation_reply: true, ..Faults::none() })
                        .await;
                }
                "lose_completion" => {
                    storage
                        .set_faults(Faults { lose_completion_reply: true, ..Faults::none() })
                        .await;
                }
                "pause" => return self.pause_as_planned().await,
                "refuse" => return self.refuse_as_started().await,
                "none" | "parts" => {}
                other => panic!("unknown fault {other}"),
            }
            let allowed = match kind {
                "parts" => fault["parts"].as_u64().unwrap() as usize,
                // As many as any run of three parts can take.
                _ => 1 << 20,
            };
            let gate = Arc::new(tokio::sync::Semaphore::new(allowed));
            storage.gate_parts(gate.clone()).await;
            let before = self.part_requests();
            let mut requests = storage.subscribe_requests();
            let inner = self.f.files.inner.clone();
            let mut task = tokio::spawn(async move {
                if retry {
                    inner.drain_uploads_retrying().await
                } else {
                    inner.drain_uploads().await
                }
            });
            let mut ended = false;
            if kind == "parts" {
                ended = tokio::time::timeout(HANG_GUARD, async {
                    loop {
                        if self.part_requests() > before + allowed {
                            break false;
                        }
                        tokio::select! {
                            result = &mut task => {
                                result.unwrap().expect("the run");
                                break true;
                            }
                            changed = requests.changed() => changed.unwrap(),
                        }
                    }
                })
                .await
                .expect("the run asks for the faulted part or ends");
            }
            if !ended {
                match fault["then"].as_str() {
                    Some("crash") => {
                        task.abort();
                        assert!(task.await.unwrap_err().is_cancelled());
                    }
                    then => {
                        match then {
                            Some("lost") => {
                                storage
                                    .set_faults(Faults { lose_part_reply: true, ..Faults::none() })
                                    .await;
                            }
                            Some("dropped") => {
                                storage
                                    .set_faults(Faults { drop_part: true, ..Faults::none() })
                                    .await;
                            }
                            _ => {}
                        }
                        if kind == "parts" {
                            gate.add_permits(1);
                        }
                        tokio::time::timeout(HANG_GUARD, task)
                            .await
                            .expect("the run ends")
                            .unwrap()
                            .expect("the run");
                    }
                }
            }
            storage.set_faults(Faults::none()).await;
            if fault["then"] == "crash" {
                self.reopen().await;
            }
        }

        /// One run that the app pauses while its first request is held: the
        /// run stops before its first part, keeping its plan, unmarked.
        async fn pause_as_planned(&mut self) {
            let (started, observed) = tokio::sync::oneshot::channel();
            let (resume, held) = tokio::sync::oneshot::channel();
            self.f.storage.hold_next_request(started, held).await;
            let inner = self.f.files.inner.clone();
            let task = tokio::spawn(async move { inner.drain_uploads().await });
            tokio::time::timeout(HANG_GUARD, observed)
                .await
                .expect("the run's first request")
                .unwrap();
            self.f.files.inner.set_paused(true);
            resume.send(()).unwrap();
            let ended = tokio::time::timeout(HANG_GUARD, task).await.expect("the run ends");
            assert_eq!(ended.unwrap().expect("the run"), crate::DrainOutcome::Paused);
            self.f.set_uploads_paused(false).await;
        }

        /// One run whose start of a planned session the publication gate
        /// refuses as it goes out: sync falls behind while the start is held,
        /// and catches up once the run ends.
        async fn refuse_as_started(&mut self) {
            let (started, observed) = tokio::sync::oneshot::channel();
            let (resume, held) = tokio::sync::oneshot::channel();
            let start = coven_storage::test_utils::MemoryRequest::Other("initiate_upload");
            self.f.storage.hold_next_request_of(start, started, held).await;
            let inner = self.f.files.inner.clone();
            let task = tokio::spawn(async move { inner.drain_uploads().await });
            tokio::time::timeout(HANG_GUARD, observed).await.expect("the run's start").unwrap();
            self.f.send.set(coven_sync_base::SequenceStatus::Opening);
            resume.send(()).unwrap();
            let ended = tokio::time::timeout(HANG_GUARD, task).await.expect("the run ends");
            match ended.unwrap() {
                Ok(_) => {}
                Err(coven_sync_base::SyncError::Storage(error))
                    if error.failure() == StorageFailure::CatchUpRequired => {}
                Err(error) => panic!("the run: {error:?}"),
            }
            self.f.send.set(coven_sync_base::SequenceStatus::Synced { through: 0 });
        }

        /// A run whose first request fails with `class` after a new key that
        /// came while it was out, and the worker's next run, which the key
        /// wakes.
        async fn run_across_new_key(&mut self, class: &str) {
            let (started, observed) = tokio::sync::oneshot::channel();
            let (resume, held) = tokio::sync::oneshot::channel();
            self.f.storage.hold_next_request(started, held).await;
            let inner = self.f.files.inner.clone();
            let task = tokio::spawn(async move { inner.drain_uploads().await });
            tokio::time::timeout(HANG_GUARD, observed)
                .await
                .expect("the run's first request")
                .unwrap();
            let failure = failure_of(class);
            self.f.storage.set_faults(Faults { fail_next: 1, failure, ..Faults::none() }).await;
            self.f.files.inner.waits.connection_changed();
            resume.send(()).unwrap();
            tokio::time::timeout(HANG_GUARD, task)
                .await
                .expect("the run ends")
                .unwrap()
                .expect("the run");
            self.f.files.inner.drain_uploads().await.expect("the next run");
        }

        async fn apply(&mut self, event: &Value) {
            match event["op"].as_str().unwrap() {
                "run" => self.run(event["retry"].as_bool().unwrap(), &event["fault"]).await,
                "delete" => {
                    self.f
                        .database
                        .write(|sql| {
                            sql.execute("DELETE FROM files WHERE id='photo'", [])?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                }
                "elapse" => self.clock.set(self.clock.now() + Duration::from_secs(600)),
                "connect" => {
                    let storage = self.f.storage.clone();
                    self.f
                        .files
                        .set_storage(Some(storage), std::future::ready(Ok(())))
                        .await
                        .unwrap();
                }
                "new_key" => self.f.files.inner.waits.connection_changed(),
                "run_across_change" => {
                    self.run_across_new_key(event["class"].as_str().unwrap()).await
                }
                "reopen" => self.reopen().await,
                other => panic!("unknown event {other}"),
            }
        }

        /// What the model observes: the queue row and the parts its session
        /// records, the provider's live session and the parts it holds, the
        /// sessions it holds that the row doesn't name, the published object,
        /// the switched file and the class of the pending failure about the
        /// upload.
        async fn observe(&self) -> Value {
            let uploads = self.f.files.inner.database.all_uploads().await.unwrap();
            assert!(uploads.len() <= 1, "{uploads:?}");
            let upload = uploads.first();
            let recorded = upload.and_then(|upload| {
                upload.session.as_ref().map(|_| {
                    parts(
                        upload
                            .progress
                            .expect("a recorded session has its progress")
                            .bytes_confirmed,
                    )
                })
            });
            let unfinished = self.f.storage.unfinished_uploads().await;
            // At the device's own place every session is ended before another
            // starts. At a shared place a fresh session starts beside the
            // strays that earlier lost starts left, so any number may stand
            // beside the live one (Appendix E.10).
            assert!(!self.owned || unfinished.len() <= 1, "{unfinished:?}");
            let mut session = upload
                .and_then(|upload| upload.session.as_ref())
                .map(|bytes| UploadSession::decode(bytes.as_bytes()).unwrap());
            let held = match &mut session {
                Some(session) if self.f.storage.holds(session).await => {
                    self.f.storage.resume_upload(session).await.unwrap();
                    Some(parts(session.confirmed_bytes()))
                }
                _ => None,
            };
            let stray = unfinished.len() - usize::from(held.is_some());
            let path = self.location.path(self.f.directory.id());
            let published = self.f.storage.status(&path).await.unwrap().is_some();
            let stored = match self.f.database.file_ref(self.file.id()).await {
                Ok(current) => match current.place() {
                    FilePlace::Cloud { .. } => {
                        // Every part went once, in order: the file reads back.
                        assert_eq!(
                            self.f
                                .files
                                .read_file(
                                    &current,
                                    &coven_foundation::files::FileLease::for_test().await
                                )
                                .await
                                .unwrap(),
                            photo()
                        );
                        true
                    }
                    FilePlace::DeviceOnly { .. } => false,
                },
                Err(coven_database::DbError::FileAbsent { .. }) => false,
                Err(error) => panic!("reading the record failed: {error}"),
            };
            let subject = coven_sync_base::PendingSubject::Upload {
                device: self.location.uploader(),
                object: self.location.object(),
            };
            let failure = self
                .f
                .database
                .pending::<coven_sync_base::PendingRecord>()
                .await
                .unwrap()
                .into_iter()
                .find(|record| record.subject == subject)
                .map(|record| match record.retry() {
                    coven_sync_base::Retry::Automatic => "automatic",
                    coven_sync_base::Retry::AppAction => "appAction",
                    coven_sync_base::Retry::Never => "never",
                    coven_sync_base::Retry::AfterUpdate => {
                        panic!("no upload here waits for an update")
                    }
                });
            json!({"queued": upload.is_some(), "recorded": recorded, "held": held,
                   "stray": stray, "published": published, "stored": stored,
                   "failure": failure})
        }
    }

    /// Each case is a module of two tests, one at the device's own place and
    /// one at a shared place.
    macro_rules! session_cases {
        ($($name:ident: [$($event:expr),+ $(,)?];)+) => {
            $(
                mod $name {
                    use super::*;

                    #[tokio::test]
                    #[ignore = "requires COVEN_UPLOAD_SESSION_LEAN; lean_differential_test builds uploadSessionRunner"]
                    async fn own_place() {
                        matches_the_model(true, vec![$($event),+]).await;
                    }

                    #[tokio::test]
                    #[ignore = "requires COVEN_UPLOAD_SESSION_LEAN; lean_differential_test builds uploadSessionRunner"]
                    async fn shared_place() {
                        matches_the_model(false, vec![$($event),+]).await;
                    }
                }
            )+
        };
    }

    /// What the model observes after each of `events`.
    fn model(owned: bool, events: &[Value]) -> Value {
        use std::{
            io::Write,
            process::{Command, Stdio},
        };
        let runner =
            std::env::var("COVEN_UPLOAD_SESSION_LEAN").expect("Lean upload session runner");
        let input = json!([{"total": PARTS, "owned": owned, "events": events}]);
        let mut child =
            Command::new(runner).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        child.stdin.take().unwrap().write_all(&serde_json::to_vec(&input).unwrap()).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let [observed]: [Value; 1] = serde_json::from_slice(&output.stdout).unwrap();
        observed
    }

    /// Runs `events` on a new device, at its own place when `owned`, and
    /// compares what it shows after each with what the model observes.
    async fn matches_the_model(owned: bool, events: Vec<Value>) {
        let expected = model(owned, &events);
        let mut device = Device::new(owned).await;
        let mut seen = Vec::new();
        for event in &events {
            device.apply(event).await;
            seen.push(device.observe().await);
        }
        assert_eq!(Value::Array(seen), expected, "{}", Value::Array(events));
        device.f.close().await;
    }

    session_cases! {
        a_file_uploads_in_one_run: [plain()];
        // A lost part reply: the provider holds the part, the record doesn't,
        // and the resumed session continues after it once the delay passes.
        a_lost_part_reply_resumes_after_the_part: [after(1, "lost"), plain(), elapse(), plain()];
        a_dropped_part_is_sent_again: [after(1, "dropped"), elapse(), plain()];
        // The process stops mid-upload, and the session continues.
        a_crash_between_parts_continues_the_session: [after(1, "crash"), plain()];
        a_lost_first_part_reply_resumes_after_a_reopen: [
            after(0, "lost"), event("reopen"), plain(), elapse(), plain()
        ];
        // The first part starts the session, and the process stops before
        // recording it, or the start's reply is lost: the next attempt, or
        // the abort of an upload no file waits for, ends it.
        a_crash_before_the_start_is_recorded: [after(0, "crash"), plain()];
        an_abort_ends_an_unrecorded_start: [after(0, "crash"), event("delete"), plain()];
        a_lost_start_reply_is_ended: [losing_begin(), plain(), elapse(), plain()];
        // At a shared place each lost start leaves a stray beside the
        // fresh session that follows it.
        two_lost_start_replies: [losing_begin(), elapse(), losing_begin(), elapse(), plain()];
        an_abort_after_a_lost_start_reply: [losing_begin(), event("delete"), elapse(), plain()];
        // An expired session starts over from its first part.
        an_expired_session_starts_over: [after(2, "crash"), expiring()];
        a_session_expired_after_a_lost_part_starts_over: [
            after(1, "lost"), expiring(), elapse(), expiring()
        ];
        // The provider published, but the reply was lost: nothing is resent.
        a_lost_completion_reply_resends_nothing: [losing_completion(), plain(), elapse(), plain()];
        // An upload no file waits for aborts its session, once due, then
        // retires.
        an_abandoned_session_is_aborted_once_due: [
            after(1, "dropped"), event("delete"), plain(), elapse(), plain()
        ];
        a_failed_abort_is_retried_after_its_delay: [
            after(1, "crash"), event("delete"), failing("automatic"), plain(), elapse(), plain()
        ];
        a_refused_abort_waits_for_a_connection: [
            after(1, "crash"),
            event("delete"),
            failing("appAction"),
            elapse(),
            plain(),
            event("connect"),
            plain(),
        ];
        an_abort_that_failed_for_good_is_not_retried: [
            after(1, "crash"),
            event("delete"),
            failing("never"),
            elapse(),
            event("connect"),
            event("reopen"),
            plain(),
            retried(),
        ];
        an_abort_of_an_expired_session: [after(1, "crash"), event("delete"), expiring()];
        an_upload_deleted_after_a_failure: [failing("automatic"), event("delete"), plain()];
        // Each class retries as §17.9's table says.
        an_automatic_failure_waits_or_is_retried_by_the_app: [
            failing("automatic"), plain(), retried()
        ];
        a_refusal_waits_for_a_connection: [
            failing("appAction"), elapse(), plain(), event("connect"), plain()
        ];
        a_refusal_is_retried_after_a_reopen: [failing("appAction"), event("reopen"), plain()];
        a_refusal_is_retried_after_a_new_key: [failing("appAction"), event("new_key"), plain()];
        a_refusal_across_a_new_key_holds_nothing: [failing_across_a_new_key("appAction"), plain()];
        a_failure_for_good_is_not_retried: [
            failing("never"), elapse(), event("connect"), event("reopen"), plain(), retried()
        ];
        a_resumed_session_continues_after_a_failure: [
            after(1, "crash"), failing("automatic"), elapse(), plain()
        ];
        the_apps_retry_continues_after_a_lost_part_reply: [after(1, "lost"), retried()];
        // A pause stops the run before its first part: its plan is
        // unmarked, nothing is at its place, and the next run goes on,
        // or the abort forgets it, wherever the place is.
        a_paused_plan_goes_on: [pausing(), plain()];
        a_paused_plan_is_forgotten_by_the_abort: [pausing(), event("delete"), plain()];
        // The next run's first request is the start. Refused, or its
        // reply lost, it leaves the plan marked: at the device's own
        // place the next attempt, or the abort, ends what is there; at a
        // shared one the attempt reads the destination and starts fresh
        // beside it, and the abort only forgets the plan.
        a_failed_start_leaves_the_plan_marked: [pausing(), failing("automatic"), elapse(), plain()];
        an_abort_after_a_failed_start: [
            pausing(), failing("automatic"), event("delete"), elapse(), plain()
        ];
        a_lost_start_reply_leaves_the_plan_marked: [pausing(), losing_begin(), elapse(), plain()];
        // The start is refused as it goes out, having sent nothing: the
        // plan is unmarked again, and the next run goes on, or the abort
        // forgets it, wherever the place is.
        a_start_refused_unsent_goes_on: [refusing(), elapse(), plain()];
        a_start_refused_unsent_is_forgotten_by_the_abort: [
            refusing(), event("delete"), elapse(), plain()
        ];
        a_start_refused_unsent_after_a_pause: [pausing(), refusing(), elapse(), plain()];
    }
}
