//! Upload waits: the queue's persisted retry delays, the category policy
//! and the provider cooldown shared with every consumer (§6.7, E7).

use super::*;
use coven_database::RetrySubject;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::clock::{Clock, FixedClock};
use coven_foundation::files::FileLease;
use coven_storage::{test_utils::Faults, StorageFailure};
use coven_sync_base::PendingReason;
use coven_sync_base::UploadPhase;
use coven_sync_base::UploadWait;

async fn fixture(clock: &Arc<FixedClock>) -> Fixture {
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    // Only the explicit drains below attempt uploads.
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    f
}

fn fail_next(failure: StorageFailure, retry_after: Option<u64>) -> Faults {
    Faults { fail_next: 1, failure, retry_after, ..Faults::none() }
}

fn network() -> PendingReason {
    PendingReason::Storage {
        provider: coven_storage::CloudProvider::Dropbox,
        failure: StorageFailure::Network,
        answered: false,
    }
}

/// Advance the retry clock.
fn advance(clock: &FixedClock, seconds: u64) {
    clock.set(clock.now() + Duration::from_secs(seconds));
}

/// How long until the worker's next timed drain, by the waits' deadlines.
fn retry_in(f: &Fixture) -> Option<Duration> {
    let waits = &f.files.inner.waits;
    let retry = waits.next_due(|subject| matches!(subject, RetrySubject::Upload(_)));
    match (retry, waits.cooldown()) {
        (Some(retry), Some(cooldown)) => Some(retry.max(cooldown)),
        (retry, cooldown) => retry.or(cooldown),
    }
}

async fn retry(f: &Fixture) -> Option<coven_database::RetryWait> {
    f.files.inner.database.uploads().await.unwrap()[0].retry
}

/// Files an automatic or explicit drain stored; failures stay in pending().
fn drained(outcome: DrainOutcome) -> usize {
    match outcome {
        DrainOutcome::Drained { uploaded } => uploaded,
        other => panic!("unexpected drain outcome {other:?}"),
    }
}

#[tokio::test]
async fn a_transient_failure_persists_its_delay_and_waits_it_out() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    for (attempt, wait) in [1u64, 2, 4].into_iter().enumerate() {
        f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
        assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
        // The failure is the file's pending record, and T and W persist with
        // it before the upload waits. The record carries the error itself.
        assert_eq!(f.upload_reason(&file).await, Some(network()));
        let cause = f.file_cause(&file).await.unwrap();
        assert!(cause.contains("Network"), "{cause}");
        let persisted = retry(&f).await.unwrap();
        assert_eq!(persisted.failures, attempt as u32 + 1);
        assert_eq!(persisted.wait, Duration::from_secs(wait));
        assert_eq!(persisted.not_before, clock.now() + persisted.wait);
        let requests = f.storage.request_trace().len();
        assert_eq!(
            f.files.inner.drain_uploads().await.unwrap(),
            DrainOutcome::Drained { uploaded: 0 }
        );
        assert_eq!(f.storage.request_trace().len(), requests);
        assert_eq!(retry_in(&f), Some(Duration::from_secs(wait)));
        advance(&clock, wait);
    }
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    // Completion retired the queue row and its record together.
    assert!(!f.queued(&file).await);
    assert_eq!(f.upload_reason(&file).await, None);
    assert_eq!(retry_in(&f), None);
    f.close().await;
}

#[tokio::test]
async fn reopening_keeps_the_remaining_delay_and_its_exponent() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let mut f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    for _ in 0..4 {
        f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
        f.files.inner.drain_uploads_retrying().await.unwrap();
    }
    assert_eq!(retry(&f).await.unwrap().wait, Duration::from_secs(8));
    advance(&clock, 4);
    // The device clock moves back an hour while the store is closed.
    clock.set(clock.now() - Duration::from_secs(3600));
    f.reopen().await;
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    advance(&clock, 0);
    // Restart waits min(T - now, W): the backward clock cannot stretch it.
    assert_eq!(retry_in(&f), Some(Duration::from_secs(8)));
    advance(&clock, 7);
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Drained { uploaded: 0 });
    advance(&clock, 1);
    f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    // Reopening kept the exponent: the fifth failure waits sixteen seconds.
    assert_eq!(retry(&f).await.unwrap().wait, Duration::from_secs(16));
    f.close().await;
}

#[tokio::test]
async fn a_provider_cooldown_holds_uploads_even_when_the_app_retries() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::RateLimited, Some(600))).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    // The provider's 600 seconds outlast the upload's own one-second delay
    // and the 300-second cap, and persist with the store.
    let cooldown = f.database.retry_wait(RetrySubject::Provider).await.unwrap().unwrap();
    assert_eq!(cooldown.wait, Duration::from_secs(600));
    assert_eq!(retry_in(&f), Some(Duration::from_secs(600)));
    advance(&clock, 1);
    let requests = f.storage.request_trace().len();
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Drained { uploaded: 0 });
    let Err(refused) = f.files.inner.drain_uploads_retrying().await else {
        panic!("an app retry bypassed the provider cooldown");
    };
    assert!(
        matches!(&refused, coven_sync_base::SyncError::Storage(error) if error.failure() == StorageFailure::RateLimited),
        "{refused:?}"
    );
    assert_eq!(f.storage.request_trace().len(), requests);
    advance(&clock, 599);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    f.close().await;
}

#[tokio::test]
async fn the_worker_wakes_for_a_due_retry_without_another_commit() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    // The database's queue state includes each persisted wait.
    let mut uploads = f.subscribe_queue();
    f.set_uploads_paused(false).await;
    tokio::time::timeout(HANG_GUARD, async {
        while retry(&f).await.is_none() {
            uploads.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    // The worker arms the persisted wait's timer after committing it, and
    // releases the drain only after arming it.
    drop(f.files.inner.drain.lock().await);
    assert!(retry_in(&f).is_some(), "the drain armed the persisted wait");
    advance(&clock, 1);
    tokio::time::timeout(HANG_GUARD, async {
        while f.queued(&file).await {
            uploads.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    f.close().await;
}

#[tokio::test]
async fn completed_catch_up_wakes_a_worker_blocked_between_file_sends() {
    use coven_storage::ObjectPrefix;
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = Fixture::with_clock(Provenance::AppProvided, clock.clone()).await;
    let first = f.attach("files", "first", b"first".to_vec()).await;
    let second = f.attach("files", "second", b"second".to_vec()).await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    f.storage.hold_next_creation(ObjectPrefix::files(f.directory.id()), started, held).await;
    let mut uploads = f.subscribe_queue();
    f.set_uploads_paused(false).await;
    observed.await.unwrap();
    f.send.set(coven_sync_base::SequenceStatus::Opening);
    resume.send(()).unwrap();
    // The first file finishes; the second does not start until a catch-up.
    tokio::time::timeout(HANG_GUARD, async {
        while uploads.next_inline().await.expect("the live query answers").unwrap().files.len() != 1
        {
        }
    })
    .await
    .unwrap();
    drop(f.files.inner.drain.lock().await);
    assert_eq!(
        f.storage
            .request_trace()
            .iter()
            .filter(|request| matches!(
                request,
                coven_storage::test_utils::MemoryRequest::Create(_)
            ))
            .count(),
        1
    );
    let first = f.database.file_ref(first.id()).await.unwrap();
    let second = f.database.file_ref(second.id()).await.unwrap();
    assert!(!f.queued(&first).await);
    assert!(f.queued(&second).await);
    f.send.set(coven_sync_base::SequenceStatus::Opening);
    f.send.set(coven_sync_base::SequenceStatus::Synced { through: 0 });
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            uploads.next_inline().await.expect("the live query answers").unwrap();
            if !f.queued(&second).await {
                break;
            }
        }
    })
    .await
    .unwrap();
    f.close().await;
}

/// The upload worker's storage, traced: each call first moves the clock
/// `step` seconds, then records its time and whether the shared sequence state let
/// it through. A create can also lose its reply after publishing.
struct StepStorage {
    storage: Arc<MemoryStorage>,
    clock: Arc<FixedClock>,
    step: Duration,
    lose_create_reply: std::sync::atomic::AtomicBool,
    /// Seconds the clock moves after a create returns, before the worker continues.
    after_create: std::sync::atomic::AtomicU64,
    /// Runs once after the next confirmed part.
    on_part: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    trace: std::sync::Mutex<Vec<(serde_json::Value, bool)>>,
}

impl StepStorage {
    fn new(f: &Fixture, clock: &Arc<FixedClock>, step: u64) -> Arc<Self> {
        Arc::new(Self {
            storage: f.storage.clone(),
            clock: clock.clone(),
            step: Duration::from_secs(step),
            lose_create_reply: false.into(),
            after_create: 0.into(),
            on_part: std::sync::Mutex::new(None),
            trace: std::sync::Mutex::new(Vec::new()),
        })
    }
    fn seconds(&self) -> u64 {
        self.clock.elapsed().as_secs()
    }
    fn note(&self, event: serde_json::Value) {
        self.trace.lock().unwrap().push((event, true));
    }
    /// A completed catch-up: its phase begins now and completes a second later.
    fn catch_up(&self, send: &coven_sync_base::SequenceState) {
        send.set(coven_sync_base::SequenceStatus::Opening);
        self.note(serde_json::json!({"op":"begin","time":self.seconds()}));
        self.clock.set(self.clock.now() + Duration::from_secs(1));
        send.set(coven_sync_base::SequenceStatus::Synced { through: 0 });
        self.note(
            serde_json::json!({"op":"checked","time":self.seconds(),"send":true,"retired":false}),
        );
    }
    fn tick(&self) -> u64 {
        self.clock.set(self.clock.now() + self.step);
        self.seconds()
    }
    fn record<T>(
        &self,
        kind: &str,
        time: u64,
        result: Result<T, coven_storage::StorageError>,
    ) -> Result<T, coven_storage::StorageError> {
        let refused =
            matches!(&result, Err(error) if error.failure() == StorageFailure::CatchUpRequired);
        self.trace.lock().unwrap().push((
            serde_json::json!({"op":"request","actor":"upload","kind":kind,"time":time}),
            !refused,
        ));
        result
    }
    fn calls(&self, kind: &str) -> usize {
        self.trace.lock().unwrap().iter().filter(|(event, _)| event["kind"] == kind).count()
    }
}

#[async_trait::async_trait]
impl coven_storage::Storage for StepStorage {
    fn config(&self) -> coven_storage::StorageConfig {
        self.storage.config()
    }
    fn single_request_limit(&self) -> u64 {
        self.storage.single_request_limit()
    }
    async fn create_reporting(
        &self,
        path: &coven_storage::ObjectPath,
        bytes: &[u8],
        sent: &coven_storage::ByteProgress,
    ) -> Result<Option<coven_storage::StoredObject>, coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.create_reporting(path, bytes, sent).await;
        let after = self.after_create.load(std::sync::atomic::Ordering::SeqCst);
        self.clock.set(self.clock.now() + Duration::from_secs(after));
        let result = match result {
            Ok(_) if self.lose_create_reply.swap(false, std::sync::atomic::Ordering::SeqCst) => {
                Err(StorageFailure::Network.into())
            }
            result => result,
        };
        self.record("create", time, result)
    }
    async fn replace(
        &self,
        path: &coven_storage::StoredObject,
        bytes: &[u8],
    ) -> Result<(), coven_storage::StorageError> {
        self.storage.replace(path, bytes).await
    }
    async fn status(
        &self,
        path: &coven_storage::ObjectPath,
    ) -> Result<Option<coven_storage::StoredObject>, coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.status(path).await;
        self.record("status", time, result)
    }
    async fn stream_object_reporting(
        &self,
        path: &coven_storage::ObjectPath,
        range: Option<coven_storage::ByteRange>,
        received: &coven_storage::ByteProgress,
    ) -> Result<coven_storage::ObjectStream<'_>, coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.stream_object_reporting(path, range, received).await;
        self.record("read", time, result)
    }
    async fn list(
        &self,
        prefix: &coven_storage::ObjectPrefix,
    ) -> Result<Vec<coven_storage::StoredObject>, coven_storage::StorageError> {
        self.storage.list(prefix).await
    }
    async fn delete(
        &self,
        path: &coven_storage::ObjectPath,
    ) -> Result<(), coven_storage::StorageError> {
        self.storage.delete(path).await
    }
    async fn grant_access(
        &self,
        account: &str,
    ) -> Result<coven_storage::AccessGrant, coven_storage::StorageError> {
        self.storage.grant_access(account).await
    }
    async fn revoke_access(
        &self,
        account: &str,
    ) -> Result<Vec<coven_storage::RetainedAccess>, coven_storage::StorageError> {
        self.storage.revoke_access(account).await
    }
    async fn begin_upload(
        &self,
        path: &coven_storage::ObjectPath,
        total: u64,
    ) -> Result<coven_storage::UploadSession, coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.begin_upload(path, total).await;
        self.record("begin", time, result)
    }
    async fn resume_upload(
        &self,
        session: &mut coven_storage::UploadSession,
    ) -> Result<(), coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.resume_upload(session).await;
        self.record("resume", time, result)
    }
    fn admit_part<'a>(
        &self,
        session: &mut coven_storage::UploadSession,
        bytes: &'a [u8],
    ) -> Result<coven_storage::PartPermit<'a>, coven_storage::StorageError> {
        self.storage.admit_part(session, bytes)
    }
    async fn send_part(
        &self,
        permit: coven_storage::PartPermit<'_>,
        session: &mut coven_storage::UploadSession,
        sent: &coven_storage::ByteProgress,
    ) -> Result<(), coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.send_part(permit, session, sent).await;
        if result.is_ok() {
            if let Some(then) = self.on_part.lock().unwrap().take() {
                then();
            }
        }
        self.record("part", time, result)
    }
    async fn send_independent_part(
        &self,
        session: &coven_storage::UploadSession,
        offset: u64,
        bytes: &[u8],
        sent: &coven_storage::ByteProgress,
    ) -> Result<coven_storage::ConfirmedPart, coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.send_independent_part(session, offset, bytes, sent).await;
        self.record("part", time, result)
    }
    async fn finish_upload(
        &self,
        session: &mut coven_storage::UploadSession,
    ) -> Result<(), coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.finish_upload(session).await;
        self.record("finish", time, result)
    }
    async fn end_settled_claims(
        &self,
        _: coven_foundation::id_source::StoreId,
        _: u64,
    ) -> Result<(), coven_storage::StorageError> {
        unreachable!("these steps write no floor")
    }
    async fn end_device_uploads(
        &self,
        _: coven_foundation::id_source::StoreId,
        _: coven_foundation::id_source::DeviceId,
    ) -> Result<(), coven_storage::StorageError> {
        unreachable!("no device of these steps is gone")
    }
    async fn abort_upload(
        &self,
        session: &coven_storage::UploadSession,
    ) -> Result<(), coven_storage::StorageError> {
        let time = self.tick();
        let result = self.storage.abort_upload(session).await;
        self.record("abort", time, result)
    }
}

/// A fixture whose upload worker sends through `StepStorage`, with its
/// catch-up completed at second 0 and recorded in the trace.
async fn stepping(step: u64) -> (Fixture, Arc<FixedClock>, Arc<StepStorage>) {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let storage = StepStorage::new(&f, &clock, step);
    storage.note(serde_json::json!({"op":"begin","time":0}));
    storage.note(serde_json::json!({"op":"checked","time":0,"send":true,"retired":false}));
    f.files.set_storage(Some(storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    (f, clock, storage)
}

fn three_parts_total() -> u64 {
    coven_format::file::FileHeader::new(three_parts().len() as u64).encrypted_size().unwrap()
}

/// Three 64-KiB provider parts in the fixture's Dropbox session.
fn three_parts() -> Vec<u8> {
    (0..150 * 1024).map(|i| (i % 251) as u8).collect()
}

async fn confirmed(f: &Fixture) -> u64 {
    f.files.inner.database.uploads().await.unwrap()[0].session.as_ref().map_or(0, |bytes| {
        coven_storage::UploadSession::decode(bytes.as_bytes()).unwrap().confirmed_bytes()
    })
}

fn provider_parts(f: &Fixture) -> usize {
    f.storage
        .request_trace()
        .iter()
        .filter(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Other("upload_part"))
        })
        .count()
}

#[tokio::test]
async fn pausing_between_parts_and_reconnecting_resume_the_recorded_session() {
    let (f, clock, storage) = stepping(0).await;
    let file = f.attach("files", "large", three_parts()).await;
    // The app pauses while the first part is in flight: the upload stops at
    // the next part boundary, keeping its session.
    let inner = f.files.inner.clone();
    *storage.on_part.lock().unwrap() = Some(Box::new(move || inner.set_paused(true)));
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Paused);
    f.set_uploads_paused(true).await;
    assert_eq!(confirmed(&f).await, CHUNK as u64);
    let paused = &f.queue().await.files[0];
    assert_eq!(
        (paused.phase.clone(), paused.progress),
        (
            UploadPhase::Waiting(UploadWait::Paused),
            Some(UploadProgress {
                bytes_confirmed: CHUNK as u64,
                bytes_total: three_parts_total(),
            })
        )
    );
    // The app's SQL reads the same confirmed bytes from `coven_uploads` (E4).
    assert_eq!(
        f.database
            .read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT bytes_confirmed,bytes_total FROM coven_uploads",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )?)
            })
            .await
            .unwrap(),
        [(CHUNK as i64, three_parts_total() as i64)]
    );
    assert!(matches!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Paused));
    // Reconnecting forgets the catch-up: nothing is sent until a new one.
    f.send.set(coven_sync_base::SequenceStatus::Opening);
    let reconnected = StepStorage::new(&f, &clock, 0);
    f.files.set_storage(Some(reconnected.clone()), std::future::ready(Ok(()))).await.unwrap();
    f.set_uploads_paused(false).await;
    let requests = f.storage.request_trace().len();
    assert!(f.files.inner.drain_uploads().await.is_err());
    assert_eq!(f.storage.request_trace().len(), requests);
    reconnected.catch_up(&f.send);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    // The session continued at its confirmed part on the new connection.
    assert_eq!(reconnected.calls("resume"), 1);
    assert_eq!(reconnected.calls("begin"), 0);
    assert_eq!(provider_parts(&f), 3);
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        three_parts()
    );
    f.close().await;
}

/// Ben's phone leaves Wi-Fi while a recording's first part uploads, and
/// his app moves files only on unmetered networks: the upload stops at the
/// next part, keeping its session, as a pause stops it, and goes on from
/// its confirmed part once the phone is back on Wi-Fi (§17.9).
#[tokio::test]
async fn a_metered_network_stops_an_upload_between_parts_and_keeps_its_session() {
    let (f, _clock, storage) = stepping(0).await;
    f.set_unmetered_only(true).await;
    let file = f.attach("files", "large", three_parts()).await;
    let network = f.network.clone();
    *storage.on_part.lock().unwrap() = Some(Box::new(move || network.set_metered(true)));
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Metered);
    assert_eq!(confirmed(&f).await, CHUNK as u64);
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Metered);
    *storage.on_part.lock().unwrap() = None;
    f.network.set_metered(false);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert_eq!(storage.calls("resume"), 1);
    assert_eq!(storage.calls("begin"), 1);
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        three_parts()
    );
    f.close().await;
}

/// Bytes the provider holds are progress only once its confirmation is
/// recorded in the session: a lost part reply leaves the committed progress
/// where it was, and the retry resumes from the provider's state (§17.9, E7).
#[tokio::test]
async fn provider_bytes_are_progress_only_once_the_session_records_them() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    let file = f.attach("files", "large", three_parts()).await;
    assert_eq!(f.queue().await.files[0].progress, None);
    f.storage.set_faults(Faults { lose_part_reply: true, ..Faults::none() }).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let waiting = &f.queue().await.files[0];
    assert!(
        matches!(waiting.phase, UploadPhase::Waiting(UploadWait::Retrying { .. })),
        "{:?}",
        waiting.phase
    );
    assert_eq!(
        waiting.progress,
        Some(UploadProgress { bytes_confirmed: 0, bytes_total: three_parts_total() })
    );
    assert_eq!(f.upload_reason(&file).await, Some(network()));
    advance(&clock, 1);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(f.queue().await.files.is_empty());
    assert_eq!(f.upload_reason(&file).await, None);
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        three_parts()
    );
    f.close().await;
}

/// The queue, its pause setting and confirmed progress come from the
/// database alone: reopening with storage unreachable reads them unchanged.
#[tokio::test]
async fn the_queue_reads_the_same_after_reopening_offline() {
    let (mut f, _clock, storage) = stepping(0).await;
    f.attach("files", "large", three_parts()).await;
    let inner = f.files.inner.clone();
    *storage.on_part.lock().unwrap() = Some(Box::new(move || inner.set_paused(true)));
    assert_eq!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::Paused);
    f.set_uploads_paused(true).await;
    let before = f.queue().await;
    assert!(before.paused);
    let viewed = f.viewed_queue().await;
    assert!(viewed.paused);
    f.storage.set_online(false);
    f.reopen().await;
    assert_eq!(f.queue().await, before);
    let mut live = f.subscribe_queue();
    assert_eq!(live.next_inline().await.expect("the live query answers").unwrap(), viewed);
    f.close().await;
}

#[tokio::test]
async fn elapsed_time_does_not_expire_an_applied_device_between_parts() {
    let (f, _, storage) = stepping(600).await;
    let file = f.attach("files", "large", three_parts()).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert_eq!(storage.calls("begin"), 1);
    assert_eq!(storage.calls("finish"), 1);
    assert_eq!(provider_parts(&f), 3);
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        three_parts()
    );
    f.close().await;
}

#[tokio::test]
async fn other_bytes_at_an_own_file_path_refuse_only_that_upload() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let file = f.attach("files", "first", b"ours".to_vec()).await;
    let location = f.location(&file).await;
    let path = location.path(f.directory.id());
    f.storage.plant(&path, b"different complete object").await.unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert!(matches!(f.upload_reason(&file).await, Some(PendingReason::Refused(_))));
    assert!(f.send.files_allowed());
    let other = f.attach("files", "second", b"next".to_vec()).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&other).await);
    assert!(f.queued(&file).await);
    f.close().await;
}

#[path = "file_upload_failure_tests.rs"]
mod failures;

/// Ana's phone locked mid-upload: the upload failed with no network and
/// waits its backoff. Her network report ends that wait, keeping its failure
/// count, and the upload runs (§6.7).
#[tokio::test]
async fn a_network_report_ends_an_offline_upload_wait() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    for _ in 0..2 {
        f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
        f.files.inner.drain_uploads_retrying().await.unwrap();
    }
    assert_eq!(retry(&f).await.unwrap().wait, Duration::from_secs(2));
    let waits = &f.files.inner.waits;
    waits.report_network();
    assert!(waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.unwrap());
    let ended = retry(&f).await.unwrap();
    assert_eq!((ended.failures, ended.not_before, ended.wait), (2, clock.now(), Duration::ZERO));
    // The connection's owner acts on the same report for its own waits.
    assert!(waits.end_reported_waits(coven_sync_base::NetworkOwner::Connection).await.unwrap());
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    f.close().await;
}

/// A provider that answered decided the upload's wait, and its Retry-After
/// holds the queue: a network report changes neither (§6.7).
#[tokio::test]
async fn a_network_report_leaves_an_answered_upload_wait_and_the_cooldown() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage
        .set_faults(Faults {
            fail_next: 1,
            failure: StorageFailure::Network,
            response: Some(503),
            ..Faults::none()
        })
        .await;
    f.files.inner.drain_uploads_retrying().await.unwrap();
    let answered = retry(&f).await;
    let waits = &f.files.inner.waits;
    waits.report_network();
    waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.unwrap();
    assert_eq!(retry(&f).await, answered);
    let requests = f.storage.request_trace().len();
    f.files.inner.drain_uploads().await.unwrap();
    assert_eq!(f.storage.request_trace().len(), requests);
    // An offline wait under a live cooldown ends, but the cooldown holds.
    advance(&clock, 1);
    f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
    f.files.inner.drain_uploads().await.unwrap();
    coven_storage::Cooldown::record(waits.as_ref(), Duration::from_secs(600)).await.unwrap();
    waits.report_network();
    waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.unwrap();
    assert!(retry(&f).await.unwrap().wait.is_zero());
    let requests = f.storage.request_trace().len();
    f.files.inner.drain_uploads().await.unwrap();
    assert_eq!(f.storage.request_trace().len(), requests);
    advance(&clock, 600);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    f.close().await;
}

/// A report the upload worker could not act on, because ending the wait
/// failed to save, stays: every wait keeps its backoff, and the next run
/// ends the upload's wait (§6.7).
#[tokio::test]
async fn a_report_whose_end_failed_to_save_ends_the_wait_next_time() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
    f.files.inner.drain_uploads_retrying().await.unwrap();
    let wait = retry(&f).await;
    let waits = &f.files.inner.waits;
    waits.report_network();
    f.database.fail_retry_ends(1).await;
    assert!(waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.is_err());
    assert_eq!(retry(&f).await, wait);
    // No new report: the upload worker's next run acts on the one the
    // failure left, ending the wait, and the upload runs.
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.unwrap());
    f.close().await;
}

/// The person's retry ends an upload's own wait, but not the provider's
/// cooldown: nothing is sent until the cooldown ends (§6.7).
#[tokio::test]
async fn the_persons_retry_keeps_a_provider_cooldown() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::RateLimited, Some(600))).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let waits = &f.files.inner.waits;
    waits.retry_requested().await.unwrap();
    assert!(waits.end_reported_waits(coven_sync_base::NetworkOwner::Uploads).await.unwrap());
    let ended = retry(&f).await.unwrap();
    assert_eq!((ended.failures, ended.wait), (1, Duration::ZERO));
    assert!(waits.cooldown().is_some());
    let requests = f.storage.request_trace().len();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(f.storage.request_trace().len(), requests);
    advance(&clock, 600);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    f.close().await;
}

/// The app follows a record and its cause with a live query on
/// `coven_pending` (E4, E5). A failed upload's record arrives with its
/// error's text in the same commit; a failure an app call received keeps
/// none; the upload's success ends the record.
#[tokio::test]
async fn a_pending_records_cause_arrives_with_it_in_the_view() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    let f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    let mut viewed: coven_database::LiveQuery<_, DbError> =
        f.database.subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT p.record,p.cause FROM coven_pending AS p
             JOIN files AS f ON f.file=p.file WHERE f.id='photo'",
            |row| {
                Ok((
                    row.get::<_, coven_sync_base::PendingRecord>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            },
        ));
    let mut next = async || viewed.next_inline().await.expect("the live query answers").unwrap();
    assert!(next().await.is_empty());
    f.storage.set_faults(fail_next(StorageFailure::Network, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let rows = next().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.reason, network());
    let cause = rows[0].1.clone().expect("the record keeps its error's text");
    assert!(cause.contains("Network"), "{cause}");

    advance(&clock, 1);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(next().await.is_empty());
    f.close().await;
}

/// A one-request retry checks its source again: a changed original sends nothing.
#[tokio::test]
async fn a_single_request_retry_refuses_a_source_changed_after_a_failed_send() {
    use coven_storage::test_utils::MemoryRequest;
    let f = Fixture::new(Provenance::UserProvided).await;
    // Only the app's retries attempt it: the worker's own drains would race them.
    f.files.stop_background_for_counts().await;
    let file = f.original("take", &vec![7; CHUNK - 100]).await;
    f.storage.set_faults(Faults { fail_next: 1, ..Faults::none() }).await;
    f.set_uploads_paused(false).await;
    f.files.inner.drain_uploads_retrying().await.unwrap();
    assert!(f.queued(&file).await);
    std::fs::write(f.root.path().join("take"), vec![8; CHUNK - 100]).unwrap();
    let before = f.storage.request_trace().len();
    f.files.inner.drain_uploads_retrying().await.unwrap();
    assert!(!f.storage.request_trace()[before..]
        .iter()
        .any(|request| matches!(request, MemoryRequest::Create(_))));
    // The changed original fails its move; the file stays here.
    assert!(matches!(
        f.move_reasons().await.as_slice(),
        [coven_sync_base::PendingReason::Original {
            failure: coven_sync_base::FileSourceFailure::Changed,
            ..
        }]
    ));
    assert!(!f.queued(&file).await);
    assert_eq!(f.database.file_ref(file.id()).await.unwrap(), file);
    f.close().await;
}
