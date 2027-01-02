//! The download worker (§17.8): it runs the downloads the app asked for, one
//! at a time in the order asked, and the pins coven keeps itself. Each waits
//! while sync is stopped, storage isn't connected or the device is offline,
//! and goes on with the bytes it has. A failure that can clear by itself waits
//! for its next try under the shared backoff (§6.7), and any other fails the
//! download until the app retries it.

use super::file_error::{DownloadError, FileFault, FileReadError, TransferError};
use crate::files::{Files, FilesInner, StorageState};
use coven_database::{
    DatabaseChanges, DbError, Download, DownloadFailure, DownloadHolds, DownloadId, DownloadKind,
    DownloadLeft, DownloadState, DownloadWork, RetrySubject, SqlContext,
};
use coven_foundation::id_source::FileId;
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::{CloudProvider, StorageFailure};
use coven_sync_base::retry_waits::Wake;
use coven_sync_base::upload_phase::{download_held_by_keys, download_held_on_metered};
use coven_sync_base::{NetworkOwner, PendingRecord, PendingSubject, Retry, SyncError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, watch};

/// A download that ended (§17.8), told once as it ends. A cancelled one tells
/// nothing: the app ended it.
#[derive(Clone, Debug, PartialEq)]
pub struct DownloadEnd {
    /// The app's name for the download.
    pub name: String,
    /// Whether it pinned its files or moved them to this device.
    pub kind: DownloadKind,
    /// Its files, in the order the app named them.
    pub files: Vec<FileId>,
    /// How it ended.
    pub end: DownloadEnded,
}

/// How a download ended.
#[derive(Clone, Debug, PartialEq)]
pub enum DownloadEnded {
    /// Each of its files is pinned, or is on this device only.
    Finished,
    /// It failed for what trying again can't clear, as the record says. It
    /// stays in the queue until the app retries or cancels it.
    Failed(PendingRecord),
}

/// The downloads that end from the subscription on.
pub struct DownloadEnds(mpsc::UnboundedReceiver<DownloadEnd>);

impl DownloadEnds {
    /// The next download to end; `None` once the store has closed.
    pub async fn next(&mut self) -> Option<DownloadEnd> {
        self.0.recv().await
    }
}

/// What the download worker shares with the calls on the files' owner.
pub(super) struct DownloadWorker {
    /// Each time the worker has taken everything that can wake it and waits.
    parks: coven_sync_base::Parks,
    /// Each subscription to the ends; none once the files have closed.
    ends: Mutex<Vec<mpsc::UnboundedSender<DownloadEnd>>>,
}

impl DownloadWorker {
    pub(super) fn new() -> Self {
        Self { parks: coven_sync_base::Parks::new(), ends: Mutex::new(Vec::new()) }
    }

    /// The files have closed: each subscription ends.
    pub(super) fn close(&self) {
        lock_unpoisoned(&self.ends).clear();
    }

    /// Tell each subscription still held that a download ended.
    fn tell(&self, end: &DownloadEnd) {
        lock_unpoisoned(&self.ends).retain(|ends| ends.send(end.clone()).is_ok());
    }
}

/// What a run of a download came to, when nothing failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ran {
    /// Its last write committed: the download is done.
    Finished,
    /// Something held it, or the app no longer asks for it: its bytes stay
    /// for its next run, if it has one.
    Stopped,
}

impl Files {
    /// Each time the download worker has taken every change and due retry
    /// that was ready, and waits for the next.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn downloads_parked_from_now(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.inner.downloads.parks.parked_from_now()
    }

    /// Hear each download that ends from now on, and how.
    pub fn subscribe_download_ends(&self) -> Result<DownloadEnds, DbError> {
        let (sender, ends) = mpsc::unbounded_channel();
        // Closing sets the flag before it ends the subscriptions under this
        // lock, so one made here is either refused or ended.
        let mut subscribed = lock_unpoisoned(&self.inner.downloads.ends);
        self.inner.check_open()?;
        subscribed.push(sender);
        Ok(DownloadEnds(ends))
    }

    /// Try the download `name` again, as a step of `sql`'s write, and return
    /// whether it had failed or waited.
    pub fn retry_download(&self, sql: &SqlContext<'_, '_>, name: &str) -> Result<bool, DbError> {
        self.inner.check_open()?;
        let retried = sql.retry_download(name)?;
        self.retried(sql, retried.into_iter().collect());
        Ok(retried.is_some())
    }

    /// Try each download that failed again, as a step of `sql`'s write.
    pub fn retry_failed_downloads(&self, sql: &SqlContext<'_, '_>) -> Result<(), DbError> {
        self.inner.check_open()?;
        let retried = sql.retry_failed_downloads()?;
        self.retried(sql, retried);
        Ok(())
    }

    /// Once `sql`'s write commits, this session's waits of `downloads` end as
    /// their saved ones did in it, and a later failure is new.
    fn retried(&self, sql: &SqlContext<'_, '_>, downloads: Vec<DownloadId>) {
        let inner = self.inner.clone();
        sql.after_commit(move || {
            for download in downloads {
                inner.download_wait_ended(download);
            }
        });
    }
}

/// The download worker: runs the downloads whenever a commit, sync, the
/// connection, the network or a due retry may let one run, until the files
/// close.
pub(super) async fn download_worker(
    owner: Weak<FilesInner>,
    stopping: watch::Receiver<bool>,
    changes: DatabaseChanges<DbError>,
) {
    if let Err(error) = serve_downloads(owner, stopping, changes).await {
        if !matches!(error, SyncError::Database(DbError::StoreClosed)) {
            tracing::error!(?error, "the download worker ended");
        }
    }
}

async fn serve_downloads(
    owner: Weak<FilesInner>,
    mut stopping: watch::Receiver<bool>,
    mut changes: DatabaseChanges<DbError>,
) -> Result<(), SyncError> {
    let closed = |_| SyncError::from(DbError::StoreClosed);
    let Some(first) = owner.upgrade() else { return Ok(()) };
    let parks = first.downloads.parks.clone();
    let _running = parks.running();
    let mut sending = first.send.watch();
    let mut syncing = first.waits.syncing();
    let mut reports = first.waits.network_reports();
    let mut actions = first.waits.app_actions_watch();
    let mut network = first.network.clone();
    let mut connection = first.storage.subscribe();
    let mut changing = first.changing.subscribe();
    // The computer that keeps the store may have its originals by now.
    if let Err(error) = first.waits.end_waits_for_originals().await {
        super::show_worker_failure(&first, error).await?;
    }
    drop(first);
    // The earliest due retry, armed after each run (§6.7).
    let mut retry: Wake = Box::pin(std::future::pending());
    loop {
        tokio::select! {
            biased;
            never = parks.polling() => match never {},
            _ = stopping.changed() => return Ok(()),
            // The first change is the queue as the store opens.
            change = changes.next() => change?,
            result = sending.changed() => result.map_err(closed)?,
            result = syncing.changed() => result.map_err(closed)?,
            result = reports.changed() => result.map_err(closed)?,
            result = actions.changed() => result.map_err(closed)?,
            result = connection.changed() => result.map_err(closed)?,
            result = changing.changed() => result.map_err(closed)?,
            () = network.changed() => {},
            () = &mut retry => {},
            never = parks.parked() => match never {},
        }
        let Some(owner) = owner.upgrade() else { return Ok(()) };
        // The store beginning to close drops the run where it waits, which
        // releases its locks to a connection's release (§17.9).
        let ran = tokio::select! {
            biased;
            _ = stopping.changed() => return Ok(()),
            ran = owner.database.until_closing(owner.run_downloads()) => ran,
        };
        match ran? {
            Ok(()) => {}
            Err(SyncError::Database(DbError::StoreClosed)) => return Ok(()),
            Err(error) => super::show_worker_failure(&owner, error).await?,
        }
        retry = owner.next_download_retry().unwrap_or_else(|| Box::pin(std::future::pending()));
    }
}

/// Resolves once `stopped` tells the run to stop.
pub(super) async fn told(stopped: &mut watch::Receiver<bool>) {
    // The run's caller keeps the sender until the run ends.
    if stopped.wait_for(|stopped| *stopped).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// The download to run next from `queue`, in the order asked: the first that
/// has not failed, that nothing holds and whose wait is over. One that waits
/// because nothing answered holds those behind it, which would meet the same.
/// One that waits after an answer, or for an original, lets them go on. `due`
/// is asked of each download that hasn't failed, so that a wait that ended
/// while something else holds its download wakes the worker no more: what holds
/// it wakes the worker as it ends.
pub(super) fn next_download(
    queue: Vec<(Download, Option<PendingRecord>)>,
    held: impl Fn(DownloadKind) -> bool,
    due: impl Fn(&Download) -> bool,
) -> Option<Download> {
    let asked: Vec<_> = queue
        .into_iter()
        .filter(|(download, _)| download.state != DownloadState::Failed)
        .map(|(download, record)| (due(&download), download, record))
        .collect();
    for (due, download, record) in asked {
        if held(download.work.kind()) {
            continue;
        }
        if due {
            return Some(download);
        }
        if record.is_some_and(|record| record.reason.offline()) {
            return None;
        }
    }
    None
}

impl FilesInner {
    /// Whether the platform says that the device can't reach the connected
    /// storage (§6.7).
    pub(super) fn offline(&self) -> bool {
        let own_computer = matches!(self.storage_state(), StorageState::Connected(storage)
            if storage.config().provider() == CloudProvider::OwnComputer);
        self.network.current().offline(own_computer)
    }

    /// Whether each transfer under way must stop, an upload at its next part
    /// and a download at once: sync stopped, the connection changes or went, or
    /// the device is offline.
    pub(super) fn transfers_interrupted(&self) -> bool {
        !self.waits.started()
            || self.connection_changing()
            || !matches!(self.storage_state(), StorageState::Connected(_))
            || self.offline()
    }

    /// Whether `holds` hold a download of `kind` that the app asked for, or
    /// with none a pin that coven keeps itself, which the app's pause leaves
    /// running (§17.8).
    pub(super) fn held(&self, holds: &DownloadHolds, kind: Option<DownloadKind>) -> bool {
        (holds.paused && kind.is_some())
            || (holds.unmetered_only
                && self.network.current().metered
                && download_held_on_metered(kind.unwrap_or(DownloadKind::Pin)))
            || (holds.keys_changing && kind.is_some_and(download_held_by_keys))
    }

    /// Run the pins coven keeps and then the downloads the app asked for,
    /// until nothing more can run now.
    pub(super) async fn run_downloads(self: &Arc<Self>) -> Result<(), SyncError> {
        loop {
            self.check_open()?;
            // This worker owns these waits: a report it has not acted on ends
            // them before they are judged (§6.7).
            self.waits.end_reported_waits(NetworkOwner::Downloads).await?;
            self.keep_pinned().await?;
            let (queue, holds) = self
                .database
                .download_queue::<PendingRecord>(|id| PendingSubject::Download { id })
                .await?;
            self.waits.retain(|subject| match subject {
                RetrySubject::Download(id) => queue.iter().any(|(download, _)| download.id == *id),
                _ => true,
            });
            if self.no_storage(&holds) {
                // No try can succeed until the app sets storage up.
                for (download, _) in queue {
                    if download.state != DownloadState::Failed {
                        let fault = FileFault::of(None, FileReadError::NoStorage);
                        let reports = self.waits.network_reported();
                        self.download_failed(&download, fault, reports).await?;
                    }
                }
                return Ok(());
            }
            if self.blocked().is_some() {
                return Ok(());
            }
            let next = next_download(
                queue,
                |kind| self.held(&holds, Some(kind)),
                |download| {
                    let subject = RetrySubject::Download(download.id);
                    self.waits.due(subject, download.retry.as_ref())
                },
            );
            let Some(download) = next else { return Ok(()) };
            self.run_download(&download).await?;
        }
    }

    /// Whether this device has no storage set up, and none is being connected.
    pub(super) fn no_storage(&self, holds: &DownloadHolds) -> bool {
        holds.no_storage && matches!(self.storage_state(), StorageState::Released)
    }

    /// When the worker must next run without other wakes: the end of a provider
    /// cooldown holding its work, or the earliest retry of it.
    pub(super) fn next_download_retry(&self) -> Option<Wake> {
        if self.blocked().is_some_and(|blocked| !blocked.cooling()) {
            // What ends the block wakes the worker itself.
            return None;
        }
        // A download with no wait of its own goes on as the cooldown ends,
        // though another one's wait is longer.
        self.waits.cooldown_wake().or_else(|| {
            self.waits.next_wake(|subject| {
                matches!(subject, RetrySubject::Download(_) | RetrySubject::Pin(_))
            })
        })
    }

    /// One run of `download`, until it finishes, fails or something holds it.
    async fn run_download(self: &Arc<Self>, download: &Download) -> Result<(), SyncError> {
        let _pins = self.pins.lock().await;
        self.check_open()?;
        let reports = self.waits.network_reported();
        // Shown running until what the run came to is recorded.
        let _running = self.database.running_download(download.id)?;
        let (stop, mut stopped) = watch::channel(false);
        let run = async {
            match &download.work {
                DownloadWork::Pin(files) => self.run_pin(download, files, &mut stopped).await,
                DownloadWork::Move { folder, files } => {
                    self.run_move(download, folder, files, &mut stopped).await
                }
            }
        };
        // A bug in one download goes to the app's sink and makes that one wait
        // for its next try, and the worker goes on.
        let run = async {
            coven_foundation::task::caught("run a download", run)
                .await
                .unwrap_or_else(|bug| Err(FileFault::of(None, FileReadError::Bug(bug))))
        };
        let holding = self.until_held(Some(download));
        tokio::pin!(run, holding);
        // A run is told to stop and then awaited, never dropped: its last
        // write may be committing, and its steps in the person's folder end
        // with their records.
        let (ran, watched) = tokio::select! {
            biased;
            ran = &mut run => (ran, Ok(())),
            watched = &mut holding => {
                stop.send_replace(true);
                (run.await, watched)
            }
        };
        match ran {
            Ok(Ran::Finished) => {
                self.download_wait_ended(download.id);
                self.tell_end(download, DownloadEnded::Finished);
            }
            Ok(Ran::Stopped) => self.stopped(download).await?,
            Err(FileFault { error: DownloadError::Transfer(error), .. })
                if self.held_back(&error) =>
            {
                self.stopped(download).await?;
            }
            Err(fault) => self.download_failed(download, fault, reports).await?,
        }
        Ok(watched?)
    }

    /// Resolves once the run of `download`, or with none a pin coven keeps,
    /// must stop: something holds it, or the app no longer asks for it.
    pub(super) async fn until_held(&self, download: Option<&Download>) -> Result<(), DbError> {
        let mut work = self.database.download_work_changes();
        let mut syncing = self.waits.syncing();
        let mut connection = self.storage.subscribe();
        let mut changing = self.changing.subscribe();
        let mut network = self.network.clone();
        let closed = |_| DbError::StoreClosed;
        loop {
            network.read();
            if self.transfers_interrupted() {
                return Ok(());
            }
            let (holds, asked) =
                self.database.download_holds(download.map(|download| download.id)).await?;
            if !asked || self.held(&holds, download.map(|download| download.work.kind())) {
                return Ok(());
            }
            tokio::select! {
                change = work.next() => change?,
                result = syncing.changed() => result.map_err(closed)?,
                result = connection.changed() => result.map_err(closed)?,
                result = changing.changed() => result.map_err(closed)?,
                () = network.changed() => {},
            }
        }
    }

    /// Whether `error` says only that something holds the run, and not that it
    /// failed: what stops each transfer stopped it, the sequence must catch
    /// up first (§5.4), a self-replacement paused this device's writes
    /// (§12.3), the store closes, or a copy it found kept was evicted before
    /// its write, and its next run downloads it.
    pub(super) fn held_back(&self, error: &TransferError) -> bool {
        match error {
            TransferError::File(FileReadError::Database(
                DbError::StoreClosed | DbError::MemberKeysChanging | DbError::PinChanged { .. },
            )) => true,
            TransferError::File(FileReadError::Storage(error))
                if error.failure() == StorageFailure::CatchUpRequired =>
            {
                true
            }
            // A request's failure can come before what caused it is heard.
            TransferError::File(FileReadError::Storage(_) | FileReadError::NoStorage) => {
                self.transfers_interrupted()
            }
            TransferError::File(_) | TransferError::Refused(_) => false,
        }
    }

    /// The run of `download` stopped with nothing failed. A move's copies go
    /// if the app cancelled it meanwhile, which the run held until now.
    async fn stopped(&self, download: &Download) -> Result<(), SyncError> {
        if download.work.kind() == DownloadKind::Move {
            self.database.leave_move().await?;
        }
        Ok(())
    }

    /// Record why the run of `download` failed. One that can clear by itself
    /// is tried again after its next wait, persisted before it waits, and one
    /// that an original holds waits as originals do (§20.3). A try of such a
    /// one that gets no answer says nothing of the original, so the download
    /// goes on waiting for it. Any other fails the download until the app
    /// retries it, and its end is told.
    pub(super) async fn download_failed(
        &self,
        download: &Download,
        fault: FileFault,
        reports: u64,
    ) -> Result<(), SyncError> {
        let subject = RetrySubject::Download(download.id);
        // Nobody waits for the run: a bug its failure carries goes to the
        // sink, and the record keeps the failure (E15).
        coven_foundation::task::report_carried(self.database.bugs().as_ref(), &fault.error);
        let pending = PendingSubject::Download { id: download.id };
        let reason = self.download_reason(&fault.error);
        self.waits.log_failure(&pending, &reason, &fault.error);
        let record =
            PendingRecord { subject: pending, reason, cause: Some(fault.error.to_string()) };
        // Each kind of wait counts its own failures in a row: the last wait
        // was for an original when a try was answered that it can't be read.
        let for_original =
            download.state == DownloadState::OriginalUnavailable && !download.unanswered;
        let original = record.reason.original_unavailable();
        let previous = download.retry.as_ref().filter(|_| for_original == original);
        let next = if original {
            self.waits.next_for_original(previous).map(DownloadLeft::OriginalUnavailable)
        } else if record.reason.offline() {
            self.waits.next(previous).map(DownloadLeft::Unanswered)
        } else if record.retry() == Retry::Automatic {
            self.waits.next(previous).map(DownloadLeft::Retrying)
        } else {
            Ok(DownloadLeft::Failed)
        };
        let left = match next {
            Ok(left) => left,
            Err(error) => {
                self.waits.hold(subject);
                return Err(error);
            }
        };
        let failure = DownloadFailure { left, file: fault.file, record: record.clone() };
        let asked = match self.database.fail_download(download.id, failure).await {
            Ok(asked) => asked,
            Err(error) => {
                self.waits.hold(subject);
                return Err(error.into());
            }
        };
        if !asked {
            self.download_wait_ended(download.id);
            return Ok(());
        }
        match &left {
            DownloadLeft::Retrying(wait)
            | DownloadLeft::Unanswered(wait)
            | DownloadLeft::OriginalUnavailable(wait) => {
                self.waits.arm(subject, wait);
                // A report while the run failed ends the wait it failed into.
                if let Some(ending) = self.waits.reports_since(reports) {
                    let crossed = BTreeMap::from([(subject, ending)]);
                    self.waits.end_waits_after_report(NetworkOwner::Downloads, &crossed).await?;
                }
            }
            DownloadLeft::Failed => {
                self.waits.forget(subject);
                self.tell_end(download, DownloadEnded::Failed(record));
            }
        }
        Ok(())
    }

    /// The wait and the logged failure of the download `id` end in this
    /// session.
    fn download_wait_ended(&self, id: DownloadId) {
        self.waits.forget(RetrySubject::Download(id));
        self.waits.failure_cleared(&PendingSubject::Download { id }, |_| true);
    }

    fn tell_end(&self, download: &Download, end: DownloadEnded) {
        self.downloads.tell(&DownloadEnd {
            name: download.name.clone(),
            kind: download.work.kind(),
            files: download.work.files(),
            end,
        });
    }
}
