//! The downloads a fixture asks for, run with no worker beside them.

use super::*;
use coven_database::{DbError, Download, DownloadWork};
use coven_foundation::files::RelativePath;
use coven_foundation::id_source::FileId;
use coven_sync_base::{PendingRecord, PendingSubject};

impl Fixture {
    /// Ask to pin `file`, as the download that `asked` names.
    pub(super) async fn ask_pin(&self, file: &FileRef) -> Result<(), DbError> {
        let (name, work) = (asked(file), DownloadWork::Pin(vec![file.id()]));
        self.database.write(move |sql| sql.ask_download(&name, &work)).await
    }
    /// Ask to move each of `files` to its path below `folder`, names with
    /// slashes between them, as the download `name`.
    pub(super) async fn ask_move(
        &self,
        name: &'static str,
        folder: &std::path::Path,
        files: &[(FileId, &str)],
    ) -> Result<(), DbError> {
        let files = files
            .iter()
            .map(|(file, path)| {
                let names = path.split('/').map(str::to_owned);
                (*file, RelativePath::new(names).unwrap())
            })
            .collect();
        let work = DownloadWork::Move { folder: folder.to_owned(), files };
        self.database.write(move |sql| sql.ask_download(name, &work)).await
    }
    /// Ask to pin `file` and run the downloads until nothing more can run,
    /// with no worker beside them. What failed the pin, if it failed.
    pub(super) async fn pin(&self, file: &FileRef) -> Result<(), PendingRecord> {
        self.files.stop_background_for_counts().await;
        self.ask_pin(file).await.unwrap();
        self.files.inner.run_downloads().await.unwrap();
        match self.download(&asked(file)).await {
            None => Ok(()),
            Some((_, Some(record))) => Err(record),
            Some((download, None)) => panic!("something holds the pin: {download:?}"),
        }
    }
    /// The download `name`, with what its last try left, while the app asks
    /// for it.
    pub(super) async fn download(&self, name: &str) -> Option<(Download, Option<PendingRecord>)> {
        let subject = |id| PendingSubject::Download { id };
        let (queue, _) = self.files.inner.database.download_queue(subject).await.unwrap();
        queue.into_iter().find(|(download, _)| download.name == name)
    }
    /// The phase of each download, in queue order, with what it waits for, as
    /// the app's SQL reads them.
    pub(super) async fn download_phases(&self) -> Vec<(String, Option<String>)> {
        self.database
            .read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT phase,wait FROM coven_download_phases ORDER BY position",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .await
            .unwrap()
    }
    /// Each download's name, kind and state, in queue order, as the app's SQL
    /// reads them.
    pub(super) async fn download_queue(&self) -> Vec<(String, String, String)> {
        self.database
            .read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT name,kind,state FROM coven_downloads ORDER BY position",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?)
            })
            .await
            .unwrap()
    }
    /// Pause downloads, or resume them, in a write as the app does.
    pub(super) async fn set_downloads_paused(&self, paused: bool) {
        self.database.write(move |sql| sql.set_downloads_paused(paused)).await.unwrap();
    }
    /// Run the downloads until `file`'s request reaches byte `at` of its
    /// stored object, and then do `stop`, which stops the run.
    pub(super) async fn stopped_at(
        &self,
        file: &FileRef,
        at: u64,
        stop: impl std::future::Future<Output = ()>,
    ) {
        let (observed, held) = tokio::sync::oneshot::channel();
        let (_resume, resumed) = tokio::sync::oneshot::channel();
        self.storage.hold_body_at(self.path(file), at, observed, resumed).await;
        let run = self.files.inner.run_downloads();
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => panic!("the download was not held: {result:?}"),
            held = held => held.unwrap(),
        }
        let (ran, ()) = tokio::join!(run, stop);
        ran.unwrap();
    }
}

/// The name under which `Fixture::ask_pin` asks for `file`'s pin.
pub(super) fn asked(file: &FileRef) -> String {
    file.id().to_string()
}

/// `b` connected to `a`'s storage, with no worker: only explicit runs
/// download.
pub(super) async fn connect(b: &Fixture, a: &Fixture) {
    b.files.stop_background_for_counts().await;
    let storage = Arc::new(
        a.storage
            .with_cooldown(b.files.inner.waits.clone())
            .with_transfers(b.files.inner.transfers.clone()),
    );
    b.files.set_storage(Some(storage), std::future::ready(Ok(()))).await.unwrap();
}
