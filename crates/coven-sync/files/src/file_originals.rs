//! The person's originals on the computer that keeps the store (§20.3): the
//! setup that makes the files here stored, and the list of originals that the
//! computer can't serve.

use super::file_failure::upload_subject;
use crate::files::{Files, FilesInner};
use coven_database::{DbError, RetrySubject};
use coven_foundation::files::OriginalProblem;
use coven_foundation::id_source::FileId;
use coven_kept_objects::OriginalProblemWatch;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use tokio::sync::watch;

/// A person's original that the computer keeping the store can't serve (§20.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnavailableOriginal {
    /// Where the original was when it was staged.
    pub path: PathBuf,
    /// What is wrong with it.
    pub problem: OriginalProblem,
    /// This device's files over it: none when only other devices' records, as
    /// of a circle this computer isn't in, name its object.
    pub files: Vec<FileId>,
}

impl Files {
    /// Make this computer keep the store, whose storage folder is there: each
    /// file on this device only is stored from here on, and each queued
    /// upload, download, move and request to keep a file here ends (§20.3). Call it
    /// where no transfer runs (`set_storage`'s `ready`). Then the originals
    /// are checked in the background, so those missing by now are listed.
    pub async fn keep_store(&self) -> Result<(), DbError> {
        self.inner.database.keep_store(upload_subject).await?;
        let ended = |subject: &RetrySubject| {
            matches!(
                subject,
                RetrySubject::Upload(_) | RetrySubject::Pin(_) | RetrySubject::Download(_)
            )
        };
        self.inner.waits.retain(|subject| !ended(subject));
        self.inner.retain_change_waits(|subject| !ended(subject));
        self.inner.waits.retain_kept_failures(&BTreeSet::new());
        self.inner.check_originals.send_modify(|checks| *checks += 1);
        Ok(())
    }

    /// The person's originals that this computer, which keeps the store, can't
    /// serve, by path: what opening, requests and reads found since the store
    /// opened. Empty on another device. Checks nothing now.
    pub async fn original_problems(&self) -> Result<Vec<UnavailableOriginal>, DbError> {
        self.inner.check_open()?;
        let listed = self.inner.objects.unavailable();
        let objects =
            listed
                .iter()
                .map(|listed| {
                    listed.object.device().zip(listed.object.object_id()).ok_or(
                        DbError::Invariant { what: "a described object is a file of a device" },
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
        let files = self.inner.database.files_stored_at(objects).await?;
        // Two stagings of one original are two objects over it.
        let mut originals = BTreeMap::<_, BTreeSet<FileId>>::new();
        for (listed, files) in listed.into_iter().zip(files) {
            originals.entry((listed.original, listed.problem)).or_default().extend(files);
        }
        Ok(originals
            .into_iter()
            .map(|((path, problem), files)| UnavailableOriginal {
                path,
                problem,
                files: files.into_iter().collect(),
            })
            .collect())
    }

    /// Check each original on that list again, its size and modification time
    /// and the chunks that failed, and return the list as it then stands.
    pub async fn check_originals(&self) -> Result<Vec<UnavailableOriginal>, DbError> {
        self.inner.check_open()?;
        self.inner.objects.check_unavailable().await?;
        self.original_problems().await
    }

    /// A watch on that list.
    pub fn watch_original_problems(&self) -> OriginalProblemWatch {
        self.inner.objects.watch()
    }
}

/// Check the size and modification time of each original that an object is
/// made from, as the store opens and again once a setup stored the files here,
/// until the files close.
pub(super) async fn check_originals(owner: Weak<FilesInner>, mut stopping: watch::Receiver<bool>) {
    let Some(mut checks) = owner.upgrade().map(|owner| owner.check_originals.subscribe()) else {
        return;
    };
    loop {
        checks.borrow_and_update();
        let Some(inner) = owner.upgrade() else { return };
        tokio::select! {
            biased;
            _ = stopping.changed() => return,
            checked = inner.check_every_original() => if let Err(error) = checked {
                let bugs = inner.database.bugs();
                if !coven_foundation::task::report_carried(bugs.as_ref(), &error) {
                    tracing::warn!(%error, "checking the originals of the store's files failed");
                }
            },
        }
        drop(inner);
        tokio::select! {
            biased;
            _ = stopping.changed() => return,
            changed = checks.changed() => if changed.is_err() { return },
        }
    }
}

impl FilesInner {
    async fn check_every_original(self: &Arc<Self>) -> Result<(), DbError> {
        if !self.database.keeps_store().await? {
            return Ok(());
        }
        Ok(self.objects.check_all(self.directory.id()).await?)
    }
}
