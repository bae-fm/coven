//! Deleting a store from this device without losing unsent work (E1).

use crate::*;
use coven_base::reported_stop;
use coven_database::DeviceStop;
use coven_foundation::files::{DeletionStep, StoreDirAccess};
#[cfg(any(test, feature = "test-utils"))]
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::progress::{reporting, ProgressReport};
use coven_storage::{OwnComputerAccess, StorageCredentials};

pub use coven_foundation::files::IfUnsent;

impl CovenHandle {
    /// The writes and files this device committed and has not uploaded, from
    /// one committed snapshot: what deleting the store would lose. With storage
    /// set up, `delete_store(IfUnsent::Refuse)` refuses with these counts.
    /// Available while disconnected.
    pub async fn unsent_work(&self) -> CovenResult<UnsentWork> {
        self.database.unsent().await.map_err(CovenError::from)
    }

    /// The same pre-built query, live (E4).
    pub fn subscribe_unsent_work(&self) -> LiveQuery<UnsentWork, CovenError> {
        self.database.subscribe_unsent()
    }

    /// Deletes this store from this device. With storage set up, a location
    /// recorded without credentials is refused with `SignInRequired`; then
    /// unsent writes and files are refused unless `unsent` discards them;
    /// both change nothing. The deletion then records itself in the store's
    /// directory and publishes this device's removal (§14.1), waiting until
    /// it applies. A failure before the removal is journaled removes the
    /// record and is `Sync`, the store as it was. From the journal on the
    /// deletion only goes forward: a failure closes the handle and is
    /// `Unfinished`, and the store lists as being deleted, refuses opens and
    /// is finished by `CovenBuilder::resume_deletion` (§11.6). A device
    /// already stopped for good publishes nothing, nor does one that finds
    /// its removal, or a replacement of its member's keys, as it connects or
    /// publishes, in a slot it reads or by the scan for its store keys
    /// (§13.1). Once the removal applied, or with no storage set up, it closes
    /// this handle, a failure there being `Closing`, and deletes as
    /// `Coven::discard_store`. The call runs to its end even if the app drops
    /// its future. Closing the store while the removal is being published ends
    /// it there: the call fails `Unfinished`, and the deletion stays recorded.
    /// Only this device leaves: the person's restore code and S3 key in iCloud
    /// Keychain stay for their other devices (§13.1). On the computer that
    /// keeps the store the call publishes no removal: the store's storage goes
    /// with it, and no other device reaches the store again (§20.3).
    ///
    /// `on_progress` is called on this task as the store's files are deleted:
    /// with their count as the deletion of files starts, and as they go (E1).
    /// A call that fails before then calls it never.
    pub async fn delete_store(
        &self,
        unsent: IfUnsent,
        on_progress: impl Fn(Progress<DeletionStep>),
    ) -> Result<(), StoreDeletionError> {
        reporting(self.clock.clone(), |report| self.leave(unsent, report), on_progress).await
    }

    /// Delete the store from this device and leave it, as `delete_store`
    /// does, or finish a deletion recorded with `unsent`, in a task of its
    /// own that runs to its end even if the caller stops waiting. The files'
    /// deletion reports into `report`.
    async fn leave(
        &self,
        unsent: IfUnsent,
        report: ProgressReport<DeletionStep>,
    ) -> Result<(), StoreDeletionError> {
        let handle = self.clone();
        let bugs = self.database.bugs().clone();
        crate::task::spawn_completing("delete the store", bugs, async move {
            handle.leaving(unsent, report).await
        })
        .await?
    }

    async fn leaving(
        &self,
        unsent: IfUnsent,
        mut report: ProgressReport<DeletionStep>,
    ) -> Result<(), StoreDeletionError> {
        if let Some(location) = self.codes.location().await? {
            let connection = self.codes.connection().await?;
            // Nobody removes the device on the computer that keeps the store,
            // and its storage goes with it: there is nothing to publish.
            let keeps = connection.as_ref().is_some_and(|data| {
                matches!(
                    data.credentials,
                    StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(_))
                )
            });
            let stopped = self.database.device_stop().await.map_err(SyncError::from)?.is_some();
            let journaled =
                stopped || coven_sync::removal_journaled(&self.database, self.device).await?;
            if connection.is_none() && !stopped {
                if !journaled {
                    self.forget_deletion().await?;
                }
                return Err(StoreDeletionError::SignInRequired(location.provider()));
            }
            if !journaled {
                let work = self.database.unsent().await.map_err(SyncError::from)?;
                if unsent == IfUnsent::Refuse && !work.is_empty() {
                    self.forget_deletion().await?;
                    return Err(StoreDeletionError::Unsent(work));
                }
                #[cfg(any(test, feature = "test-utils"))]
                let gate = lock_unpoisoned(&self.deletion_gate).take();
                self.codes
                    .while_open("record the deletion", move |directory| {
                        #[cfg(any(test, feature = "test-utils"))]
                        if let Some(gate) = gate {
                            gate();
                        }
                        directory.record_deletion(unsent)
                    })
                    .await?;
            }
            // A device stopped for good has nothing left to remove.
            if !stopped && !keeps {
                let retired = async {
                    self.storage.connected().await?;
                    self.storage.retire().await
                }
                .await;
                if let Err(error) = retired {
                    self.retiring_ended(error).await?;
                }
            }
        }
        self.close().await.map_err(StoreDeletionError::Closing)?;
        let directory = self.directory.clone();
        let keychain = self.keychain.clone();
        let bugs = self.database.bugs().clone();
        crate::task::blocking_completing("delete the store", bugs, move || {
            crate::delete::<StoreDeletionError>(&directory, &keychain, Some(&mut report))
        })
        .await?
    }

    /// Connecting or publishing the removal ended with `error`. A close that
    /// ended it leaves the record. When nothing is left to publish, the
    /// deletion goes on. Otherwise it failed: before the removal is journaled
    /// nothing in storage changed, so the record goes and the store is as it
    /// was. From the journal on it only goes forward: the handle closes, and
    /// the record stays for `resume_deletion`.
    async fn retiring_ended(&self, error: SyncError) -> Result<(), StoreDeletionError> {
        // A close ended the removal where it waited: the record stays, as
        // after a crash, and `resume_deletion` goes on from it.
        if matches!(
            error,
            SyncError::SecureStorage(KeyError::StoreClosed)
                | SyncError::Database(DbError::StoreClosed)
        ) {
            return Err(StoreDeletionError::Unfinished(error));
        }
        // `Removed` is how publishing the removal ends once it applies. It is
        // also the answer where history doesn't name this device as one of the
        // store's, so there is no registration to remove: it was never
        // admitted (§13.2), or it or its member was removed (§14.1), which the
        // scan for store keys finds too (§13.1). A device whose member's keys
        // were replaced can sign no removal that another device accepts
        // (§11.6). A stop that the error doesn't report, the applied state
        // does.
        if matches!(
            reported_stop(&error),
            Some(DeviceStop::Removed(_) | DeviceStop::MemberKeysReplaced)
        ) {
            return Ok(());
        }
        let journaled = match self.database.device_stop().await {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => coven_sync::removal_journaled(&self.database, self.device).await,
            Err(read) => Err(read.into()),
        };
        Err(match journaled {
            Ok(false) => match self.forget_deletion().await {
                Ok(()) => StoreDeletionError::from(error),
                Err(cleanup) => StoreDeletionError::from(SyncError::cleanup(error, cleanup)),
            },
            Ok(true) => StoreDeletionError::Unfinished(match self.close().await {
                Ok(()) => error,
                Err(cleanup) => SyncError::cleanup(error, cleanup),
            }),
            // Whether the removal was journaled can't be read: the record
            // stays, and the store lists as being deleted.
            Err(read) => StoreDeletionError::Unfinished(SyncError::cleanup(error, read)),
        })
    }

    /// Remove the deletion's record: it ended before its removal was
    /// journaled. An absent record succeeds.
    async fn forget_deletion(&self) -> Result<(), SyncError> {
        let directory = self.directory.clone();
        let bugs = self.database.bugs().clone();
        crate::task::blocking_completing("forget the deletion", bugs, move || {
            directory.forget_deletion()
        })
        .await
        .map_err(SyncError::from)?
        .map_err(SyncError::from)
    }
}
