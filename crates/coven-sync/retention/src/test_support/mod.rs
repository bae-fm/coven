//! The retention part's test support: its pass, and a group of devices that
//! create a store, administer changes, admit members and run retention
//! through `Retention` and the parts below it alone, with no rotation,
//! provider access, invite or pairing step of any part above.

use crate::Retention;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::OperationId;
use coven_format::admin::{MemberRole, StoreChange};
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_history::Session;
use coven_sync_operations::test_support::{admission, OperationsDevice, OperationsGroup};
pub use coven_sync_sequence::test_support::{insert, pin, pins, rows};
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};

impl Retention {
    /// The pass's steps through the retention part and the parts below it:
    /// the operations part's, then `retain`. The full pass runs `retain`
    /// after the invites part's steps as well, which this part does not
    /// sit above; see `SequenceSync::pass`.
    pub async fn pass_steps(&self, session: &mut Session) -> Result<(), SyncError> {
        if let Some((mut ring, member)) = self.operations.pass_steps(session).await? {
            self.retain(session, &mut ring, &member).await?;
        }
        Ok(())
    }

    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        self.pass_steps(&mut session).await?;
        Ok(history.end_pass(&session))
    }

    /// Retry an operation and run this part's pass, as the app's retry does
    /// through a write.
    pub async fn retry_pending_operation(
        &self,
        id: OperationId,
    ) -> Result<SequenceStatus, SyncError> {
        self.history.retry_operation(id).await?;
        self.pass().await
    }
}

/// Insert a 256 KiB note with the id `id`. A store snapshot holding it is
/// followed only after tens of KiB of slots (§16.2), so the passes of a test
/// that takes its snapshots by hand take none of their own. The note stays
/// below the first snapshot's 1 MiB of slots.
pub async fn insert_large_note(database: &coven_database::StoreDatabase, id: &'static str) {
    database
        .write(move |sql| {
            sql.execute("INSERT INTO notes(id,title) VALUES(?1,?2)", (id, "x".repeat(256 * 1024)))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// A group of installations of one store that reach one memory storage and
/// run `Retention` and the parts below it: they create the store, administer
/// changes, admit members, run operations and retain slots, snapshots and
/// files, and no step of rotation, provider access, invites or pairings
/// runs. Ana creates the store.
pub struct RetentionGroup {
    pub base: OperationsGroup,
}

impl std::ops::Deref for RetentionGroup {
    type Target = OperationsGroup;

    fn deref(&self) -> &OperationsGroup {
        &self.base
    }
}

impl std::ops::DerefMut for RetentionGroup {
    fn deref_mut(&mut self) -> &mut OperationsGroup {
        &mut self.base
    }
}

/// One installation of a [`RetentionGroup`].
pub struct RetentionDevice {
    pub inner: OperationsDevice,
    pub retention: Retention,
}

impl std::ops::Deref for RetentionDevice {
    type Target = OperationsDevice;

    fn deref(&self) -> &OperationsDevice {
        &self.inner
    }
}

impl Default for RetentionGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl RetentionGroup {
    pub fn new() -> Self {
        Self { base: OperationsGroup::new() }
    }

    /// Make a breaking migration of installations opened from now on journal
    /// the raises that passes publish.
    pub fn journal_raises(&self) {
        self.base.journal_raises(Retention::migration_operation);
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> RetentionDevice {
        RetentionDevice::over(self.base.device(seed).await)
    }

    /// Ana's laptop: a second device of `ana`'s member, open and registered.
    pub async fn laptop(&self, ana: &RetentionDevice) -> RetentionDevice {
        let (temp, _) = self.directory();
        let laptop = self.open(temp, ana.identity.clone()).await;
        laptop
            .operations
            .administer(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
            .await
            .unwrap();
        laptop
    }

    /// Close `device` and open its installation again at the group's current
    /// schema version.
    pub async fn reopen(&self, device: RetentionDevice) -> RetentionDevice {
        RetentionDevice::over(self.base.reopen(device.inner).await)
    }

    /// An installation of `identity` in `temp` whose custody holds the
    /// store's keys.
    pub async fn open(&self, temp: tempfile::TempDir, identity: MemberIdentity) -> RetentionDevice {
        RetentionDevice::over(self.base.open(temp, identity).await)
    }

    /// An installation of `identity` in `temp` whose store custody holds
    /// `ring`, reading `clock`.
    pub async fn open_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        clock: coven_foundation::clock::ClockRef,
    ) -> RetentionDevice {
        RetentionDevice::over(self.base.open_with_clock(temp, identity, ring, storage, clock).await)
    }

    /// An installation of `identity` in `temp` over `database`, whose store
    /// custody holds `ring`.
    pub async fn attach(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: coven_database::StoreDatabase,
    ) -> RetentionDevice {
        RetentionDevice::over(self.base.attach(temp, identity, ring, storage, database).await)
    }

    /// Ana's installation in this new group, after she made the store: a copy
    /// of the one this test process made.
    pub async fn created(&self) -> RetentionDevice {
        RetentionDevice::over(self.base.created().await)
    }

    /// Ana's and Ben's installations in this new group, after she made the
    /// store and admitted him ([`Self::admit`]): copies of the ones this test
    /// process made.
    pub async fn admitted(&self) -> (RetentionDevice, RetentionDevice) {
        static ADMITTED: MadeStores = MadeStores::new();
        let ([ana, ben], ()) = ADMITTED
            .copy_into(self, |storage| async move {
                let group = Self { base: OperationsGroup::on(storage) };
                let (ana, ben) = (group.device(1).await, group.device(2).await);
                group.create(&ana).await;
                group.admit(&ana, &ben).await;
                group.made([&ana, &ben], ()).await
            })
            .await;
        (self.open_copy(ana).await, self.open_copy(ben).await)
    }

    /// Open an installation of this group's copy of a made store, at the
    /// group's schema version.
    pub async fn open_copy(&self, copied: CopiedInstallation) -> RetentionDevice {
        RetentionDevice::over(self.base.open_copy(copied).await)
    }

    /// Ana admits `ben` as an admin, with access of the store's kind, and
    /// both run this part's pass.
    pub async fn admit(&self, ana: &RetentionDevice, ben: &RetentionDevice) {
        let admission =
            admission(ben, MemberRole::Admin, self.admitted_access(&ben.identity), "Ben");
        ana.operations.administer_admission(admission).await.unwrap();
        ben.retention.pass().await.unwrap();
        ana.retention.pass().await.unwrap();
    }
}

impl RetentionDevice {
    fn over(inner: OperationsDevice) -> Self {
        let dependencies = &inner.dependencies;
        let retention = Retention::new(
            dependencies.history.clone(),
            inner.sequence.clone(),
            inner.operations.clone(),
            dependencies.database.clone(),
            dependencies.storage.clone(),
            dependencies.member.clone(),
            dependencies.directory.clone(),
            dependencies.device,
            dependencies.state.clone(),
            dependencies.clock.clone(),
            dependencies.ids.clone(),
            dependencies.waits.clone(),
        );
        Self { inner, retention }
    }

    /// The floor storage holds, which must exist.
    pub async fn stored_floor(&self) -> coven_sync_objects::floor_object::FloorObject {
        self.history.stored_floor(&self.identity).await
    }
}

/// Check that a pass of `device`'s part, with nothing new to do, makes two
/// requests, moves no bytes, decodes nothing and commits nothing.
pub async fn assert_idle_work(device: &RetentionDevice) {
    let requests = device.storage.request_count();
    let received: usize = device.storage.received_buffers().await.iter().sum();
    let transferred = device.storage.transferred().await;
    device.work.take();
    let counter = coven_foundation::test_work::Counter::new();
    assert!(matches!(
        counter.run(device.retention.pass()).await.unwrap(),
        SequenceStatus::Synced { .. }
    ));
    assert_eq!(device.storage.request_count() - requests, 2);
    assert_eq!(device.storage.received_buffers().await.iter().sum::<usize>(), received);
    assert_eq!(device.storage.transferred().await, transferred);
    assert_eq!(counter.take(), coven_foundation::test_work::Counts::default());
    assert_eq!(device.work.take().commits, 0);
}

/// Faults refusing every snapshot `device` would create of `audiences`.
pub fn refuse_snapshots(
    group: &RetentionGroup,
    device: &RetentionDevice,
    audiences: &[coven_merge::Audience],
) -> coven_storage::test_utils::Faults {
    coven_sync_history::test_support::refuse_snapshots(group.store, device.device, audiences)
}
