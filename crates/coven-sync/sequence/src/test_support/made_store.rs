//! Stores a test process makes once: each group of installations that starts
//! from one copies its storage, its ids and its installations' files and keys.

use super::{Dependencies, GroupState};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_foundation::files::{StoreDirectories, StoreFiles};
use coven_storage::{
    test_utils::{MemoryCopy, MemoryStorage, MemoryStorageBuilder},
    CloudProvider, Storage,
};
use std::future::Future;
use tokio::sync::OnceCell;

/// One state of a store, which a test process makes once for each provider
/// its groups reach, a static of the group's test support. Every copy is the
/// same store: the same ids and the same keys.
pub struct MadeStores<T = ()> {
    s3: OnceCell<MadeStore<T>>,
    dropbox: OnceCell<MadeStore<T>>,
}

/// A store as its group left it: how many ids the group had made, what the
/// storage held, each installation once closed, and what tests need to know
/// of it, such as a circle's id.
pub struct MadeStore<T = ()> {
    ids: u64,
    storage: MemoryCopy,
    installations: Vec<MadeInstallation>,
    known: T,
}

struct MadeInstallation {
    files: StoreFiles,
    identity: MemberIdentity,
    ring: StoreKeyring,
}

/// A closed installation of a group's copy of a made store: its directory,
/// its member, and the store keys its custody held.
pub struct CopiedInstallation {
    pub temp: tempfile::TempDir,
    pub identity: MemberIdentity,
    pub ring: StoreKeyring,
}

impl<T: Clone> MadeStores<T> {
    /// A state no group has asked for yet.
    pub const fn new() -> Self {
        Self { s3: OnceCell::const_new(), dropbox: OnceCell::const_new() }
    }

    /// Copy this state into `group`, a new one, which keeps its own storage
    /// choices and clock, and return the store's installations there, closed,
    /// with what the store's maker told of it.
    /// The first call for a provider makes the store with `make`, in a group
    /// over the storage it is given; a call made meanwhile waits for it.
    pub async fn copy_into<const N: usize, F: Future<Output = MadeStore<T>>>(
        &self,
        group: &GroupState,
        make: impl FnOnce(MemoryStorageBuilder) -> F,
    ) -> ([CopiedInstallation; N], T) {
        let provider = group.storage.config().provider();
        let made = match provider {
            CloudProvider::S3 => &self.s3,
            CloudProvider::Dropbox => &self.dropbox,
            other => panic!("no group's storage is on {other:?}"),
        };
        let made = made.get_or_init(|| make(MemoryStorage::builder().provider(provider))).await;
        assert_eq!(group.ids.made(), GroupState::NEW_IDS, "a made store goes into a new group");
        group.ids.skip_to(made.ids);
        group.storage.hold(&made.storage).await;
        let copied: Vec<_> = made
            .installations
            .iter()
            .map(|installation| {
                let temp = tempfile::tempdir().unwrap();
                StoreDirectories::new(temp.path().into(), group.bugs.clone())
                    .publish_store_files(group.store, &installation.files)
                    .unwrap();
                CopiedInstallation {
                    temp,
                    identity: installation.identity.clone(),
                    ring: installation.ring.clone(),
                }
            })
            .collect();
        let count = copied.len();
        let copied = copied
            .try_into()
            .unwrap_or_else(|_| panic!("the made store has {count} installations"));
        (copied, made.known.clone())
    }
}

impl GroupState {
    /// This group's store as it stands, with `installations`, which this
    /// closes, and what tests need to know of it.
    pub async fn made<const N: usize, T>(
        &self,
        installations: [&Dependencies; N],
        known: T,
    ) -> MadeStore<T> {
        let mut closed = Vec::with_capacity(N);
        for installation in installations {
            installation.database.close().await.unwrap();
            closed.push(MadeInstallation {
                files: installation.directory.read_files().unwrap(),
                identity: installation.member.read().unwrap().unwrap(),
                ring: installation.keys.read().unwrap().unwrap(),
            });
        }
        MadeStore {
            ids: self.ids.made(),
            storage: self.storage.copy().await,
            installations: closed,
            known,
        }
    }
}
