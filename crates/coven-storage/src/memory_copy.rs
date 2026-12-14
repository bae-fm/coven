//! A copy of what a memory storage durably holds, as plain data, which a test
//! process takes of a state it built once and builds a storage from for each
//! test that starts from it, and another connection to a memory storage's
//! objects.
use super::*;

/// What a memory storage durably holds, with its location and transfer
/// choices (`MemoryStorage::copy`): its objects, its uploads in progress, the
/// accounts it gives access to and the access it retained, its folder's name
/// and location marker, and the id its next object or upload takes.
pub(super) struct MemoryCopy {
    config: StorageConfig,
    single_limit: u64,
    part_size: usize,
    independent_parts: bool,
    whole_part_reads: bool,
    listing_page: usize,
    account: Account,
    location_marker: Option<Vec<u8>>,
    folder_name: String,
    objects: BTreeMap<ObjectPath, Object>,
    uploads: BTreeMap<u64, Pending>,
    next: u64,
    accounts: BTreeMap<String, AccountAccess>,
    retained_access: BTreeMap<String, Vec<RetainedAccess>>,
}

impl MemoryCopy {
    /// The location of the storage this copy was taken of.
    pub(super) fn config(&self) -> &StorageConfig {
        &self.config
    }
}

impl MemoryStorage {
    /// What this storage durably holds now (`MemoryCopy`).
    pub(super) async fn copy(&self) -> MemoryCopy {
        let provider = &self.provider;
        let state = provider.state.lock().await;
        MemoryCopy {
            config: provider.config.clone(),
            single_limit: provider.single_limit,
            part_size: provider.part_size,
            independent_parts: provider.independent_parts,
            whole_part_reads: provider.whole_part_reads,
            listing_page: provider.listing_page,
            account: provider.account.clone(),
            location_marker: state.location_marker.clone(),
            folder_name: state.folder_name.clone(),
            objects: state.objects.held().clone(),
            uploads: state.uploads.clone(),
            next: state.next,
            accounts: state.accounts.clone(),
            retained_access: state.retained_access.clone(),
        }
    }

    /// A new storage that holds what `copy` holds, timed by `clock`: a write
    /// to it leaves the storage the copy was taken of as it was, and its
    /// requests, faults, gates, holds and sign-ins start as a new storage's
    /// do.
    pub(super) fn from_copy(copy: &MemoryCopy, clock: ClockRef) -> MemoryStorage {
        let state = MemoryState {
            location_marker: copy.location_marker.clone(),
            folder_name: copy.folder_name.clone(),
            objects: memory_objects::MemoryObjects::holding(copy.objects.clone()),
            uploads: copy.uploads.clone(),
            next: copy.next,
            accounts: copy.accounts.clone(),
            retained_access: copy.retained_access.clone(),
            ..MemoryState::new()
        };
        Self::from_memory(Arc::new(MemoryProvider {
            config: copy.config.clone(),
            online: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            single_limit: copy.single_limit,
            part_size: copy.part_size,
            independent_parts: copy.independent_parts,
            whole_part_reads: copy.whole_part_reads,
            listing_page: copy.listing_page,
            requests: Arc::new(tokio::sync::watch::channel(0).0),
            request_trace: Arc::new(std::sync::Mutex::new(Vec::new())),
            active_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            peak_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            account: copy.account.clone(),
            clock,
            tokens: Arc::new(Mutex::new(None)),
            s3_key: Arc::new(Mutex::new(None)),
            state: Arc::new(Mutex::new(state)),
        }))
    }
}

impl MemoryProvider {
    /// Another connection to this provider's location and objects, with its
    /// own network, sign-in and requests, each as a new storage's starts:
    /// another device's (`MemoryStorage::for_device`).
    pub(super) fn another_connection(&self) -> Self {
        Self {
            online: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            tokens: Arc::new(Mutex::new(None)),
            s3_key: Arc::new(Mutex::new(None)),
            requests: Arc::new(tokio::sync::watch::channel(0).0),
            request_trace: Arc::new(std::sync::Mutex::new(Vec::new())),
            active_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            peak_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            ..self.clone()
        }
    }
}
