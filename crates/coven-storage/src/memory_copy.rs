//! A copy of what a memory storage durably holds, as plain data, which a test
//! process takes of a state it built once and builds a storage from for each
//! test that starts from it, and the new connections to a memory storage's
//! objects that a built storage, a copy and another device start with.
use super::*;

/// What every connection to a memory storage keeps as it is: its location,
/// its transfer choices and the account it acts as.
#[derive(Clone)]
pub(super) struct MemoryChoices {
    pub(super) config: StorageConfig,
    pub(super) single_limit: u64,
    pub(super) part_size: usize,
    /// Whether its sessions' parts are independent, as an S3 multipart
    /// upload's are, rather than taken in order.
    pub(super) independent_parts: bool,
    /// Whether a read moves every part it touches whole, as CloudKit's do.
    pub(super) whole_part_reads: bool,
    pub(super) listing_page: usize,
    pub(super) account: Account,
}

/// What a memory storage durably holds, with its choices
/// (`MemoryStorage::copy`): its objects, its uploads in progress, the
/// accounts it gives access to and the access it retained, its folder's name
/// and location marker, and the id its next object or upload takes.
pub struct MemoryCopy {
    choices: MemoryChoices,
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
        &self.choices.config
    }
}

impl MemoryStorage {
    /// What this storage durably holds now (`MemoryCopy`).
    pub async fn copy(&self) -> MemoryCopy {
        let provider = &self.provider;
        let state = provider.state.lock().await;
        MemoryCopy {
            choices: provider.choices.clone(),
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
        let mut state = MemoryState::new();
        state.hold(copy);
        Self::from_memory(Arc::new(MemoryProvider::new_connection(
            copy.choices.clone(),
            clock,
            Arc::new(Mutex::new(state)),
        )))
    }

    /// Hold what `copy` holds in this storage, which holds nothing yet and
    /// keeps its own transfer choices, clock, requests, faults, gates and
    /// sign-ins: a test that chose these starts from a state its process
    /// built once. Panics when this storage holds an object or an upload, or
    /// is at another location than the storage the copy was taken of.
    pub async fn hold(&self, copy: &MemoryCopy) {
        assert!(self.serves(copy.config()), "the copy is of storage at {:?}", copy.config());
        let mut state = self.provider.state.lock().await;
        assert!(
            state.objects.held().is_empty() && state.uploads.is_empty(),
            "storage that holds a copy holds nothing before it"
        );
        state.hold(copy);
    }
}

impl MemoryState {
    /// Hold what `copy` holds in place of what this state durably held.
    fn hold(&mut self, copy: &MemoryCopy) {
        self.location_marker = copy.location_marker.clone();
        self.folder_name = copy.folder_name.clone();
        self.objects = memory_objects::MemoryObjects::holding(copy.objects.clone());
        self.uploads = copy.uploads.clone();
        self.next = copy.next;
        self.accounts = copy.accounts.clone();
        self.retained_access = copy.retained_access.clone();
    }
}

impl MemoryProvider {
    /// A connection with `choices` to the objects of `state`, timed by
    /// `clock`, whose network, sign-in and requests each start as a new
    /// storage's do.
    pub(super) fn new_connection(
        choices: MemoryChoices,
        clock: ClockRef,
        state: Arc<Mutex<MemoryState>>,
    ) -> Self {
        Self {
            choices,
            online: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            relayed: Arc::new(tokio::sync::watch::channel(false).0),
            requests: Arc::new(tokio::sync::watch::channel(0).0),
            request_trace: Arc::new(std::sync::Mutex::new(Vec::new())),
            active_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            peak_requests: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            clock,
            tokens: Arc::new(Mutex::new(None)),
            s3_key: Arc::new(Mutex::new(None)),
            account_changes: tokio::sync::watch::channel(0).0,
            state,
        }
    }

    /// Another connection to this provider's location and objects, with its
    /// own network, sign-in and requests, each as a new storage's starts:
    /// another device's (`MemoryStorage::for_device`).
    pub(super) fn another_connection(&self) -> Self {
        Self::new_connection(self.choices.clone(), self.clock.clone(), self.state.clone())
    }
}
