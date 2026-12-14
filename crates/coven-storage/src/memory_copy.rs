//! A copy of what a memory storage durably holds, which a test process makes
//! of a state it built once, for each test that starts from it, and another
//! connection to a memory storage's objects.
use super::*;

impl MemoryStorage {
    /// A new storage at this one's location that holds a copy of what this
    /// one durably holds: its objects, its uploads in progress, the accounts
    /// it gives access to and the access it retained, its folder's name and
    /// location marker, and the id its next object or upload takes. A write
    /// to either storage leaves the other's objects as they were. `clock`
    /// times the copy's publications, and the copy's requests, faults, gates,
    /// holds and sign-ins start as a new storage's do.
    pub async fn copy(&self, clock: ClockRef) -> MemoryStorage {
        let copied = {
            let state = self.provider.state.lock().await;
            MemoryState {
                location_marker: state.location_marker.clone(),
                folder_name: state.folder_name.clone(),
                objects: state.objects.copy(),
                uploads: state.uploads.clone(),
                next: state.next,
                accounts: state.accounts.clone(),
                retained_access: state.retained_access.clone(),
                ..MemoryState::new()
            }
        };
        let mut provider = self.provider.another_connection();
        provider.clock = clock;
        provider.state = Arc::new(Mutex::new(copied));
        Self::from_memory(Arc::new(provider))
    }
}

impl MemoryProvider {
    /// Another connection to this provider's location and objects, with its
    /// own network, sign-in and requests, each as a new storage's starts:
    /// another device's (`MemoryStorage::for_device`), or a copy's before
    /// it takes objects of its own.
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
