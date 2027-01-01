//! Serving the store from the computer that keeps it (§20.2).
use crate::*;

impl CovenHandle {
    /// Serve the store to its members' devices from this computer, which
    /// keeps it, until `stop_serving` or the store closes; `stop_sync` leaves
    /// it served. `options` names the address to listen on, the local addresses
    /// and the external one at which devices reach this computer, and what the
    /// person calls it. Codes made from now on carry the name and those
    /// addresses, and each device hears them as it connects.
    ///
    /// A call while the store is served at the same address changes the name
    /// and the addresses, tells them on the open connections, and leaves those
    /// open. With another address to listen on,
    /// the running server stops first, and a call that then fails leaves the
    /// store unserved. `ServingError::NotKeeping` on a device that doesn't keep
    /// the store, and `ServingError::NotServing` with why the server can't
    /// start, such as another program on the port or a call that names no
    /// address of this computer.
    pub async fn start_serving(&self, options: ServingOptions) -> Result<Serving, ServingError> {
        self.storage.start_serving(options).await
    }
    /// Stop serving the store: each connection ends, and this returns once
    /// they have. A store that isn't served stays so.
    pub async fn stop_serving(&self) -> Result<(), ServingError> {
        self.storage.stop_serving().await
    }
    /// How this computer serves the store now, or `None` while it doesn't.
    /// The store's sync state says whether history stopped this device: the
    /// server then judges devices by the history that this computer has.
    pub fn serving(&self) -> Option<Serving> {
        self.storage.serving()
    }
}
