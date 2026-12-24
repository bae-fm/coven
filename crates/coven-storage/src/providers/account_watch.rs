//! The account a provider signs in to outside coven (§6.7, Appendix E.1).

use tokio::sync::watch;

/// One location's watch of the account its provider signs in to outside
/// coven, as the person signs in to iCloud in the device's settings. The
/// platform's registration ends as the watch drops.
pub struct AccountWatch {
    /// How many times the account has changed since the watch started.
    changes: watch::Receiver<u64>,
    _registration: Box<dyn Send + Sync>,
}

impl AccountWatch {
    /// A watch that hears `changes` while `registration` lives.
    #[cfg(any(target_vendor = "apple", test, feature = "test-utils"))]
    pub(crate) fn new(
        changes: watch::Receiver<u64>,
        registration: impl Send + Sync + 'static,
    ) -> Self {
        Self { changes, _registration: Box::new(registration) }
    }

    /// Resolves once the account has changed after the change this last
    /// resolved for, or after the watch started; never once no change can be
    /// heard.
    pub async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
