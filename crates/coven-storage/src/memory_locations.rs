//! In-memory storage at every location a test names, as one storage connector.
use super::*;
use crate::providers::StorageConnector;

/// A storage connector that serves in-memory storage at each location its
/// callers name. A location's storage is made the first time a call names it,
/// and every later call that names it reaches the same objects, so several
/// installations in one process share a location as devices share a bucket.
pub struct MemoryLocations {
    clock: ClockRef,
    locations: std::sync::Mutex<Vec<MemoryStorage>>,
}

impl MemoryLocations {
    /// No location yet. `clock` times the publications at every location.
    pub fn new(clock: ClockRef) -> Self {
        Self { clock, locations: std::sync::Mutex::new(Vec::new()) }
    }

    fn at(&self, config: &StorageConfig) -> Result<MemoryStorage, StorageError> {
        let mut locations = self.locations.lock().expect("the lookup of a location never panics");
        // Setup names one bucket with and without the profile that detection
        // adds, so an S3 bucket is one location whatever profile names it.
        let same = |storage: &&MemoryStorage| {
            config.same_location(&storage.provider.config)
                || config.same_s3_bucket(&storage.provider.config)
        };
        if let Some(found) = locations.iter().find(same) {
            return Ok(found.clone());
        }
        let made =
            MemoryStorage::builder().location(config.clone()).clock(self.clock.clone()).build()?;
        locations.push(made.clone());
        Ok(made)
    }
}

#[async_trait]
impl StorageConnector for MemoryLocations {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: crate::ProviderAuth,
        device: coven_foundation::id_source::DeviceId,
        publications: Arc<dyn crate::PublicationGate>,
        cooldown: Arc<dyn crate::Cooldown>,
        transfers: Arc<crate::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.at(&config)?.connect(config, auth, device, publications, cooldown, transfers).await
    }

    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: crate::S3Credentials,
        store: coven_foundation::id_source::StoreId,
        runs: &crate::S3DetectionRuns,
        waits: &crate::SetupWaits,
    ) -> crate::S3DetectionRun {
        match self.at(&config) {
            Ok(storage) => storage.detect_s3(config, credentials, store, runs, waits).await,
            Err(error) => crate::S3DetectionRun::unwritten(runs, Err(error)),
        }
    }

    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: crate::ProviderAuth,
        store: coven_foundation::id_source::StoreId,
        waits: &crate::SetupWaits,
    ) -> Result<(), StorageError> {
        self.at(&config)?.check_new_store(config, auth, store, waits).await
    }
}

#[cfg(test)]
#[path = "memory_locations_tests.rs"]
mod tests;
