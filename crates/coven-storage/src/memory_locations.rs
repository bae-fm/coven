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
        if let Some(found) = locations.iter().find(|storage| storage.serves(config)) {
            return Ok(found.clone());
        }
        let made =
            MemoryStorage::builder().location(config.clone()).clock(self.clock.clone()).build()?;
        locations.push(made.clone());
        Ok(made)
    }

    /// Add to these locations a copy of each of `other`'s storages
    /// (`MemoryStorage::copy`), timed by these locations' clock: a test
    /// process builds a state once and copies it for each test. Adds none,
    /// and fails with `StorageFailure::InvalidConfiguration`, when these
    /// locations already serve a location of `other`'s.
    pub async fn add_copies(&self, other: &MemoryLocations) -> Result<(), StorageError> {
        let sources =
            other.locations.lock().expect("the lookup of a location never panics").clone();
        let mut copies = Vec::with_capacity(sources.len());
        for source in &sources {
            copies.push(source.copy(self.clock.clone()).await);
        }
        let mut locations = self.locations.lock().expect("the lookup of a location never panics");
        if let Some(served) =
            copies.iter().find(|copy| locations.iter().any(|held| held.serves(&copy.config())))
        {
            return Err(StorageFailure::InvalidConfiguration.with_source(format!(
                "these locations already hold storage at {:?}",
                served.config()
            )));
        }
        locations.extend(copies);
        Ok(())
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
