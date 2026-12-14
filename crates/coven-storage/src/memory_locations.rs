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

    /// The storage at `config`'s location, which every connection these
    /// locations make to it reaches: a test shares it with another account
    /// (`MemoryStorage::for_recipient`), gives a device its own network to
    /// it (`MemoryStorage::for_device`) or injects faults into it.
    pub fn storage(&self, config: &StorageConfig) -> Result<MemoryStorage, StorageError> {
        let mut locations = self.locations.lock().expect("the lookup of a location never panics");
        if let Some(found) = locations.iter().find(|storage| storage.serves(config)) {
            return Ok(found.clone());
        }
        let made =
            MemoryStorage::builder().location(config.clone()).clock(self.clock.clone()).build()?;
        locations.push(made.clone());
        Ok(made)
    }

    /// What each of these locations' storages durably holds now, as plain
    /// data, which `add_copy` adds to other locations: a test process builds
    /// a state once and copies it for each test.
    pub async fn copy(&self) -> MemoryLocationsCopy {
        let storages =
            self.locations.lock().expect("the lookup of a location never panics").clone();
        let mut copies = Vec::with_capacity(storages.len());
        for storage in &storages {
            copies.push(storage.copy().await);
        }
        MemoryLocationsCopy { storages: copies }
    }

    /// Add to these locations a storage for each of `copy`'s, which holds
    /// what that one held and is timed by these locations' clock. Adds none,
    /// and fails with `StorageFailure::InvalidConfiguration`, when these
    /// locations already serve a location of `copy`'s.
    pub fn add_copy(&self, copy: &MemoryLocationsCopy) -> Result<(), StorageError> {
        let mut locations = self.locations.lock().expect("the lookup of a location never panics");
        if let Some(served) = copy
            .storages
            .iter()
            .find(|storage| locations.iter().any(|held| held.serves(storage.config())))
        {
            return Err(StorageFailure::InvalidConfiguration.with_source(format!(
                "these locations already hold storage at {:?}",
                served.config()
            )));
        }
        locations.extend(
            copy.storages
                .iter()
                .map(|storage| MemoryStorage::from_copy(storage, self.clock.clone())),
        );
        Ok(())
    }
}

/// What each storage of a `MemoryLocations` durably held when it was copied
/// (`MemoryLocations::copy`), as plain data that no clock or connection
/// times.
pub struct MemoryLocationsCopy {
    storages: Vec<super::copy::MemoryCopy>,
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
        self.storage(&config)?
            .connect(config, auth, device, publications, cooldown, transfers)
            .await
    }

    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: crate::S3Credentials,
        store: coven_foundation::id_source::StoreId,
        runs: &crate::S3DetectionRuns,
        waits: &crate::SetupWaits,
    ) -> crate::S3DetectionRun {
        match self.storage(&config) {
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
        self.storage(&config)?.check_new_store(config, auth, store, waits).await
    }
}

#[cfg(test)]
#[path = "memory_locations_tests.rs"]
mod tests;
