//! What this installation says of itself to the computer that keeps its store,
//! and where it keeps what that computer answers (§12.4, §14.1, §20.2).

use crate::keys_facet::restore_codes::record_labels;
use coven_crypto::{
    custody::{KeySession, PersonEntries},
    AccessKey, AccessStatement, CodeStatement, MemberIdentity,
};
use coven_database::StoreDatabase;
use coven_foundation::{
    files::StoreDir,
    id_source::{DeviceId, StoreId},
    task::{report_carried, CarriesBug},
};
use coven_storage::{
    AddressList, ComputerStop, Introduction, StorageConfig, StorageError, StorageFailure,
};
use coven_sync_base::{SequenceState, SyncError};
use std::sync::Arc;

/// The introduction of an open store's installation, which records what the
/// computer answers.
pub struct StoreIntroduction {
    directory: StoreDir,
    database: StoreDatabase,
    device: DeviceId,
    identity: Arc<KeySession<MemberIdentity>>,
    person: Arc<PersonEntries>,
    state: Arc<SequenceState>,
    /// Held while the device records what the computer told, so that lists from
    /// two connections are judged one after the other.
    recording: tokio::sync::Mutex<()>,
}

impl StoreIntroduction {
    /// Introduce `device`, the installation of the store in `directory`.
    pub fn new(
        directory: StoreDir,
        database: StoreDatabase,
        device: DeviceId,
        identity: Arc<KeySession<MemberIdentity>>,
        person: Arc<PersonEntries>,
        state: Arc<SequenceState>,
    ) -> Self {
        let recording = tokio::sync::Mutex::new(());
        Self { directory, database, device, identity, person, state, recording }
    }

    fn recorded(&self) -> Result<StorageConfig, StorageError> {
        coven_storage::recorded_config(&self.directory)?.ok_or_else(|| {
            StorageFailure::InvalidConfiguration.with_source("the store records no location")
        })
    }
}

/// A failure of this installation's own database or custody, met while it
/// speaks to the computer.
pub(super) fn unsaid(error: SyncError) -> StorageError {
    match error.bug().cloned() {
        Some(bug) => bug.into(),
        None => StorageFailure::File.with_source(error),
    }
}

/// The statements by which `identity`'s `device` asks the computer that
/// `location` names for `store`: its current pair's, then that of a pair whose
/// replacement of the current one has no known end (§12.3).
fn statements(
    identity: &KeySession<MemberIdentity>,
    store: StoreId,
    device: DeviceId,
    location: &StorageConfig,
    access: &AccessKey,
) -> Result<Vec<AccessStatement>, StorageError> {
    let StorageConfig::OwnComputer { key, .. } = location else {
        return Err(StorageFailure::InvalidConfiguration
            .with_source("no computer keeps the store at its recorded location"));
    };
    let identity = held(identity)?;
    let sign = |keys| AccessStatement::sign(identity.member(), keys, store, key, device, access);
    Ok(std::iter::once(identity.keys()).chain(identity.candidate()).map(sign).collect())
}

/// The member identity in this installation's custody.
fn held(identity: &KeySession<MemberIdentity>) -> Result<MemberIdentity, StorageError> {
    let identity = identity.read().map_err(|error| unsaid(error.into()))?;
    Ok(identity.ok_or(StorageFailure::MemberKeysMissing)?)
}

#[async_trait::async_trait]
impl Introduction for StoreIntroduction {
    fn store(&self) -> StoreId {
        self.directory.id()
    }

    async fn statements(&self, access: &AccessKey) -> Result<Vec<AccessStatement>, StorageError> {
        statements(&self.identity, self.store(), self.device, &self.recorded()?, access)
    }

    fn code(&self) -> Option<CodeStatement> {
        None
    }

    /// End this installation as a slot that stops it does. A person who left
    /// the store leaves no restore code behind, and it goes first: a crash
    /// between the two leaves the device to hear the same answer again.
    async fn stopped(&self, stop: ComputerStop) -> Result<(), StorageError> {
        let told = coven_sync_base::told_stop(stop);
        let member = held(&self.identity)?.member();
        if told.stop == coven_database::DeviceStop::Removed(coven_database::Removal::Member) {
            self.person.delete_entries().map_err(|error| unsaid(error.into()))?;
        }
        self.database.end_for_told(told).await.map_err(|error| unsaid(error.into()))?;
        let stopped = self.state.stop_told(told, member);
        tracing::info!("the computer that keeps the store says: {stopped}");
        Ok(())
    }

    /// Record `list` where it takes the place of the recorded one, then rewrite
    /// the saved restore code's. A rewrite that fails stops nothing: the next
    /// connection tries it again, and so does the store's next opening (§13.1).
    async fn told(&self, list: &AddressList) -> Result<(), StorageError> {
        let _recording = self.recording.lock().await;
        let StorageConfig::OwnComputer { key, addresses } = self.recorded()? else {
            return Err(StorageFailure::InvalidConfiguration
                .with_source("no computer keeps the store at its recorded location"));
        };
        let latest = match addresses {
            Some(known) if !list.replaces(&known) => known,
            _ => {
                let addresses = Some(list.clone());
                let location = StorageConfig::OwnComputer { key, addresses };
                record_labels(&self.directory, &self.database, &location).await.map_err(unsaid)?;
                list.clone()
            }
        };
        let followed = coven_sync_history::follow_addresses(&self.person, key, &latest);
        if let Err(error) = followed {
            if !report_carried(self.database.bugs().as_ref(), &error) {
                tracing::warn!(%error, "the saved restore code keeps its earlier addresses for now");
            }
        }
        Ok(())
    }
}

/// The introduction of a connection for this session alone: one that joins,
/// pairs, restores or resets, before its store is published, or one of a handle
/// that only reads. The call that connects ends with a stop that the computer
/// answers, and a published store records the address list that its connection
/// knows. A join can wait for days and go on in a later call, so it alone records
/// each list as it hears it ([`Self::recording_in`]).
#[derive(Clone)]
pub struct SessionIntroduction {
    /// The store it asks for.
    store: StoreId,
    /// The device that connects.
    device: DeviceId,
    /// The location that names the computer.
    location: StorageConfig,
    /// The member's identity. A pairing has none before its handover, and a
    /// read-only open gives none unless another computer keeps the store.
    identity: Option<Arc<KeySession<MemberIdentity>>>,
    /// The statement of the code that the device joins or pairs by.
    code: Option<CodeStatement>,
    /// The unpublished store of a join, whose settings keep the address list
    /// that the computer told.
    joining: Option<StoreDir>,
}

/// `location` with the address list that an earlier call of a join recorded in
/// `directory` from the same computer, where that one replaces its own (§13.2).
pub fn with_heard_addresses(
    directory: &StoreDir,
    location: StorageConfig,
) -> Result<StorageConfig, StorageError> {
    let StorageConfig::OwnComputer { key, addresses } = location else {
        return Ok(location);
    };
    let addresses = match coven_storage::recorded_config(directory)? {
        Some(StorageConfig::OwnComputer { key: recorded, addresses: Some(heard) })
            if recorded == key && addresses.as_ref().is_none_or(|known| heard.replaces(known)) =>
        {
            Some(heard)
        }
        _ => addresses,
    };
    Ok(StorageConfig::OwnComputer { key, addresses })
}

impl SessionIntroduction {
    /// The introduction of `device` of `store` to the computer that `location`
    /// names, as the member of `identity`. A pairing has none before its
    /// handover, and a read-only open gives none unless another computer keeps
    /// the store.
    pub fn new(
        store: StoreId,
        device: DeviceId,
        location: StorageConfig,
        identity: Option<Arc<KeySession<MemberIdentity>>>,
    ) -> Self {
        Self { store, device, location, identity, code: None, joining: None }
    }

    /// This introduction with the statement of the code that the device joins
    /// or pairs by.
    pub fn with_code(mut self, code: Option<CodeStatement>) -> Self {
        self.code = code;
        self
    }

    /// This introduction of a join, whose next call reads what the computer
    /// told from the settings in `directory` ([`with_heard_addresses`]).
    pub fn recording_in(mut self, directory: StoreDir) -> Self {
        self.joining = Some(directory);
        self
    }

    /// The device that connects.
    pub fn device(&self) -> DeviceId {
        self.device
    }
}

#[async_trait::async_trait]
impl Introduction for SessionIntroduction {
    fn store(&self) -> StoreId {
        self.store
    }

    async fn statements(&self, access: &AccessKey) -> Result<Vec<AccessStatement>, StorageError> {
        match &self.identity {
            Some(identity) => statements(identity, self.store, self.device, &self.location, access),
            None => Ok(Vec::new()),
        }
    }

    fn code(&self) -> Option<CodeStatement> {
        self.code.clone()
    }

    async fn stopped(&self, _stop: ComputerStop) -> Result<(), StorageError> {
        Ok(())
    }

    /// The connection gives one list at a time.
    async fn told(&self, list: &AddressList) -> Result<(), StorageError> {
        let (Some(directory), StorageConfig::OwnComputer { key, .. }) =
            (&self.joining, &self.location)
        else {
            return Ok(());
        };
        let told = StorageConfig::OwnComputer { key: *key, addresses: Some(list.clone()) };
        let latest = with_heard_addresses(directory, told)?;
        if coven_storage::recorded_config(directory)?.as_ref() != Some(&latest) {
            coven_storage::record_config(directory, &latest)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "introduction_tests.rs"]
mod tests;
