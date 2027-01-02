//! What a test of a whole store is built from: devices sharing in-memory
//! storage and a held clock, the connectors and provider sign-in they use,
//! and the steps and probes tests take on their handles.
use crate::{
    join_with_invite, BootstrapError, BootstrapStatus, Coven, CovenBuilder, InstallationCopy,
    JoinControl, SavedRestoreCode, SavedRestoreEntry, TestStoreCreation, TestStoreTemplate,
};
use coven_base::test_support::memory_storage;
use coven_base::{CovenError, CovenResult, MemberWrite};
use coven_crypto::custody::Custody;
use coven_crypto::*;
use coven_database::*;
use coven_format::admin::*;
use coven_foundation::clock::*;
use coven_foundation::files::StoreDir;
use coven_foundation::id_source::*;
use coven_handle::CovenHandle;
use coven_merge::Slot;
use coven_storage::providers::*;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::{ObjectPath, Storage, *};
use coven_sync::*;
use std::sync::Arc;

mod connector;
mod downloads;
mod file_network;
mod helpers;
mod made_store;
mod network;
mod sign_in;
mod tracked;

pub use connector::Connector;
pub use coven_base::test_support::{labelled, recorded, Clients, TrackingConnector};
pub use coven_storage::test_utils::{Presenter, SignIn};
pub use downloads::*;
pub use file_network::*;
pub use helpers::*;
pub use made_store::MadeStore;
pub use network::*;
pub use sign_in::ConfigureSignIn;
pub use tracked::*;

/// Write into `app` a closed copy of the store a test process makes once for
/// the tests that need one: Ana's Household, with no synced tables and no
/// circle but her private one. The caller opens it with its own schema. An
/// installation takes one copy, since every copy is the same store.
pub async fn closed_store(app: &Coven) -> StoreDir {
    static STORE: TestStoreTemplate = TestStoreTemplate::new();
    let creation = TestStoreCreation {
        name: "Household".into(),
        device_name: "Test device".into(),
        person: "Ana".into(),
        circles: Vec::new(),
    };
    STORE
        .copy_closed(
            app,
            &|app: &Coven| app.builder().synced_tables(Vec::new()).migrations(Vec::new()),
            &creation,
            |_| "Private".into(),
            |_, _| Ok(()),
        )
        .await
        .unwrap()
}
