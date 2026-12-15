//! What a test of a whole store is built from: devices sharing in-memory
//! storage and a held clock, the connectors and provider sign-in they use,
//! and the steps and probes tests take on their handles.
use crate::{
    join_with_invite, BootstrapError, BootstrapStatus, Coven, CovenBuilder, JoinControl,
    SavedRestoreCode, SavedRestoreEntry,
};
use coven_base::{CovenError, CovenResult, MemberWrite};
use coven_crypto::custody::Custody;
use coven_crypto::*;
use coven_database::*;
use coven_format::admin::*;
use coven_foundation::clock::*;
use coven_foundation::id_source::*;
use coven_handle::CovenHandle;
use coven_merge::Slot;
use coven_storage::providers::*;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::{ObjectPath, Storage, *};
use coven_sync::*;
use std::sync::Arc;

mod connector;
mod file_network;
mod helpers;
mod network;
mod sign_in;
mod tracked;

pub use connector::Connector;
pub use coven_base::test_support::{labelled, recorded, Clients, TrackingConnector};
pub use coven_storage::test_utils::{Presenter, SignIn};
pub use file_network::*;
pub use helpers::*;
pub use network::*;
pub use sign_in::ConfigureSignIn;
pub use tracked::*;
