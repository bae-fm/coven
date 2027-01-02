//! The device's network as this process last heard of it (§4, §6.7, §17.9):
//! whether it has a usable network, whether that network is metered, and
//! whether it is on any network, usable or not.
//! Nothing about it is stored in the database: each open store's watch of the
//! network tells it, from the moment the store opens, and it is the one row
//! of `_coven_network` (`memory_facts.rs`). The row exists from the start, so
//! what the watch says only ever changes it, and runs again no live query
//! that reads no column it changed. App SQL reads it through coven's
//! views, `coven_network` and `coven_uploads.metered`, as each transaction's
//! snapshot saw it, and a change runs again each live query that reads what
//! changed.

use coven_foundation::network_watch::{NetworkKind, NetworkState};
use sqlive::{HostTables, SqlValue};

/// The network as one open store last heard of it: one per open store, whose
/// clones share it.
#[derive(Clone)]
pub struct NetworkFacts {
    tables: HostTables,
}

impl NetworkFacts {
    /// Nothing heard yet: no usable network known, none metered, and nothing
    /// that says the device is on no network.
    pub fn new(tables: HostTables) -> Self {
        let facts = Self { tables };
        facts.set(NetworkState::UNKNOWN);
        facts
    }

    /// The store's watch says the network is now `network`.
    pub fn set(&self, network: NetworkState) {
        let usable =
            network.usable.map_or(SqlValue::Null, |usable| SqlValue::Integer(usable.into()));
        self.tables.change(|rows| {
            rows.put(
                "_coven_network",
                vec![
                    SqlValue::Integer(1),
                    usable,
                    SqlValue::Integer(network.metered.into()),
                    SqlValue::Integer((network.kind != NetworkKind::None).into()),
                ],
            );
        });
    }
}
