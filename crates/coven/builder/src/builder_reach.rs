//! How what a builder makes reaches another computer that keeps the store
//! (§20.2): the app's finder and relay, which each open store and each call that
//! has none yet uses, the phone's key at the relay, and the way of one such call.

use super::*;
use coven_foundation::network_watch::NetworkWatch;
use coven_foundation::task::{spawn_owned, OwnedTask};
use coven_storage::{ComputerFinder, ComputerReach, ConnectionCredentials, Relay, VouchingKey};

impl CovenBuilder {
    /// How this device finds a computer that keeps the store on the local
    /// network (§20.2): for the store this builder opens, and for a restore, a
    /// join, a pairing, a reset and a resumed one. Without it, a device reaches
    /// the computer at the addresses it knows. Other providers never use it, nor
    /// does a read-only handle.
    pub fn computer_finder(mut self, finder: Arc<dyn ComputerFinder>) -> Self {
        self.finder = Some(finder);
        self
    }

    /// The relay through which a device reaches the computer that keeps the store
    /// where no address of it answers (§20.2), for the store this builder opens,
    /// and for a restore, a join, a pairing, a reset and a resumed one. A device
    /// uses it while the computer's app has it on (`ServingOptions::relay`).
    /// Without it, nothing of coven's asks a relay for anything. Other providers
    /// never use it, nor does a read-only handle.
    pub fn relay(mut self, relay: Relay) -> Self {
        self.relay = Some(relay);
        self
    }

    /// The key with which this phone vouches at the relay for the computer that
    /// keeps the store this builder opens (§20.2). One key serves each store on the
    /// phone, so an app gives the same one to each. Coven asks for the vouch and
    /// renews it by itself. Without it, or without [`Self::relay`], the phone
    /// vouches for no computer, and the relay carries its connections while
    /// another phone does.
    pub fn vouching_key(mut self, key: Arc<dyn VouchingKey>) -> Self {
        self.vouching_key = Some(key);
        self
    }

    /// The way to the computer that `data` names, for a call that has no open
    /// store yet: where no address answers, its tries wait for what the app
    /// finds. `found` hears of each address found. The app looks until the search
    /// that this returns is dropped. Where no other computer keeps the store,
    /// there is none.
    pub(super) fn way_there(
        &self,
        data: &ConnectionCredentials,
        found: impl Fn() + Send + Sync + 'static,
    ) -> CovenResult<(Arc<ComputerReach>, Option<ComputerSearch>)> {
        let bugs = self.directories.bugs().clone();
        let Some(computer) = data.another_computer() else {
            return Ok((ComputerReach::of_reader(bugs), None));
        };
        let network =
            NetworkWatch::start(&self.network, &bugs).map_err(CovenError::NetworkWatch)?;
        let reach = ComputerReach::of_bootstrap(
            self.finder.clone(),
            self.relay.clone(),
            network.view(),
            self.clock.clone(),
            bugs.clone(),
        );
        let searched = reach.clone();
        let looking = spawn_owned(
            "look for the computer that keeps the store",
            bugs,
            async move { match searched.look(computer, found).await {} },
            |_| async {},
        );
        Ok((reach, Some(ComputerSearch { _network: network, looking })))
    }
}

/// The app's search for another computer that keeps the store, for one call.
/// Dropping it ends the search.
pub(super) struct ComputerSearch {
    /// The call's watch of the network, which ends with it.
    _network: NetworkWatch,
    looking: OwnedTask,
}

impl Drop for ComputerSearch {
    fn drop(&mut self) {
        self.looking.abort();
    }
}
