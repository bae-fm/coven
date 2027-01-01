//! The device's network on Windows: `NetworkInformation`'s internet
//! connection profile, and its `NetworkStatusChanged` event (api.md E5). The
//! network is usable while the profile has internet access; another profile
//! is another network. Without such a profile, the device is on the first
//! connected one that Windows lists, if any. It is metered when its cost is fixed or variable,
//! when it roams, or when it is over its data limit, and cellular when the
//! profile is a mobile broadband one.

use super::{heard, NetworkSink, NetworkWatchError, PlatformNetwork};
use crate::locks::lock_unpoisoned;
use crate::task::BugSinkRef;
use std::sync::{Arc, Mutex};
use windows::Networking::Connectivity::{
    ConnectionProfile, NetworkConnectivityLevel, NetworkCostType, NetworkInformation,
    NetworkStatusChangedEventHandler,
};

/// The event registration, removed as the watch drops.
pub(super) struct ProfileWatch {
    token: i64,
}

impl ProfileWatch {
    /// Follow the profile's changes, then read it as it is now. Each read
    /// and what it says reach the sink under its lock, so the last thing it
    /// hears is a read made after the last change. A panic in a change's
    /// read goes to `bugs`.
    pub(super) fn start(
        sink: Arc<Mutex<NetworkSink>>,
        bugs: BugSinkRef,
    ) -> Result<Self, NetworkWatchError> {
        let followed = Arc::clone(&sink);
        let handler = NetworkStatusChangedEventHandler::new(move |_| {
            heard(&followed, bugs.as_ref(), "read the internet connection profile", || {
                let mut sink = lock_unpoisoned(&followed);
                match network() {
                    Ok(network) => sink.observe(network),
                    // Coven can't tell until the next change reads again.
                    Err(error) => {
                        tracing::error!(%error, "reading the internet connection profile failed");
                        sink.cannot_tell();
                    }
                }
            });
            Ok(())
        });
        let token = NetworkInformation::NetworkStatusChanged(&handler)
            .map_err(|error| NetworkWatchError::platform("NetworkStatusChanged", error))?;
        // Dropped on a failed read, which removes the registration.
        let watch = Self { token };
        let read = {
            let mut sink = lock_unpoisoned(&sink);
            network().map(|network| sink.observe(network))
        };
        read.map_err(|error| NetworkWatchError::platform("read the connection profile", error))?;
        Ok(watch)
    }
}

impl Drop for ProfileWatch {
    fn drop(&mut self) {
        if let Err(error) = NetworkInformation::RemoveNetworkStatusChanged(self.token) {
            tracing::error!(%error, "removing the network watch failed");
        }
    }
}

/// The profile of the network that the device is on, if any: the internet
/// connection's, or else the first connected one.
fn profile() -> windows::core::Result<Option<ConnectionProfile>> {
    match NetworkInformation::GetInternetConnectionProfile() {
        Ok(profile) => return Ok(Some(profile)),
        // With no internet connection Windows returns no profile, which the
        // bindings give as an error with no code.
        Err(error) if error.code().is_ok() => {}
        Err(error) => return Err(error),
    }
    for profile in NetworkInformation::GetConnectionProfiles()? {
        if profile.GetNetworkConnectivityLevel()? != NetworkConnectivityLevel::None {
            return Ok(Some(profile));
        }
    }
    Ok(None)
}

/// The network that the device's profile describes, if it has one.
fn network() -> windows::core::Result<Option<PlatformNetwork>> {
    let Some(profile) = profile()? else { return Ok(None) };
    let level = profile.GetNetworkConnectivityLevel()?;
    let cost = profile.GetConnectionCost()?;
    let kind = cost.NetworkCostType()?;
    let metered = kind == NetworkCostType::Fixed
        || kind == NetworkCostType::Variable
        || cost.Roaming()?
        || cost.OverDataLimit()?;
    Ok(Some(PlatformNetwork {
        id: profile.ProfileName()?.to_string(),
        usable: level == NetworkConnectivityLevel::InternetAccess,
        metered,
        cellular: profile.IsWwanConnectionProfile()?,
    }))
}
