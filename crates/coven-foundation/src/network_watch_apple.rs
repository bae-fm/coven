//! The device's network on macOS and iOS: Network.framework's path monitor
//! (api.md E5). The path is usable when satisfied, and metered when it is
//! expensive, as cellular and a phone's hotspot are, or constrained, as Low
//! Data Mode makes it. Apple's systems give a network no name, so another set of
//! interfaces, of gateways, or of this device's IPv4 addresses on those
//! interfaces is another network: two Wi-Fi networks use one interface. An IPv6
//! address names none, since a device replaces its temporary one on one network.
//!
//! No crate binds Network.framework (`objc2-network` is a reserved name with
//! no bindings), so coven declares the few C functions it calls here.

use super::{heard, NetworkSink, NetworkWatchError, PlatformNetwork};
use crate::locks::lock_unpoisoned;
use crate::task::BugSinkRef;
use block2::RcBlock;
use core::net::Ipv4Addr;
use std::ffi::{c_char, c_void, CStr};
use std::io;
use std::sync::{mpsc, Arc, Mutex};

/// `nw_path_status_satisfied`.
const SATISFIED: i32 = 1;
/// `nw_interface_type_wifi`, `nw_interface_type_cellular` and
/// `nw_interface_type_wired`.
const WIFI: i32 = 1;
const CELLULAR: i32 = 2;
const WIRED: i32 = 3;

#[link(name = "Network", kind = "framework")]
unsafe extern "C" {
    fn nw_path_monitor_create() -> *mut c_void;
    fn nw_path_monitor_set_queue(monitor: *mut c_void, queue: *mut c_void);
    fn nw_path_monitor_set_update_handler(
        monitor: *mut c_void,
        handler: &block2::Block<dyn Fn(*mut c_void)>,
    );
    fn nw_path_monitor_start(monitor: *mut c_void);
    fn nw_path_monitor_cancel(monitor: *mut c_void);
    fn nw_path_get_status(path: *mut c_void) -> i32;
    fn nw_path_is_expensive(path: *mut c_void) -> bool;
    fn nw_path_is_constrained(path: *mut c_void) -> bool;
    fn nw_path_enumerate_interfaces(
        path: *mut c_void,
        // The block returns C's `bool`, one byte, whether to go on;
        // objc2 encodes no Rust `bool`, since Objective-C's `BOOL` differs.
        enumerate: &block2::Block<dyn Fn(*mut c_void) -> u8 + '_>,
    );
    fn nw_path_enumerate_gateways(
        path: *mut c_void,
        // As above.
        enumerate: &block2::Block<dyn Fn(*mut c_void) -> u8 + '_>,
    );
    fn nw_path_uses_interface_type(path: *mut c_void, kind: i32) -> bool;
    fn nw_interface_get_name(interface: *mut c_void) -> *const c_char;
    /// An address endpoint's address as text, which the caller frees, or null.
    fn nw_endpoint_copy_address_string(endpoint: *mut c_void) -> *mut c_char;
    fn nw_release(object: *mut c_void);
}

unsafe extern "C" {
    fn dispatch_queue_create(label: *const c_char, attributes: *mut c_void) -> *mut c_void;
    fn dispatch_release(object: *mut c_void);
}

/// The path monitor and the serial queue it reports on, cancelled and
/// released as the watch drops.
pub(super) struct PathMonitor {
    monitor: *mut c_void,
    queue: *mut c_void,
}

// Safety: Network.framework's monitor and libdispatch's queue are
// thread-safe objects; this owner only cancels and releases them, once.
unsafe impl Send for PathMonitor {}
// Safety: as above; nothing reads them through a shared reference.
unsafe impl Sync for PathMonitor {}

impl PathMonitor {
    /// Start the monitor, and return once it has described the path as it
    /// is now, which it does as it starts. A panic reading a path goes to
    /// `bugs`.
    pub(super) fn start(
        sink: Arc<Mutex<NetworkSink>>,
        bugs: BugSinkRef,
    ) -> Result<Self, NetworkWatchError> {
        let (first, described) = mpsc::channel::<()>();
        let first = Mutex::new(Some(first));
        let handler = RcBlock::new(move |path: *mut c_void| {
            heard(&sink, bugs.as_ref(), "read the network's path", || {
                let network = network(path);
                let mut sink = lock_unpoisoned(&sink);
                match network {
                    Ok(network) => sink.observe(network),
                    // Coven can't tell until the monitor reports again.
                    Err(error) => {
                        tracing::error!(%error, "listing this device's addresses failed");
                        sink.cannot_tell();
                    }
                }
            });
            if let Some(first) = lock_unpoisoned(&first).take() {
                // The opener waiting for it may have gone; nothing is lost.
                #[expect(clippy::let_underscore_must_use, reason = "the opener may have gone")]
                let _ = first.send(());
            }
        });
        // Safety: each call gets the objects its signature names; the
        // monitor copies the handler block, so dropping ours is safe.
        let watch = unsafe {
            let monitor = nw_path_monitor_create();
            if monitor.is_null() {
                return Err(NetworkWatchError::MonitorUnavailable);
            }
            let queue = dispatch_queue_create(c"fm.coven.network".as_ptr(), std::ptr::null_mut());
            nw_path_monitor_set_queue(monitor, queue);
            nw_path_monitor_set_update_handler(monitor, &handler);
            nw_path_monitor_start(monitor);
            Self { monitor, queue }
        };
        described.recv().map_err(|_gone| NetworkWatchError::MonitorEnded)?;
        Ok(watch)
    }
}

impl Drop for PathMonitor {
    fn drop(&mut self) {
        // Safety: both were created in `start` and are released once, here.
        unsafe {
            nw_path_monitor_cancel(self.monitor);
            nw_release(self.monitor);
            dispatch_release(self.queue);
        }
    }
}

/// The network a path describes, which is usable when the path is satisfied.
fn network(path: *mut c_void) -> io::Result<Option<PlatformNetwork>> {
    // Safety: the monitor hands its handler a valid path for the call.
    unsafe {
        if nw_path_get_status(path) != SATISFIED {
            return Ok(None);
        }
        let interfaces = Mutex::new(Vec::new());
        let enumerate = block2::StackBlock::new(|interface: *mut c_void| -> u8 {
            let name = nw_interface_get_name(interface);
            if !name.is_null() {
                lock_unpoisoned(&interfaces)
                    .push(CStr::from_ptr(name).to_string_lossy().into_owned());
            }
            1
        });
        nw_path_enumerate_interfaces(path, &enumerate);
        let gateways = Mutex::new(Vec::new());
        let enumerate = block2::StackBlock::new(|gateway: *mut c_void| -> u8 {
            let address = nw_endpoint_copy_address_string(gateway);
            if !address.is_null() {
                lock_unpoisoned(&gateways)
                    .push(CStr::from_ptr(address).to_string_lossy().into_owned());
                libc::free(address.cast());
            }
            1
        });
        nw_path_enumerate_gateways(path, &enumerate);
        let interfaces = crate::locks::into_unpoisoned(interfaces);
        let addresses = own_addresses(&interfaces)?;
        let id = identity(interfaces, crate::locks::into_unpoisoned(gateways), addresses);
        Ok(Some(PlatformNetwork {
            id,
            usable: true,
            metered: nw_path_is_expensive(path) || nw_path_is_constrained(path),
            cellular: nw_path_uses_interface_type(path, CELLULAR)
                && !nw_path_uses_interface_type(path, WIFI)
                && !nw_path_uses_interface_type(path, WIRED),
        }))
    }
}

/// What tells one network from another: the interfaces that lead to it, its
/// gateways, and this device's IPv4 addresses on those interfaces, each in
/// order, since the system lists them in any.
fn identity(
    mut interfaces: Vec<String>,
    mut gateways: Vec<String>,
    mut addresses: Vec<Ipv4Addr>,
) -> String {
    interfaces.sort();
    gateways.sort();
    addresses.sort();
    let addresses: Vec<String> = addresses.iter().map(Ipv4Addr::to_string).collect();
    format!("{} via {} as {}", interfaces.join(","), gateways.join(","), addresses.join(","))
}

/// This device's IPv4 addresses on `interfaces`.
fn own_addresses(interfaces: &[String]) -> io::Result<Vec<Ipv4Addr>> {
    let mut first: *mut libc::ifaddrs = std::ptr::null_mut();
    // Safety: the call stores a list there that this function frees once.
    if unsafe { libc::getifaddrs(&raw mut first) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut addresses = Vec::new();
    let mut next = first;
    // Safety: each entry is valid until the list is freed below, its name is
    // a C string, and an address of the family AF_INET is a `sockaddr_in`.
    unsafe {
        while let Some(entry) = next.as_ref() {
            next = entry.ifa_next;
            let Some(address) = entry.ifa_addr.as_ref() else { continue };
            let name = CStr::from_ptr(entry.ifa_name).to_string_lossy();
            if i32::from(address.sa_family) == libc::AF_INET
                && interfaces.iter().any(|interface| *interface == name)
            {
                let address = entry.ifa_addr.cast::<libc::sockaddr_in>().read_unaligned();
                addresses.push(Ipv4Addr::from(u32::from_be(address.sin_addr.s_addr)));
            }
        }
        libc::freeifaddrs(first);
    }
    Ok(addresses)
}

#[cfg(test)]
#[path = "network_watch_apple_tests.rs"]
mod tests;
