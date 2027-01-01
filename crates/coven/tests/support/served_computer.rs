//! Ana's Mac, which keeps the Household store and serves it, and another
//! device that reaches it over real connections on this computer's loopback.

use crate::kept_computer::{self, Computer};
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::{ClockRef, SystemClock};
use coven_foundation::id_source::UuidIds;
use coven_storage::providers::ProviderConnector;
use coven_storage::{ByteStream, ComputerDialer, DialError, TcpDialer};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// The external address of Ana's Mac.
pub(crate) const AWAY: &str = "mac.example.com:4710";

/// How the tests have Ana's Mac serve: on a free port of the loopback,
/// reached at the address that each [`Route`] leads from.
pub(crate) fn options() -> ServingOptions {
    ServingOptions {
        relay: false,
        listen: "127.0.0.1:0".parse().unwrap(),
        local: Vec::new(),
        external: Some(AWAY.parse().unwrap()),
        name: "Ana’s Mac".into(),
    }
}

/// Which addresses lead to Ana's Mac, and the port it listens on now.
#[derive(Clone)]
pub(crate) struct Route(pub(crate) Arc<Mutex<Leads>>);

pub(crate) struct Leads {
    listening: Option<SocketAddr>,
    pub(crate) addresses: Vec<&'static str>,
    /// How many dials led nowhere.
    pub(crate) lost: tokio::sync::watch::Sender<usize>,
}

impl Default for Route {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Leads {
            listening: None,
            addresses: vec![AWAY],
            lost: tokio::sync::watch::channel(0).0,
        })))
    }
}

#[async_trait::async_trait]
impl ComputerDialer for Route {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let listening = {
            let leads = self.0.lock().unwrap();
            if !leads.addresses.contains(&address.to_string().as_str()) {
                leads.lost.send_modify(|lost| *lost += 1);
                return Err(DialError::Connect(std::io::ErrorKind::ConnectionRefused.into()));
            }
            leads.listening.expect("the Mac has served the store")
        };
        TcpDialer.dial(&listening.into()).await
    }
}

impl Route {
    /// Have the Mac serve the store, and lead to it.
    pub(crate) async fn serve(&self, mac: &CovenHandle) {
        self.serve_with(mac, options()).await;
    }

    /// The same, as `options` says.
    pub(crate) async fn serve_with(&self, mac: &CovenHandle, options: ServingOptions) {
        let serving = mac.start_serving(options).await.unwrap();
        self.0.lock().unwrap().listening = Some(serving.listening);
    }

    /// What opens the store on a device that reaches the Mac this way.
    pub(crate) fn builder(&self, app: &Coven) -> CovenBuilder {
        self.builder_at(app, Arc::new(SystemClock))
    }

    /// The same, with the device's waits on `clock`.
    pub(crate) fn builder_at(&self, app: &Coven, clock: ClockRef) -> CovenBuilder {
        let connector = ProviderConnector::new(clock.clone(), Arc::new(UuidIds));
        kept_computer::builder(app)
            .clock(clock)
            .storage_connector(Arc::new(connector.with_dialer(Arc::new(self.clone()))))
    }
}

/// Ana's Mac, which keeps Household, syncs it and serves it.
pub(crate) async fn serving() -> (Computer, CovenHandle, Route) {
    let (computer, mac) = Computer::keeping().await;
    let route = Route::default();
    route.serve(&mac).await;
    (computer, mac, route)
}

/// Another device of the store.
pub(crate) struct Elsewhere {
    pub(crate) app: Coven,
    pub(crate) handle: CovenHandle,
    pub(crate) _root: tempfile::TempDir,
}

/// An installation of the app with no store yet.
pub(crate) fn installation() -> (Coven, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    (Coven::in_memory(root.path().into()), root)
}

impl Elsewhere {
    pub(crate) async fn syncing(app: Coven, root: tempfile::TempDir, handle: CovenHandle) -> Self {
        handle.start_sync().await.unwrap();
        passed(&handle).await;
        Self { app, handle, _root: root }
    }

    /// Ana's phone, restored from the code that her Mac shows.
    pub(crate) async fn restored(mac: &CovenHandle, route: &Route) -> Self {
        Self::restored_with(mac, |app| route.builder(app)).await
    }

    /// The same, where `builder` opens the store.
    pub(crate) async fn restored_with(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
    ) -> Self {
        let code = mac.restore_code().await.unwrap();
        let (app, root) = installation();
        let (builder, cancel) = (builder(&app), uncancelled());
        let handle =
            restore_from_code(builder, &code, None, "Ana’s phone", |_| {}, &cancel).await.unwrap();
        Self::syncing(app, root, handle).await
    }

    /// Close the store, and then delete the installation.
    pub(crate) async fn close(self) {
        let Self { app, handle, _root } = self;
        handle.close().await.unwrap();
        drop((app, _root));
    }
}
