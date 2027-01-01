//! Ana's Mac, which keeps the Household store and serves it, and another
//! device that reaches it over real connections on this computer's loopback.

use crate::kept_computer::{self, Computer};
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::SystemClock;
use coven_foundation::id_source::UuidIds;
use coven_storage::providers::ProviderConnector;
use coven_storage::{ByteStream, ComputerDialer, DialError, TcpDialer};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// How the tests have Ana's Mac serve: on a free port of the loopback,
/// reached at the address that each [`Route`] leads from.
pub(crate) fn options() -> ServingOptions {
    ServingOptions {
        listen: "127.0.0.1:0".parse().unwrap(),
        addresses: vec!["mac.example.com:4710".parse().unwrap()],
        name: "Ana’s Mac".into(),
    }
}

/// Where the address of Ana's Mac leads: the port it listens on now.
#[derive(Clone, Default)]
pub(crate) struct Route(Arc<Mutex<Option<SocketAddr>>>);

#[async_trait::async_trait]
impl ComputerDialer for Route {
    async fn dial(&self, _address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let now = *self.0.lock().unwrap();
        TcpDialer.dial(&now.expect("the Mac has served the store").into()).await
    }
}

impl Route {
    /// Have the Mac serve the store, and lead to it.
    pub(crate) async fn serve(&self, mac: &CovenHandle) {
        let serving = mac.start_serving(options()).await.unwrap();
        *self.0.lock().unwrap() = Some(serving.listening);
    }

    /// What opens the store on a device that reaches the Mac this way.
    pub(crate) fn builder(&self, app: &Coven) -> CovenBuilder {
        let connector = ProviderConnector::new(Arc::new(SystemClock), Arc::new(UuidIds));
        kept_computer::builder(app)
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
        let code = mac.restore_code().await.unwrap();
        let (app, root) = installation();
        let cancel = uncancelled();
        let builder = route.builder(&app);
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
