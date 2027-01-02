//! Ana's Mac, which keeps the Household store and serves it, and another
//! device that reaches it over real connections on this computer's loopback.

use crate::elsewhere::Elsewhere;
use crate::kept_computer::Computer;
use crate::photo_storage;
use coven::*;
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
    /// How many dials led to the Mac.
    pub(crate) dialed: usize,
    /// How many dials led nowhere.
    pub(crate) lost: tokio::sync::watch::Sender<usize>,
}

impl Default for Route {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Leads {
            listening: None,
            addresses: vec![AWAY],
            dialed: 0,
            lost: tokio::sync::watch::channel(0).0,
        })))
    }
}

#[async_trait::async_trait]
impl ComputerDialer for Route {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let listening = {
            let mut leads = self.0.lock().unwrap();
            if !leads.addresses.contains(&address.to_string().as_str()) {
                leads.lost.send_modify(|lost| *lost += 1);
                return Err(DialError::Connect(std::io::ErrorKind::ConnectionRefused.into()));
            }
            leads.dialed += 1;
            leads.listening.expect("the Mac has served the store")
        };
        TcpDialer.dial(&listening.into()).await
    }
}

impl Route {
    /// Have the Mac serve the store, and lead to it.
    pub(crate) async fn serve(&self, mac: &CovenHandle) {
        let serving = mac.start_serving(options()).await.unwrap();
        self.0.lock().unwrap().listening = Some(serving.listening);
    }

    /// What opens the store on a device that reaches the Mac this way.
    pub(crate) fn builder(&self, app: &Coven) -> CovenBuilder {
        self.builder_at(app, Arc::new(SystemClock))
    }

    /// The same, with the device's waits on `clock`.
    pub(crate) fn builder_at(&self, app: &Coven, clock: ClockRef) -> CovenBuilder {
        let connector = ProviderConnector::new(clock.clone(), Arc::new(UuidIds));
        photo_storage::builder(app)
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

impl Elsewhere {
    /// Ana's phone, restored from the code that her Mac shows.
    pub(crate) async fn restored(mac: &CovenHandle, route: &Route) -> Self {
        Self::restored_with(mac, |app| route.builder(app)).await
    }
}
