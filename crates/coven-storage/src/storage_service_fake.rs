//! A storage service for the tests of a device's side: the service's own rules
//! over records in memory, which answers over HTTP on this computer, beside its
//! storage supplier in memory.

use crate::ServiceAddress;
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use coven_crypto::{PermitKeys, StoragePermit};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::{IdSourceRef, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use coven_service::test_utils::{MemoryHost, Supplier};
use coven_service::{Library, Region, ServiceSettings};
use futures_util::FutureExt;
use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::sync::{Arc, Mutex};

/// How the service fails its next request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceFault {
    /// It does what was asked, and its answer is lost.
    LosesAnswer,
    /// The request never reaches it.
    Unreached,
}

/// A storage service on this computer, until this drops.
pub struct StorageServiceFake {
    address: ServiceAddress,
    service: Arc<Service>,
    serving: tokio::task::JoinSet<()>,
}

struct Service {
    permits: PermitKeys,
    settings: ServiceSettings,
    clock: ClockRef,
    ids: IdSourceRef,
    supplier: Arc<Supplier>,
    state: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    libraries: BTreeMap<StoreId, Library<MemoryHost>>,
    faults: Vec<ServiceFault>,
    offline: bool,
    requests: u64,
}

/// The reply of what stands before a service that gives no answer.
fn unanswered() -> Response {
    StatusCode::BAD_GATEWAY.into_response()
}

impl Service {
    /// Run `work` on the library of `store`.
    fn with<T>(&self, store: StoreId, work: impl FnOnce(&Library<MemoryHost>) -> T) -> T {
        let mut state = lock_unpoisoned(&self.state);
        let library = state.libraries.entry(store).or_insert_with(|| {
            let host = MemoryHost::new(self.clock.clone(), self.ids.clone(), self.supplier.clone());
            Library::new(host, self.settings.clone(), store)
        });
        work(library)
    }

    fn answer(&self, store: StoreId, body: &[u8]) -> Response {
        let fault = {
            let mut state = lock_unpoisoned(&self.state);
            if state.offline {
                return unanswered();
            }
            state.requests += 1;
            (!state.faults.is_empty()).then(|| state.faults.remove(0))
        };
        if fault == Some(ServiceFault::Unreached) {
            return unanswered();
        }
        let answer = self.with(store, |library| {
            // The supplier in memory answers each request at once.
            library.answer(Region::Europe, body).now_or_never().expect("an answer at once")
        });
        match fault {
            Some(_) => unanswered(),
            None => answer.into_response(),
        }
    }
}

async fn ask(
    State(service): State<Arc<Service>>,
    Path(store): Path<String>,
    body: Bytes,
) -> Response {
    match store.parse() {
        Ok(store) => service.answer(StoreId(store), &body),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn supply(
    State(service): State<Arc<Service>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let headers: Vec<_> = headers
        .iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_owned())))
        .collect();
    let url = format!("{}{uri}", service.supplier.settings().endpoint);
    let Some(answer) = service.supplier.answer(method.as_str(), &url, &headers, &body) else {
        return unanswered();
    };
    let mut response = Response::builder().status(answer.status);
    for (name, value) in answer.headers {
        response = response.header(name, value);
    }
    response.body(answer.body.into()).expect("the supplier's headers are ones of HTTP")
}

impl StorageServiceFake {
    /// Start the service and its supplier.
    pub async fn start(clock: ClockRef, ids: IdSourceRef) -> Self {
        let listener = || async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
            let address = format!("http://{}", listener.local_addr().expect("its address"));
            (listener, address)
        };
        let ((service, address), (supplier, endpoint)) = (listener().await, listener().await);
        let permits = PermitKeys::generate().expect("random bytes");
        let state = Arc::new(Service {
            settings: ServiceSettings {
                address: address.clone(),
                permits: permits.public(),
                listing_page: 2,
                link_bytes: 8 * 1024 * 1024,
            },
            permits,
            supplier: Arc::new(Supplier::new(endpoint, clock.clone())),
            clock,
            ids,
            state: Mutex::default(),
        });
        let routes = Router::new().route("/stores/{store}", post(ask)).with_state(state.clone());
        // A part has at most the size of a part, which axum's own limit refuses.
        let bucket = Router::new()
            .fallback(supply)
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(state.clone());
        let mut serving = tokio::task::JoinSet::new();
        for (listener, routes) in [(service, routes), (supplier, bucket)] {
            serving.spawn(
                axum::serve(listener, routes).into_future().map(|served| served.expect("serving")),
            );
        }
        let address = ServiceAddress::new(&address).expect("a loopback address");
        Self { address, service: state, serving }
    }

    /// Where the service answers.
    pub fn address(&self) -> &ServiceAddress {
        &self.address
    }

    /// The service's storage supplier.
    pub fn supplier(&self) -> &Supplier {
        &self.service.supplier
    }

    /// The text of the permit `number` for `store`: `amount` bytes until the
    /// Unix second `ends_at`.
    pub fn permit(&self, store: StoreId, number: u64, amount: u64, ends_at: u64) -> String {
        StoragePermit::sign(&self.service.permits, store, number, amount, ends_at).to_string()
    }

    /// Fail the next requests to the service, in this order.
    pub fn fail_next(&self, fault: ServiceFault) {
        lock_unpoisoned(&self.service.state).faults.push(fault);
    }

    /// Whether the service can be reached.
    pub fn set_online(&self, online: bool) {
        lock_unpoisoned(&self.service.state).offline = !online;
    }

    /// How many requests reached the service.
    pub fn requests(&self) -> u64 {
        lock_unpoisoned(&self.service.state).requests
    }

    /// The keys of the records of `store`.
    pub fn records(&self, store: StoreId) -> Vec<String> {
        self.service.with(store, |library| library.host().keys())
    }

    /// What failed for `store` since the last call.
    pub fn take_failures(&self, store: StoreId) -> Vec<String> {
        self.service.with(store, |library| library.host().take_failures())
    }

    /// Remove what is left of `store` at the supplier, as the service does at
    /// the time it asked for.
    pub fn tidy(&self, store: StoreId) {
        self.service
            .with(store, |library| library.tidy().now_or_never().expect("an answer at once"))
            .expect("records in memory");
    }

    /// Take each download that `store` has left.
    pub fn use_up_downloads(&self, store: StoreId) {
        self.service.with(store, Library::use_up_downloads);
    }

    /// Use up what `store` may store of bound references' files once it is full
    /// or closed.
    pub fn use_up_bound_files(&self, store: StoreId) {
        self.service.with(store, Library::use_up_bound_files);
    }

    /// End the service, and wait until it has.
    pub async fn stop(mut self) {
        self.serving.shutdown().await;
    }
}
