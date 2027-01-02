//! Networks a test process makes once and copies for each test that starts
//! from one.
use super::*;
use coven_storage::test_utils::MemoryCopy;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

/// One state of a network, a static of the tests that start from it: the
/// first copy makes it, and a copy asked for meanwhile waits for it. Every
/// copy is the same store: the same ids and the same keys.
pub struct MadeNetwork<T = ()>(tokio::sync::OnceCell<ClosedNetwork<T>>);

/// One state of a network for each provider its storage can be on, as
/// [`MadeNetwork`] is one.
pub struct MadeOnEachProvider<T = ()> {
    s3: MadeNetwork<T>,
    dropbox: MadeNetwork<T>,
    onedrive: MadeNetwork<T>,
    cloudkit: MadeNetwork<T>,
}

impl<T: Clone> MadeOnEachProvider<T> {
    /// Networks no test has asked for yet.
    pub const fn new() -> Self {
        Self {
            s3: MadeNetwork::new(),
            dropbox: MadeNetwork::new(),
            onedrive: MadeNetwork::new(),
            cloudkit: MadeNetwork::new(),
        }
    }

    /// The network whose storage is on `provider`.
    pub fn on(&self, provider: CloudProvider) -> &MadeNetwork<T> {
        match provider {
            CloudProvider::S3 => &self.s3,
            CloudProvider::Dropbox => &self.dropbox,
            CloudProvider::OneDrive => &self.onedrive,
            CloudProvider::CloudKit => &self.cloudkit,
            CloudProvider::OwnComputer => panic!("a network's devices are on several computers"),
            CloudProvider::StorageService => panic!("a network's storage runs in memory"),
        }
    }
}

/// A network as it stood once its devices closed.
struct ClosedNetwork<T> {
    /// What every device's clock read.
    time: SystemTime,
    /// How many ids the devices had made.
    ids: u64,
    /// The synced tables and migrations every device opened with.
    schema: (Vec<SyncedTable>, Vec<Migration>),
    provider: CloudProvider,
    /// How many token requests the provider's sign-in had answered, which
    /// numbers the tokens it gives; none on a provider with no sign-in.
    token_requests: Option<usize>,
    storage: MemoryCopy,
    devices: Vec<(StoreId, InstallationCopy)>,
    /// What tests need to know of the network, such as a file's id.
    known: T,
}

impl<T: Clone> MadeNetwork<T> {
    /// A network no test has asked for yet.
    pub const fn new() -> Self {
        Self(tokio::sync::OnceCell::const_new())
    }

    /// A copy of this network, whose every device has opened its store again
    /// and ended a pass synced, with what `make` told of it. The first call
    /// makes the network with `make` and closes it.
    pub async fn copy<F: Future<Output = (Network, T)>>(
        &self,
        make: impl FnOnce() -> F,
    ) -> (Network, T) {
        let made = self
            .0
            .get_or_init(|| async {
                let (network, known) = Box::pin(make()).await;
                ClosedNetwork::of(network, known).await
            })
            .await;
        (Box::pin(made.open()).await, made.known.clone())
    }
}

impl<T> ClosedNetwork<T> {
    async fn of(network: Network, known: T) -> Self {
        let storage = network.devices[0].storage.clone();
        let mut devices = Vec::with_capacity(network.devices.len());
        for device in network.devices {
            device.handle.close().await.unwrap();
            devices.push((device.store, device.app.copy().await.unwrap()));
        }
        Self {
            time: network.clock.now(),
            ids: network.ids.made(),
            schema: network.schema,
            provider: storage.config().provider(),
            token_requests: network.sign_in.as_ref().map(SignIn::request_count),
            storage: storage.copy().await,
            devices,
            known,
        }
    }

    async fn open(&self) -> Network {
        let clock = Arc::new(FixedClock::new(self.time));
        let storage = memory_storage(self.provider, clock.clone());
        storage.hold(&self.storage).await;
        let sign_in = match self.token_requests {
            Some(answered) => {
                let sign_in = SignIn::new().await;
                sign_in.server.requests.store(answered, Ordering::SeqCst);
                Some(sign_in)
            }
            None => None,
        };
        let mut network = Network::with_no_devices(clock, self.schema.clone(), sign_in);
        network.ids.skip_to(self.ids);
        for (index, (store, installation)) in self.devices.iter().enumerate() {
            let app = network.app(index);
            app.add_copy(installation).unwrap();
            let storage = match index {
                0 => storage.clone(),
                _ => Arc::new(storage.for_device()),
            };
            let connector = Connector::new(storage.clone());
            let handle =
                network.builder(&app, connector.clone()).open(*store, |_| ()).await.unwrap();
            handle.start_sync().await.unwrap();
            network.devices.push(Device {
                installation: DeviceInstallation { app, store: *store, storage, connector },
                handle,
            });
            network.pass(index).await;
        }
        network
    }
}
