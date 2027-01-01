use super::*;
use crate::computer::link::{frames, Incoming, Outgoing};
use crate::computer::tls::DeviceTls;
use crate::computer::wire::{Greeting, Hello, Request, DATA_LIMIT};
use crate::computer::{
    ByteStream, CodeStanding, ComputerAddress, ComputerDialer, ComputerReach, ComputerStop,
    ComputerStopKind, DialError, Introduction, ObjectChange, Standing, TcpDialer,
};
use crate::providers::{ProviderConnector, StorageConnector};
use crate::test_utils::{Conformance, UnrestrictedPublications, DEVICE, STORE_ID};
use crate::*;
use coven_crypto::{AccessKeys, AccessStatement, CodeStatement, MemberKeys};
use coven_format::invite_end::InviteEnd;
use coven_format::value::StorageTime;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::counted::Count;
use coven_foundation::files::{
    files_under, FileBudget, StoreDirAccess, StoreDirectories, StoreLock,
};
use coven_foundation::id_source::{DeviceId, InviteId, MemberId, ObjectId, UuidIds};
use coven_foundation::task::HeardBugs;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::UNIX_EPOCH;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

const ANA: MemberId = MemberId(uuid::Uuid::from_u128(1));
const INVITE: InviteId = InviteId(uuid::Uuid::from_u128(7));
/// The device that made the invite.
const MAKER: DeviceId = DeviceId(40);

/// What reading history forward does on a test's computer.
#[derive(Clone, Copy)]
enum Reading {
    /// It applies what is behind.
    ToEnd,
    /// It stops before a slot that the computer can't apply.
    Halts,
    Fails,
}

/// A history that a test writes: the device's standing by the pair that
/// signs, and what reading it forward finds.
struct Rule {
    standing: Mutex<HashMap<[u8; 32], Standing>>,
    behind: Mutex<Option<([u8; 32], Standing)>>,
    reading: Mutex<Reading>,
    /// How often history was read.
    reads: watch::Sender<u64>,
    code: Mutex<CodeStanding>,
    changes: watch::Sender<u64>,
    /// The device is let in, and history has yet to register it.
    unregistered: AtomicBool,
}

impl Rule {
    fn now(&self, keys: &MemberKeys, standing: Standing) {
        lock_unpoisoned(&self.standing).insert(signing(keys), standing);
        self.changes.send_modify(|change| *change += 1);
    }
}

fn signing(keys: &MemberKeys) -> [u8; 32] {
    *keys.public_keys().signing.as_bytes()
}

#[async_trait::async_trait]
impl ComputerAccess for Rule {
    fn standing(&self, statement: &AccessStatement) -> Standing {
        let known = lock_unpoisoned(&self.standing).get(statement.signing.as_bytes()).copied();
        known.unwrap_or(Standing::Unknown)
    }
    fn code(&self, _statement: &CodeStatement) -> CodeStanding {
        *lock_unpoisoned(&self.code)
    }
    fn allows(&self, _device: DeviceId, _change: ObjectChange, path: &ObjectPath) -> bool {
        let asked = path.join_request_device().map(|(device, _)| device);
        path.device().or(asked) != Some(DeviceId(99))
    }
    fn is_in(&self, _device: DeviceId) -> bool {
        // The test's device is the one there is, whichever pair signs.
        !self.unregistered.load(Ordering::SeqCst)
            && lock_unpoisoned(&self.standing).values().any(|known| *known == Standing::Inside)
    }
    fn ends_uploads(&self, device: DeviceId, uploader: DeviceId) -> bool {
        device == uploader
    }
    async fn read_forward(&self) -> Result<HistoryRead, StorageError> {
        self.reads.send_modify(|reads| *reads += 1);
        match *lock_unpoisoned(&self.reading) {
            Reading::Halts => return Ok(HistoryRead::Halted),
            Reading::Fails => return Err(StorageFailure::Network.into()),
            Reading::ToEnd => {}
        }
        if let Some((keys, standing)) = lock_unpoisoned(&self.behind).take() {
            lock_unpoisoned(&self.standing).insert(keys, standing);
        }
        Ok(HistoryRead::ToEnd)
    }
    async fn renumbered(&self, _list: &AddressList) -> Result<(), StorageError> {
        Ok(())
    }
    fn changes(&self) -> u64 {
        *self.changes.borrow()
    }
    async fn changed(&self, since: u64) {
        self.changes.subscribe().wait_for(|changes| *changes != since).await.unwrap();
    }
}

/// What a device under test says of itself, and what it heard.
struct Said {
    store: StoreId,
    computer: ComputerKey,
    keys: Mutex<Vec<MemberKeys>>,
    code: Option<CodeStatement>,
    stopped: Mutex<Vec<ComputerStop>>,
    told: watch::Sender<Vec<AddressList>>,
    /// The way that the device takes to the computer.
    reach: Arc<ComputerReach>,
}

#[async_trait::async_trait]
impl Introduction for Said {
    fn store(&self) -> StoreId {
        self.store
    }
    async fn statements(&self, access: &AccessKey) -> Result<Vec<AccessStatement>, StorageError> {
        let keys = lock_unpoisoned(&self.keys);
        Ok(keys
            .iter()
            .map(|keys| {
                AccessStatement::sign(ANA, keys, self.store, &self.computer, DEVICE, access)
            })
            .collect())
    }
    fn code(&self) -> Option<CodeStatement> {
        self.code.clone()
    }
    async fn stopped(&self, stop: ComputerStop) -> Result<(), StorageError> {
        lock_unpoisoned(&self.stopped).push(stop);
        Ok(())
    }
    async fn told(&self, list: &AddressList) -> Result<(), StorageError> {
        self.told.send_modify(|told| told.push(list.clone()));
        Ok(())
    }
}

/// Ana's Mac, which keeps a store and serves it on this computer's loopback.
struct Mac {
    clock: Arc<FixedClock>,
    keys: ComputerKeys,
    rule: Arc<Rule>,
    bugs: Arc<HeardBugs>,
    /// Each report that ends the store's waits.
    reports: Arc<Count>,
    /// How the Mac stands with the relay, as it is shown.
    relayed: Arc<watch::Sender<Option<RelayStatus>>>,
    lock: StoreLock,
    temp: tempfile::TempDir,
}

impl Mac {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let bugs = HeardBugs::shared();
        let layout = StoreDirectories::new(temp.path().into(), bugs.clone());
        let directory = layout.create_store_dir(STORE_ID, &UuidIds).unwrap();
        let lock = directory.lock_for_open().await.unwrap();
        lock.kept_storage().create().unwrap();
        Self {
            clock: Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(100))),
            keys: ComputerKeys::generate().unwrap(),
            rule: Arc::new(Rule {
                standing: Mutex::default(),
                behind: Mutex::default(),
                reading: Mutex::new(Reading::ToEnd),
                reads: watch::channel(0).0,
                code: Mutex::new(CodeStanding::Made),
                changes: watch::channel(0).0,
                unregistered: AtomicBool::new(false),
            }),
            bugs,
            reports: Arc::new(Count::new()),
            relayed: Arc::new(watch::channel(None).0),
            lock,
            temp,
        }
    }

    async fn serve_as(&self, options: ServingOptions) -> Result<ComputerServer, NotServing> {
        self.serve_through(options, None).await
    }

    /// Serve with the relay that the app names, if it names one.
    async fn serve_through(
        &self,
        options: ServingOptions,
        relay: Option<Relay>,
    ) -> Result<ComputerServer, NotServing> {
        ComputerServer::start(
            STORE_ID,
            self.keys.clone(),
            KeptObjects::new(self.lock.kept_storage(), FileBudget::for_test()),
            self.rule.clone(),
            options,
            None,
            relay.map(|relay| {
                let shown = self.relayed.clone();
                ServedRelay::new(relay, self.reports.watch(), move |status| {
                    shown.send_replace(Some(status));
                })
            }),
            self.clock.clone(),
            Arc::new(UuidIds),
            self.bugs.clone(),
        )
        .await
    }

    async fn serve(&self) -> ComputerServer {
        self.serve_as(options()).await.unwrap()
    }

    fn said(&self, keys: &[&MemberKeys], code: Option<CodeStatement>) -> Arc<Said> {
        self.said_through(ComputerReach::of_reader(self.bugs.clone()), keys, code)
    }

    /// What a device that reaches the Mac through `reach` says.
    fn said_through(
        &self,
        reach: Arc<ComputerReach>,
        keys: &[&MemberKeys],
        code: Option<CodeStatement>,
    ) -> Arc<Said> {
        Arc::new(Said {
            store: STORE_ID,
            computer: self.keys.public(),
            keys: Mutex::new(keys.iter().map(|keys| copy(keys)).collect()),
            code,
            stopped: Mutex::default(),
            told: watch::channel(Vec::new()).0,
            reach,
        })
    }

    /// A device that reaches the server.
    async fn device(&self, server: &ComputerServer, said: &Arc<Said>) -> Arc<StorageConnection> {
        self.device_through(Arc::new(Route::to(server)), said).await
    }

    async fn device_through(
        &self,
        dialer: Arc<dyn ComputerDialer>,
        said: &Arc<Said>,
    ) -> Arc<StorageConnection> {
        self.device_knowing(dialer, said, options().list(0).unwrap()).await
    }

    /// A device that knows the Mac's addresses from `list`.
    async fn device_knowing(
        &self,
        dialer: Arc<dyn ComputerDialer>,
        said: &Arc<Said>,
        list: AddressList,
    ) -> Arc<StorageConnection> {
        self.device_at(dialer, said, Some(list)).await
    }

    /// A device that knows the address list `addresses`, or none.
    async fn device_at(
        &self,
        dialer: Arc<dyn ComputerDialer>,
        said: &Arc<Said>,
        addresses: Option<AddressList>,
    ) -> Arc<StorageConnection> {
        let location = StorageConfig::OwnComputer { key: self.keys.public(), addresses };
        ProviderConnector::new(self.clock.clone(), Arc::new(UuidIds))
            .with_dialer(dialer)
            .connect(
                location,
                ProviderAuth::AnotherComputer {
                    access: AccessKeys::generate().unwrap(),
                    introduction: said.clone(),
                    reach: said.reach.clone(),
                },
                DEVICE,
                Arc::new(UnrestrictedPublications),
                Arc::new(NoCooldown),
                Arc::new(TransferBudget::new(TransferLimits::default())),
            )
            .await
            .unwrap()
    }

    /// A device of Ana's that is in the store.
    async fn anas(
        &self,
        server: &ComputerServer,
    ) -> (Arc<StorageConnection>, Arc<Said>, MemberKeys) {
        let keys = MemberKeys::generate().unwrap();
        self.rule.now(&keys, Standing::Inside);
        let said = self.said(&[&keys], None);
        (self.device(server, &said).await, said, keys)
    }
}

fn copy(keys: &MemberKeys) -> MemberKeys {
    MemberKeys::from_secret_bytes(keys.to_secret_bytes().as_bytes()).unwrap()
}

/// Where the devices reach Ana's Mac.
const ADDRESS: &str = "mac.example.com:4710";

/// How the tests have a Mac serve: on a free port of the loopback, reached at
/// [`ADDRESS`].
fn options() -> ServingOptions {
    ServingOptions {
        listen: "127.0.0.1:0".parse().unwrap(),
        local: vec![ADDRESS.parse().unwrap()],
        external: None,
        name: "Ana's Mac".into(),
        relay: false,
    }
}

/// Where the devices' address leads: the port that a server listens on now.
struct Route(Mutex<SocketAddr>);

impl Route {
    fn to(server: &ComputerServer) -> Self {
        Self(Mutex::new(server.listening))
    }
    fn lead_to(&self, server: &ComputerServer) {
        *lock_unpoisoned(&self.0) = server.listening;
    }
}

#[async_trait::async_trait]
impl ComputerDialer for Route {
    async fn dial(&self, _address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let now = *lock_unpoisoned(&self.0);
        TcpDialer.dial(&now.into()).await
    }
}

/// Leads to a server with no socket between, whose streams take in `unread`
/// bytes that the other end hasn't read.
struct Pipe {
    served: Arc<Served>,
    unread: usize,
}

impl Pipe {
    fn to(server: &ComputerServer, unread: usize) -> Self {
        Self { served: server.served.clone(), unread }
    }
    fn open(&self) -> Box<dyn ByteStream> {
        let (device, computer) = tokio::io::duplex(self.unread);
        let served = self.served.clone();
        drop(tokio::spawn(async move {
            if let Some(connection) = Connection::greeted(served, computer, Via::Socket).await? {
                connection.serve().await?;
            }
            Ok::<_, io::Error>(())
        }));
        Box::new(device)
    }
}

#[async_trait::async_trait]
impl ComputerDialer for Pipe {
    async fn dial(&self, _address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        Ok(self.open())
    }
}

type Stream = tokio_rustls::client::TlsStream<Box<dyn ByteStream>>;

/// A peer that a test has speak the protocol a message at a time.
struct Peer {
    incoming: Incoming<Stream>,
    outgoing: Outgoing<Stream>,
}

impl Peer {
    /// Prove a fresh access key over `stream`, and say who connects: Ana's
    /// device by `keys`, or nobody that the computer knows.
    async fn greets(mac: &Mac, stream: Box<dyn ByteStream>, keys: Option<&MemberKeys>) -> Self {
        let (access, computer) = (AccessKeys::generate().unwrap(), mac.keys.public());
        let stream = DeviceTls::new(computer, &access).unwrap().meet(stream).await.unwrap();
        let clock: ClockRef = mac.clock.clone();
        let (incoming, mut outgoing) = frames(stream, &clock);
        let signed =
            |keys| AccessStatement::sign(ANA, keys, STORE_ID, &computer, DEVICE, &access.public());
        let statements = keys.map(signed).into_iter().collect();
        outgoing
            .message(&Hello { store: STORE_ID, statements, code: None, addresses: None })
            .await
            .unwrap();
        Self { incoming, outgoing }
    }
}

fn slot(number: u64) -> ObjectPath {
    ObjectPath::slot(STORE_ID, NonZeroU64::new(number).unwrap())
}

fn file(object: u128) -> ObjectPath {
    ObjectPath::file(STORE_ID, DEVICE, ObjectId(uuid::Uuid::from_u128(object)))
}

fn failure<T>(result: Result<T, StorageError>) -> StorageFailure {
    result.err().expect("the call fails").failure()
}

fn stop(kind: ComputerStopKind) -> ComputerStop {
    ComputerStop { kind, slot: NonZeroU64::new(9).unwrap() }
}

#[tokio::test]
async fn it_keeps_each_promise_of_a_provider() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (storage, said, keys) = mac.anas(&server).await;
    let suite = Conformance::new(storage.clone(), STORE_ID);
    suite.run().await.unwrap();
    let another = mac.device(&server, &mac.said(&[&keys], None)).await;
    suite.creation_race([storage.clone(), another, storage.clone()]).await.unwrap();
    suite.conditional_floor_replace().await;
    suite
        .listing_times(StorageTime::new(100, 0).unwrap(), async {
            mac.clock.set(UNIX_EPOCH + Duration::from_secs(500));
        })
        .await;
    let told = server.serving().unwrap().addresses;
    assert_eq!((told.number(), told.name()), (1, "Ana's Mac"));
    assert!(said.told.borrow().iter().all(|heard| *heard == told));
    let StorageConfig::OwnComputer { addresses, .. } = storage.config() else {
        panic!("a computer's location");
    };
    assert_eq!(addresses, Some(told));
    assert!(mac.bugs.take().is_empty());
}

#[tokio::test]
async fn a_device_reads_a_persons_original_as_an_object() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (storage, _, _) = mac.anas(&server).await;
    Conformance::new(storage, STORE_ID)
        .described_object(&mac.lock.kept_storage(), mac.temp.path())
        .await;
    // The object is gone, and the computer's address list stays.
    let folder = mac.lock.kept_storage();
    assert_eq!(files_under(folder.path()), [folder.path().join(".coven-addresses")]);
}

/// An object past one part goes up through a session that a new connection
/// resumes, and comes down whole and by ranges.
#[tokio::test]
async fn a_large_object_goes_up_in_resumed_parts_and_down_by_ranges() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (storage, _, keys) = mac.anas(&server).await;
    let part = crate::session::OWN_COMPUTER_PART_SIZE;
    let bytes: Vec<u8> = (0..2 * part + 5).map(|at| (at % 251) as u8).collect();
    let mut upload = storage.begin_upload(&file(1), bytes.len() as u64).await.unwrap();
    storage.upload_part(&mut upload, &bytes[..part]).await.unwrap();
    let recorded = upload.encode().unwrap();
    // The reply to the second part is lost.
    storage.upload_part(&mut upload, &bytes[part..2 * part]).await.unwrap();
    let again = mac.device(&server, &mac.said(&[&keys], None)).await;
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    again.resume_upload(&mut upload).await.unwrap();
    assert_eq!(upload.confirmed_bytes(), part as u64);
    again.upload_part(&mut upload, &bytes[part..2 * part]).await.unwrap();
    again.upload_part(&mut upload, &bytes[2 * part..]).await.unwrap();
    again.finish_upload(&mut upload).await.unwrap();
    assert!(upload.is_complete());
    assert_eq!(storage.read(&file(1)).await.unwrap(), bytes);
    let across = ByteRange::new(part as u64 - 3, 2 * part as u64 + 2).unwrap();
    assert_eq!(storage.read_range(&file(1), across).await.unwrap(), bytes[part - 3..2 * part + 2]);
    // An unfinished session of its own is the device's to end.
    let mut left = storage.begin_upload(&file(2), bytes.len() as u64).await.unwrap();
    storage.upload_part(&mut left, &bytes[..part]).await.unwrap();
    storage.end_device_uploads(STORE_ID, DEVICE).await.unwrap();
    let ended = storage.upload_part(&mut left, &bytes[part..2 * part]).await;
    assert_eq!(failure(ended), StorageFailure::SessionExpired);
    let others = storage.end_device_uploads(STORE_ID, DeviceId(99)).await;
    assert_eq!(failure(others), StorageFailure::PermissionDenied);
}

/// A device that history stops hears it on the connection it has and on a
/// new one, and records it before its call returns.
async fn a_stopped_device_hears_why(kind: ComputerStopKind) {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (storage, said, keys) = mac.anas(&server).await;
    storage.create(&slot(1), b"one").await.unwrap();
    mac.rule.now(&keys, Standing::Stopped(stop(kind)));
    let told = storage.read(&slot(1)).await;
    assert_eq!(failure(told), StorageFailure::Stopped(stop(kind)));
    assert_eq!(*lock_unpoisoned(&said.stopped), [stop(kind)]);
    let said = mac.said(&[&keys], None);
    let again = mac.device(&server, &said).await;
    assert_eq!(failure(again.status(&slot(1)).await), StorageFailure::Stopped(stop(kind)));
    assert_eq!(*lock_unpoisoned(&said.stopped), [stop(kind)]);
}

coven_foundation::test_cases! {
    tokio::test;
    a_stopped_device_hears_why;
    a_removed_device_hears_why(ComputerStopKind::DeviceRemoved);
    a_removed_members_device_hears_why(ComputerStopKind::MemberRemoved);
    a_replaced_device_hears_why(ComputerStopKind::DeviceReplaced);
    a_device_with_old_keys_hears_why(ComputerStopKind::MemberKeysReplaced { member: ANA });
}

/// A download ends as the device is stopped, and says nothing of why: the
/// next request does.
#[tokio::test]
async fn a_download_ends_with_the_devices_place_in_the_store() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let keys = MemberKeys::generate().unwrap();
    mac.rule.now(&keys, Standing::Inside);
    let said = mac.said(&[&keys], None);
    let storage = mac.device_through(Arc::new(Pipe::to(&server, 4096)), &said).await;
    // More than the computer has read and sent by the first step.
    storage.create(&file(1), &vec![7; 4 * DATA_LIMIT]).await.unwrap();
    let mut stream = storage.stream_object(&file(1), None).await.unwrap();
    let mut step = vec![0; 1024];
    stream.read(&mut step).await.unwrap();
    let removed = stop(ComputerStopKind::DeviceRemoved);
    mac.rule.now(&keys, Standing::Stopped(removed));
    let ended = loop {
        match stream.read(&mut step).await {
            Ok(0) => panic!("the object arrived whole"),
            Ok(_) => {}
            Err(error) => break error,
        }
    };
    assert_eq!(ended.failure(), StorageFailure::ComputerUnavailable);
    assert!(lock_unpoisoned(&said.stopped).is_empty());
    assert_eq!(failure(storage.status(&file(1)).await), StorageFailure::Stopped(removed));
}

/// The member's replacement of their own keys stops the pair that an open
/// connection showed. The device shows its new pair and goes on.
#[tokio::test]
async fn a_device_goes_on_with_its_members_new_keys() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (storage, said, old) = mac.anas(&server).await;
    storage.create(&slot(1), b"one").await.unwrap();
    let new = MemberKeys::generate().unwrap();
    // The replacement's outcome is unknown to the device: it shows both.
    lock_unpoisoned(&said.keys).push(copy(&new));
    mac.rule.now(&new, Standing::Inside);
    mac.rule
        .now(&old, Standing::Stopped(stop(ComputerStopKind::MemberKeysReplaced { member: ANA })));
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"one");
    assert!(lock_unpoisoned(&said.stopped).is_empty());
}

/// Each way of not reaching the computer is told apart from its refusals.
#[tokio::test]
async fn a_computer_that_is_not_there_is_not_reached() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let route = Arc::new(Route::to(&server));
    let keys = MemberKeys::generate().unwrap();
    mac.rule.now(&keys, Standing::Inside);
    let storage = mac.device_through(route.clone(), &mac.said(&[&keys], None)).await;
    storage.create(&slot(1), b"one").await.unwrap();
    server.stop().await;
    let error = storage.read(&slot(1)).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::ComputerNotReached);
    assert!(error.retryable() && !error.answered());
    // Another computer took the address since.
    let mut another = Mac::new().await;
    let taken = another.serve().await;
    route.lead_to(&taken);
    assert_eq!(failure(storage.read(&slot(1)).await), StorageFailure::ComputerNotReached);
    taken.stop().await;
    // The same computer keeps another store, or a copy of its key does.
    another.keys = mac.keys.clone();
    another.rule = mac.rule.clone();
    let taken = another.serve().await;
    let mut said = mac.said(&[&keys], None);
    Arc::get_mut(&mut said).unwrap().store = StoreId(uuid::Uuid::from_u128(77));
    let wrong = mac.device(&taken, &said).await;
    assert_eq!(failure(wrong.status(&slot(1)).await), StorageFailure::AnotherStore);
    taken.stop().await;
    // It serves again, and the device goes on over a new connection.
    let server = mac.serve().await;
    route.lead_to(&server);
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"one");
}

/// A server that can't start says why, and one that runs refuses what it
/// can't tell its devices and goes on telling what it did.
#[tokio::test]
async fn a_server_says_why_it_cannot_serve() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let started = mac.serve_as(ServingOptions { listen: server.listening, ..options() }).await;
    assert!(matches!(started, Err(NotServing::PortInUse)));
    let listen = "192.0.2.1:0".parse().unwrap();
    let started = mac.serve_as(ServingOptions { listen, ..options() }).await;
    assert!(matches!(started, Err(NotServing::AddressNotHere)));
    let unnamed = ServingOptions { name: " ".into(), ..options() };
    let nowhere = ServingOptions { local: Vec::new(), ..options() };
    let before = server.serving();
    assert!(matches!(server.tell(&unnamed, None).await, Err(NotServing::InvalidName(_))));
    assert!(matches!(server.tell(&nowhere, None).await, Err(NotServing::NoAddress)));
    assert_eq!(server.serving(), before);
    assert!(matches!(mac.serve_as(unnamed).await, Err(NotServing::InvalidName(_))));
    assert!(matches!(mac.serve_as(nowhere).await, Err(NotServing::NoAddress)));
}

/// Streams that end after a number of arrived bytes, as a network that goes
/// away ends them.
struct Cutting {
    route: Route,
    after: Arc<AtomicU64>,
}

struct CutStream {
    stream: Box<dyn ByteStream>,
    left: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl ComputerDialer for Cutting {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let stream = self.route.dial(address).await?;
        Ok(Box::new(CutStream { stream, left: self.after.clone() }))
    }
}

impl AsyncRead for CutStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let left = self.left.load(Ordering::SeqCst);
        if left == 0 {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        let before = buffer.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(cx, buffer);
        let arrived = (buffer.filled().len() - before) as u64;
        self.left.store(left.saturating_sub(arrived), Ordering::SeqCst);
        read
    }
}

impl AsyncWrite for CutStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn a_connection_cut_within_an_object_fails_the_read_alone() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let keys = MemberKeys::generate().unwrap();
    mac.rule.now(&keys, Standing::Inside);
    let after = Arc::new(AtomicU64::new(u64::MAX));
    let dialer = Arc::new(Cutting { route: Route::to(&server), after: after.clone() });
    let storage = mac.device_through(dialer, &mac.said(&[&keys], None)).await;
    let bytes = vec![5; 1024 * 1024];
    storage.create(&file(1), &bytes).await.unwrap();
    after.store(200 * 1024, Ordering::SeqCst);
    let error = storage.read(&file(1)).await.unwrap_err();
    assert_eq!(error.failure(), StorageFailure::Network);
    assert!(!error.answered());
    after.store(u64::MAX, Ordering::SeqCst);
    assert_eq!(storage.read(&file(1)).await.unwrap(), bytes);
}

/// Peers that connect and say nothing hold up no device, and are closed once
/// the time to greet has passed.
#[tokio::test]
async fn silent_peers_hold_up_no_device() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let mut silent = Vec::new();
    for _ in 0..8 {
        silent.push(TcpStream::connect(server.serving().unwrap().listening).await.unwrap());
    }
    let (storage, _, _) = mac.anas(&server).await;
    storage.create(&slot(1), b"one").await.unwrap();
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"one");
    // Its connection is accepted after theirs, so each of their waits began.
    mac.clock.advance(Duration::from_secs(10));
    for mut peer in silent {
        assert_eq!(within(peer.read(&mut [0; 1])).await.expect("the peer is closed").unwrap(), 0);
    }
}

/// Peers that the computer refused, each with a key of its own, go on sending.
/// The computer still closes them, and their places are free for a device.
#[tokio::test]
async fn refused_peers_that_go_on_hold_no_place() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let mut refused = Vec::new();
    for _ in 0..GREETED_TOGETHER {
        let stream = TcpDialer.dial(&server.listening.into()).await.unwrap();
        let mut peer = Peer::greets(&mac, stream, None).await;
        let heard = peer.incoming.message(false).await.unwrap();
        assert!(matches!(heard, Greeting::Refused(Refusal::NotAdmitted { ended: true })));
        refused.push(peer);
    }
    let (storage, _, _) = mac.anas(&server).await;
    // The computer closes one peer more than it greets at once.
    assert_eq!(failure(storage.status(&slot(1)).await), StorageFailure::ComputerNotReached);
    for passed in [3, 2] {
        for peer in &mut refused {
            peer.outgoing.data(&[7; 100]).await.unwrap();
        }
        mac.clock.advance(Duration::from_secs(passed));
    }
    // Each place is free once its peer's connection is over.
    let greeted = within(server.served.greetings.acquire_many(GREETED_TOGETHER as u32)).await;
    drop(greeted.expect("the computer closes each peer").unwrap());
    storage.create(&slot(1), b"one").await.unwrap();
}

/// The bytes of a slot arrived, and its device is gone before the reply. The
/// computer still reads the slot.
#[tokio::test]
async fn a_slot_is_read_when_its_device_heard_no_reply() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let keys = MemberKeys::generate().unwrap();
    mac.rule.now(&keys, Standing::Inside);
    let mut peer = Peer::greets(&mac, Pipe::to(&server, DATA_LIMIT).open(), Some(&keys)).await;
    let heard = peer.incoming.message(false).await.unwrap();
    assert!(matches!(heard, Greeting::Welcome(_)));
    peer.outgoing.message(&Request::Create { path: slot(1), length: 3 }).await.unwrap();
    peer.outgoing.data(b"one").await.unwrap();
    drop(peer);
    let mut reads = mac.rule.reads.subscribe();
    within(reads.wait_for(|reads| *reads == 1)).await.expect("the slot is read").unwrap();
}

/// Ana's phone stores the slot that removes Ben, and the computer fails to
/// read it. The computer goes on by the history it has applied: it serves the
/// devices in it, and tells a stopped one so. It tries to read again at each
/// request, so Ben's first one after the disk works is refused.
#[tokio::test]
async fn a_slot_that_was_not_read_is_read_before_the_next_request() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (ana, _, _) = mac.anas(&server).await;
    let (ben, _, bens) = mac.anas(&server).await;
    ana.create(&slot(1), b"one").await.unwrap();
    assert_eq!(ben.read(&slot(1)).await.unwrap(), b"one");
    let (carol, _, carols) = mac.anas(&server).await;
    let gone = stop(ComputerStopKind::DeviceRemoved);
    mac.rule.now(&carols, Standing::Stopped(gone));
    *lock_unpoisoned(&mac.rule.reading) = Reading::Fails;
    let removed = stop(ComputerStopKind::MemberRemoved);
    *lock_unpoisoned(&mac.rule.behind) = Some((signing(&bens), Standing::Stopped(removed)));
    ana.create(&slot(2), b"two").await.unwrap();
    assert_eq!(ben.read(&slot(1)).await.unwrap(), b"one");
    assert_eq!(failure(carol.read(&slot(1)).await), StorageFailure::Stopped(gone));
    let again = mac.device(&server, &mac.said(&[&bens], None)).await;
    again.create(&slot(3), b"three").await.unwrap();
    let unknown = MemberKeys::generate().unwrap();
    let asks = mac.device(&server, &mac.said(&[&unknown], None)).await;
    assert_eq!(failure(asks.read(&slot(1)).await), StorageFailure::ComputerUnavailable);
    *lock_unpoisoned(&mac.rule.reading) = Reading::ToEnd;
    assert_eq!(failure(ben.read(&slot(1)).await), StorageFailure::Stopped(removed));
}

fn code(mac: &Mac, maker: &MemberKeys, expires_at: u64) -> CodeStatement {
    CodeStatement::sign(maker, STORE_ID, &mac.keys.public(), ANA, MAKER, INVITE, expires_at)
}

/// A code gives a device that history doesn't have the path of its own
/// request, and no other. History read forward lets the device in.
#[tokio::test]
async fn a_code_gives_its_own_path_until_the_device_is_admitted() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (joining, maker) = (MemberKeys::generate().unwrap(), MemberKeys::generate().unwrap());
    let said = mac.said(&[&joining], Some(code(&mac, &maker, 200)));
    let storage = mac.device(&server, &said).await;
    let request = ObjectPath::join_request(STORE_ID, MAKER, INVITE);
    let gone = ObjectPath::device_gone(STORE_ID, MAKER);
    assert_eq!(storage.status(&gone).await.unwrap(), None);
    storage.create(&request, b"sealed").await.unwrap();
    assert_eq!(storage.read(&request).await.unwrap(), b"sealed");
    let waiting = StorageFailure::NotAdmitted { ended: false };
    assert_eq!(failure(storage.read(&slot(1)).await), waiting);
    assert_eq!(failure(storage.list(&ObjectPrefix::slots(STORE_ID)).await), waiting);
    let other = ObjectPath::join_request(STORE_ID, MAKER, InviteId(uuid::Uuid::from_u128(8)));
    assert_eq!(failure(storage.create(&other, b"sealed").await), waiting);
    assert_eq!(failure(storage.create(&slot(1), b"slot").await), waiting);
    // Its maker is there to answer the request, so the device can't take it
    // back.
    assert_eq!(failure(storage.delete(&request).await), waiting);
    // The admission lands in a slot that the computer has yet to apply.
    let (admitted, _, _) = mac.anas(&server).await;
    admitted.create(&slot(1), b"slot").await.unwrap();
    *lock_unpoisoned(&mac.rule.behind) = Some((signing(&joining), Standing::Inside));
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"slot");
}

/// The computer can't read history past the slot it stopped at. It goes on
/// serving the devices it knows, and tells one it doesn't know that it can't
/// say, which refuses nothing: the device may be in the store.
#[tokio::test]
async fn a_computer_that_reads_history_no_further_refuses_nobody() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (known, _, _) = mac.anas(&server).await;
    known.create(&slot(1), b"slot").await.unwrap();
    *lock_unpoisoned(&mac.rule.reading) = Reading::Halts;
    let (admitted, maker) = (MemberKeys::generate().unwrap(), MemberKeys::generate().unwrap());
    let said = mac.said(&[&admitted], Some(code(&mac, &maker, 200)));
    let storage = mac.device(&server, &said).await;
    assert_eq!(failure(storage.read(&slot(1)).await), StorageFailure::ComputerUnavailable);
    assert!(lock_unpoisoned(&said.stopped).is_empty());
    // A device that it knows can store what the slot waits for.
    known.create(&slot(2), b"copy").await.unwrap();
    assert_eq!(known.read(&slot(2)).await.unwrap(), b"copy");
    *lock_unpoisoned(&mac.rule.reading) = Reading::ToEnd;
    *lock_unpoisoned(&mac.rule.behind) = Some((signing(&admitted), Standing::Inside));
    assert_eq!(storage.read(&slot(1)).await.unwrap(), b"slot");
}

/// A code whose signature history can't check lets nobody in, and gives a
/// device of the store no other device's path.
#[tokio::test]
async fn a_false_code_gives_nothing() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (joining, maker) = (MemberKeys::generate().unwrap(), MemberKeys::generate().unwrap());
    *lock_unpoisoned(&mac.rule.code) = CodeStanding::Unknown;
    let (other, computer) = (DeviceId(99), mac.keys.public());
    let sign = |maker| CodeStatement::sign(maker, STORE_ID, &computer, ANA, other, INVITE, 200);
    let request = ObjectPath::join_request(STORE_ID, other, INVITE);
    let stream = TcpDialer.dial(&server.listening.into()).await.unwrap();
    let access = AccessKeys::generate().unwrap();
    let stream = DeviceTls::new(computer, &access).unwrap().meet(stream).await.unwrap();
    let clock: ClockRef = mac.clock.clone();
    let (mut incoming, mut outgoing) = frames(stream, &clock);
    let code = Some(sign(&maker));
    let hello = Hello { store: STORE_ID, statements: Vec::new(), code, addresses: None };
    outgoing.message(&hello).await.unwrap();
    let heard = incoming.message(false).await.unwrap();
    assert!(matches!(heard, Greeting::Refused(Refusal::NotAdmitted { ended: true })));
    mac.rule.now(&joining, Standing::Inside);
    let inside = mac.device(&server, &mac.said(&[&joining], Some(sign(&maker)))).await;
    let refused = inside.create(&request, b"sealed").await;
    assert_eq!(failure(refused), StorageFailure::PermissionDenied);
    // The same code, once history knows who signed it.
    *lock_unpoisoned(&mac.rule.code) = CodeStanding::Made;
    inside.create(&request, b"sealed").await.unwrap();
}

/// One code lets in so many connections, whatever access keys they prove.
#[tokio::test]
async fn a_code_has_as_many_connections_as_a_device() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let maker = MemberKeys::generate().unwrap();
    let request = ObjectPath::join_request(STORE_ID, MAKER, INVITE);
    let mut open = Vec::new();
    for _ in 0..CONNECTIONS {
        let said = mac.said(&[], Some(code(&mac, &maker, 200)));
        let device = mac.device(&server, &said).await;
        assert_eq!(device.status(&request).await.unwrap(), None);
        open.push(device);
    }
    let more = mac.device(&server, &mac.said(&[], Some(code(&mac, &maker, 200)))).await;
    assert_eq!(failure(more.status(&request).await), StorageFailure::Network);
    let (storage, _, _) = mac.anas(&server).await;
    storage.create(&slot(1), b"one").await.unwrap();
}

/// The end of an invite stops a first request. A request that is there, or
/// what its maker put there, is still the code's to read. The expiry says
/// nothing of the invite's end, which its maker decides.
#[tokio::test]
async fn an_ended_code_creates_no_request_and_still_reads_its_outcome() {
    let mac = Mac::new().await;
    let server = mac.serve().await;
    let (joining, maker) = (MemberKeys::generate().unwrap(), MemberKeys::generate().unwrap());
    let said = mac.said(&[&joining], Some(code(&mac, &maker, 200)));
    let storage = mac.device(&server, &said).await;
    let (admin, _, _) = mac.anas(&server).await;
    let request = ObjectPath::join_request(STORE_ID, MAKER, INVITE);
    mac.clock.set(UNIX_EPOCH + Duration::from_secs(200));
    assert_eq!(failure(storage.create(&request, b"sealed").await), StorageFailure::InviteEnded);
    let waiting = StorageFailure::NotAdmitted { ended: false };
    assert_eq!(failure(storage.read(&slot(1)).await), waiting);
    // Sent before the invite's end, and sent again after it: the maker can
    // still approve it.
    admin.create(&request, b"sealed").await.unwrap();
    assert_eq!(failure(storage.create(&request, b"sealed").await), StorageFailure::AlreadyExists);
    assert_eq!(failure(storage.read(&slot(1)).await), waiting);
    // An approval from before the end can land now, and lets the device in.
    let admitted = mac.device(&server, &said).await;
    mac.rule.now(&joining, Standing::Inside);
    admitted.create(&slot(1), b"slot").await.unwrap();
    mac.rule.now(&joining, Standing::Unknown);
    // The maker's marker takes the request's place.
    admin.delete(&request).await.unwrap();
    let marker = InviteEnd { kept_until: 900 }.encode();
    admin.create(&request, &marker).await.unwrap();
    assert_eq!(storage.read(&request).await.unwrap(), marker);
    let ended = StorageFailure::NotAdmitted { ended: true };
    assert_eq!(failure(storage.read(&slot(1)).await), ended);
    // The maker is gone for good, and a request that came late is deleted by
    // the device that sent it.
    admin.delete(&request).await.unwrap();
    admin.create(&request, b"sealed").await.unwrap();
    let gone = ObjectPath::device_gone(STORE_ID, MAKER);
    admin.create(&gone, &coven_format::device_gone::DeviceGone.encode()).await.unwrap();
    *lock_unpoisoned(&mac.rule.code) = CodeStanding::MakerGone;
    assert_eq!(failure(storage.read(&slot(1)).await), ended);
    storage.delete(&request).await.unwrap();
    assert_eq!(failure(storage.create(&request, b"sealed").await), StorageFailure::InviteEnded);
    // A signature that history can't check gives nothing.
    *lock_unpoisoned(&mac.rule.code) = CodeStanding::Unknown;
    assert_eq!(failure(storage.status(&request).await), ended);
}

#[path = "server_tests/reaching.rs"]
mod reaching;
#[path = "server_tests/relayed.rs"]
mod relayed;
#[path = "server_tests/vouching.rs"]
mod vouching;
