use super::*;
use crate::computer::tls::ComputerTls;
use coven_crypto::{AccessStatement, CodeStatement, ComputerKeys};
use coven_foundation::clock::SystemClock;
use coven_foundation::id_source::UuidIds;
use std::collections::HashMap;

/// What dialing an address gives.
#[derive(Clone, Copy)]
enum Dialed {
    /// The name has no IP address.
    NotFound,
    /// The system has no route.
    Fails(io::ErrorKind),
}

#[async_trait::async_trait]
impl ComputerDialer for HashMap<String, Dialed> {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        Err(match self[&address.host()] {
            Dialed::NotFound => DialError::Lookup(io::Error::other("no such name")),
            Dialed::Fails(kind) => DialError::Connect(kind.into()),
        })
    }
}

/// What the device says when each of the computer's addresses gives what
/// `dialed` has for it.
async fn unreached_says(dialed: &[Dialed], expected: StorageFailure) {
    let host = |at| format!("mac-{at}.example.com");
    let addresses: Vec<ComputerAddress> =
        (0..dialed.len()).map(|at| format!("{}:4710", host(at)).parse().unwrap()).collect();
    let dialer: HashMap<_, _> =
        dialed.iter().enumerate().map(|(at, dialed)| (host(at), *dialed)).collect();
    let (computer, access) = (ComputerKeys::generate().unwrap(), AccessKeys::generate().unwrap());
    let tls = DeviceTls::new(computer.public(), &access).unwrap();
    let clock: ClockRef = Arc::new(SystemClock);
    let reached = reach(&addresses, &tls, &dialer, &clock).await;
    assert_eq!(reached.err().expect("no address answers").failure(), expected);
}

const AWAY: Dialed = Dialed::Fails(io::ErrorKind::NetworkUnreachable);
const REFUSED: Dialed = Dialed::Fails(io::ErrorKind::ConnectionRefused);

coven_foundation::test_cases! {
    tokio::test;
    unreached_says;
    // A device with no network finds no name either.
    a_device_with_no_network_is_offline(
        &[AWAY, Dialed::NotFound], StorageFailure::Network);
    a_name_that_is_not_found_alone_shows_no_network(
        &[Dialed::NotFound], StorageFailure::Network);
    a_refusal_beside_a_name_that_is_not_found_shows_a_network(
        &[Dialed::NotFound, REFUSED], StorageFailure::ComputerNotReached);
    a_device_that_knows_no_address_does_not_reach_the_computer(
        &[], StorageFailure::ComputerNotReached);
}

/// A computer that welcomes each peer and tells it `told`.
struct Tells {
    tls: ComputerTls,
    told: ToldLocation,
}

#[async_trait::async_trait]
impl ComputerDialer for Tells {
    async fn dial(&self, _address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let (device, computer) = tokio::io::duplex(DATA_LIMIT);
        let (tls, told) = (self.tls.clone(), self.told.clone());
        drop(tokio::spawn(async move {
            let (stream, _) = tls.meet(computer).await?;
            let clock: ClockRef = Arc::new(SystemClock);
            let (mut incoming, mut outgoing) = frames(stream, &clock);
            let _hello: Hello = incoming.message(false).await?;
            outgoing.message(&Greeting::Welcome(told)).await
        }));
        Ok(Box::new(device))
    }
}

/// A device that says nothing of itself and may record nothing.
struct Nobody;

#[async_trait::async_trait]
impl Introduction for Nobody {
    fn store(&self) -> StoreId {
        StoreId(uuid::Uuid::from_u128(1))
    }
    async fn statements(&self, _access: &AccessKey) -> Result<Vec<AccessStatement>, StorageError> {
        Ok(Vec::new())
    }
    fn code(&self) -> Option<CodeStatement> {
        None
    }
    async fn stopped(&self, _stop: ComputerStop) -> Result<(), StorageError> {
        panic!("the computer names no stop")
    }
    async fn told(&self, _name: &str, _addresses: &[ComputerAddress]) -> Result<(), StorageError> {
        panic!("the device keeps the addresses it has")
    }
}

/// A computer that tells no address would leave the device no way back: the
/// device keeps the address it has.
#[tokio::test]
async fn a_device_keeps_its_addresses_from_a_computer_that_tells_none() {
    let computer = ComputerKeys::generate().unwrap();
    let address: ComputerAddress = "mac.example.com:4710".parse().unwrap();
    let config =
        StorageConfig::OwnComputer { key: computer.public(), name: None, addresses: vec![address] };
    let told = ToldLocation { name: "Ana's Mac".into(), addresses: Vec::new() };
    let client = ComputerClient::new(
        &config,
        &AccessKeys::generate().unwrap(),
        Arc::new(Nobody),
        Arc::new(Tells { tls: ComputerTls::new(&computer).unwrap(), told }),
        Arc::new(SystemClock),
        Arc::new(UuidIds),
    )
    .unwrap();
    let failed = client.lease().await.err().expect("the computer breaks the protocol");
    assert_eq!(failed.failure(), StorageFailure::Protocol);
    assert_eq!(client.config(), config);
}
