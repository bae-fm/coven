use super::*;
use crate::computer::dialer::{ByteStream, DialError};
use crate::computer::{AddressList, ComputerAddress, ComputerReach};
use crate::KeeperStop;
use coven_crypto::{AccessKey, AccessStatement, CodeStatement, ComputerKeys, Keeper};
use coven_foundation::clock::SystemClock;
use coven_foundation::id_source::UuidIds;
use coven_foundation::task::HeardBugs;
use std::collections::HashMap;
use std::io;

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

/// A device that says nothing of itself.
struct Nobody;

#[async_trait::async_trait]
impl Introduction for Nobody {
    fn store(&self) -> StoreId {
        StoreId(uuid::Uuid::from_u128(1))
    }
    async fn statements(
        &self,
        _keeper: Keeper<'_>,
        _access: &AccessKey,
    ) -> Result<Vec<AccessStatement>, StorageError> {
        Ok(Vec::new())
    }
    fn code(&self) -> Option<CodeStatement> {
        None
    }
    async fn stopped(&self, _stop: KeeperStop) -> Result<(), StorageError> {
        panic!("no computer answers")
    }
    async fn told(&self, _list: &AddressList) -> Result<(), StorageError> {
        panic!("no computer answers")
    }
}

/// What the device says when each of the computer's addresses gives what
/// `dialed` has for it.
async fn unreached_says(dialed: &[Dialed], expected: StorageFailure) {
    let host = |at| format!("mac-{at}.example.com");
    let local: Vec<ComputerAddress> =
        (0..dialed.len()).map(|at| format!("{}:4710", host(at)).parse().unwrap()).collect();
    let list = (!local.is_empty())
        .then(|| AddressList::of_computer(1, "Ana's Mac".into(), None, local).unwrap());
    let dialer: HashMap<_, _> =
        dialed.iter().enumerate().map(|(at, dialed)| (host(at), *dialed)).collect();
    let client = ComputerClient::new(
        &StorageConfig::OwnComputer {
            key: ComputerKeys::generate().unwrap().public(),
            addresses: list,
        },
        &AccessKeys::generate().unwrap(),
        Arc::new(Nobody),
        ComputerReach::of_reader(HeardBugs::shared()),
        Arc::new(dialer),
        Arc::new(SystemClock),
        Arc::new(UuidIds),
    )
    .unwrap();
    let reached = client.connections.lease().await;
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
