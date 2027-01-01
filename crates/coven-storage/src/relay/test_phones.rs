//! The phones of the relay in this process (bae's service does this with App
//! Attest and Android's key attestation), and a phone's key that a test makes.

use super::messages::{PhoneId, PhonePlatform};
use super::test_relay::{close, TestRelay};
use super::vouching_key::{Attestation, LentKey, VouchingKey, VouchingKeyError, VouchingKeyState};
use coven_crypto::{relay_enrollment, relay_request, ComputerKey, Signature, SigningKey};
use coven_foundation::locks::lock_unpoisoned;
use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use tokio::io::DuplexStream;
use tokio::sync::{oneshot, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

type Key = [u8; 32];

/// What the relay has of its phones.
pub(super) struct Phones {
    /// Each enrolled key, with the count of its last signature.
    enrolled: BTreeMap<Key, u64>,
    /// The codes and times with which the relay answers the next messages of
    /// phones, or a lost answer.
    answers: VecDeque<Option<(u16, u64)>>,
    /// The kind of each message that a phone sent.
    pub(super) heard: Vec<u8>,
    /// When a vouch or a renewal from now on ends, in seconds.
    pub(super) ends: u64,
    /// The vouches that a computer ended, by the computer and the phone.
    pub(super) ended: HashSet<(Key, Key)>,
    /// The phones that wait for a computer, with the challenge that it answers.
    asked: HashMap<(Key, Key), (Key, oneshot::Sender<bool>)>,
    asks: u8,
}

impl Phones {
    pub(super) fn new() -> Self {
        Self {
            enrolled: BTreeMap::new(),
            answers: VecDeque::new(),
            heard: Vec::new(),
            ends: 4_000_000_000,
            ended: HashSet::new(),
            asked: HashMap::new(),
            asks: 0,
        }
    }

    /// Ask the computer whether it agrees to `phone`, with a new challenge.
    fn ask(&mut self, computer: Key, phone: Key) -> (Key, oneshot::Receiver<bool>) {
        self.asks += 1;
        let challenge = [self.asks; 32];
        let (answer, answered) = oneshot::channel();
        self.asked.insert((computer, phone), (challenge, answer));
        (challenge, answered)
    }

    /// The computer agrees or not, in answer to `challenge`, or ends its agreement.
    /// An answer to a question that is over, or whose phone left, has no effect.
    pub(super) fn answer(&mut self, computer: Key, phone: Key, to: Option<Key>, agrees: bool) {
        let asked = self.asked.get(&(computer, phone));
        if asked.is_some_and(|(challenge, _)| to.is_none_or(|to| to == *challenge)) {
            let (_, answer) = self.asked.remove(&(computer, phone)).expect("it was asked");
            answer.send(agrees).ok();
        }
    }
}

/// Whether `signature` is the computer's agreement to `phone`.
pub(super) fn agreed(relay: &str, computer: Key, phone: Key, rest: &[u8]) -> bool {
    let (challenge, signature) = rest.split_at(32);
    let mut signed = b"bae relay agreement\0".to_vec();
    signed.push(relay.len() as u8);
    signed.extend_from_slice(relay.as_bytes());
    signed.extend_from_slice(challenge);
    signed.extend_from_slice(&phone);
    let Ok(signature) = signature.try_into().map(Signature::from_bytes) else { return false };
    SigningKey::from_bytes(computer).is_ok_and(|key| key.verify(&signed, &signature).is_ok())
}

fn hashed(key: &Key, count: u64, bytes: &[u8]) -> [u8; 8] {
    let mut hasher = DefaultHasher::new();
    (key, count, bytes).hash(&mut hasher);
    hasher.finish().to_be_bytes()
}

fn refused(code: u16, until: u64) -> Vec<u8> {
    [&[7], &code.to_be_bytes()[..], &until.to_be_bytes()[..]].concat()
}

fn vouched(until: u64) -> Vec<u8> {
    [&[9], &until.to_be_bytes()[..]].concat()
}

impl TestRelay {
    /// Answer the next messages of phones with these codes, each with the time from
    /// which the relay accepts again in seconds, or 0. None cuts the connection
    /// once the relay did what the message asks.
    pub fn answer_phones(&self, answers: impl IntoIterator<Item = Option<(u16, u64)>>) {
        self.change(|state| state.phones.answers.extend(answers));
    }

    /// Have each later vouch and renewal end then, in seconds.
    pub fn vouches_end(&self, ends: u64) {
        self.change(|state| state.phones.ends = ends);
    }

    /// End the vouch of `phone` for `computer`, as the relay does for a phone that
    /// its maker revoked.
    pub fn drop_vouch(&self, computer: &ComputerKey, phone: PhoneId) {
        self.change(|state| {
            let computer = state.computers.get_mut(computer.as_bytes()).expect("it is there");
            computer.vouches.remove(&phone.0).expect("the phone vouches");
            computer.tell_vouches();
        });
    }

    /// Hold back each later list of the vouches for `computer`, as a slow connection
    /// does.
    pub fn hold_lists(&self, computer: &ComputerKey) {
        self.change(|state| {
            state.computers.entry(*computer.as_bytes()).or_default().lists_held = true;
        });
    }

    /// Let the lists through again. The computer hears the newest one.
    pub fn send_lists(&self, computer: &ComputerKey) {
        self.change(|state| {
            let computer = state.computers.get_mut(computer.as_bytes()).expect("it is there");
            computer.lists_held = false;
            computer.tell_vouches();
        });
    }

    /// Forget each phone's key, as a relay with a new database does.
    pub fn forget_phones(&self) {
        self.change(|state| state.phones.enrolled.clear());
    }

    /// The kind of each message that phones sent since the last call: 48 enrolls, 49
    /// vouches, 50 renews and 51 reads.
    pub fn take_heard_of_phones(&self) -> Vec<u8> {
        self.change(|state| std::mem::take(&mut state.phones.heard))
    }

    /// When the vouch of `phone` for `computer` ends, in seconds, while it is
    /// valid.
    pub fn vouch_of(&self, computer: &ComputerKey, phone: PhoneId) -> Option<u64> {
        self.change(|state| {
            state.computers.get(computer.as_bytes())?.vouches.get(&phone.0).copied()
        })
    }

    /// Take the message of a phone, and with it how a test has the relay answer.
    async fn phone_message(
        &self,
        socket: &mut WebSocketStream<DuplexStream>,
    ) -> Option<(Vec<u8>, Option<Option<(u16, u64)>>)> {
        let asks = [&[1], &CHALLENGE[..]].concat();
        socket.send(Message::binary(asks)).await.ok()?;
        let Some(Ok(Message::Binary(message))) = socket.next().await else { return None };
        let answer = self.change(|state| {
            state.phones.heard.push(message[0]);
            state.phones.answers.pop_front()
        });
        Some((message.to_vec(), answer))
    }

    /// Enroll the key that an attestation names.
    pub(super) async fn enroll(&self, mut socket: WebSocketStream<DuplexStream>) {
        let Some((message, answer)) = self.phone_message(&mut socket).await else { return };
        let (head, attestation) = message.split_at(2);
        assert_eq!(head, [48, 1], "a test's phone enrolls as an iPhone");
        let (key, proof) = attestation.split_at(32);
        let key: Key = key.try_into().expect("an attestation names a key");
        let signed = relay_enrollment(self.name(), &CHALLENGE);
        let said = match answer {
            Some(Some((code, until))) => refused(code, until),
            Some(None) | None => {
                assert_eq!(proof, hashed(&key, 0, &signed), "the phone attests its key");
                self.change(|state| state.phones.enrolled.insert(key, 0));
                if answer.is_some() {
                    return;
                }
                vec![8]
            }
        };
        if socket.send(Message::binary(said)).await.is_ok() {
            close(&mut socket, 1000, "finished".into()).await;
        }
    }

    /// Answer one request of the phone called `key`, which then closes.
    pub(super) async fn phone(&self, key: Key, mut socket: WebSocketStream<DuplexStream>) {
        let Some((message, answer)) = self.phone_message(&mut socket).await else { return };
        let said = match answer {
            Some(Some((code, until))) => refused(code, until),
            Some(None) | None => {
                let said = self.requested(key, &message).await;
                if answer.is_some() {
                    return;
                }
                said
            }
        };
        if socket.send(Message::binary(said)).await.is_ok() {
            while let Some(Ok(_)) = socket.next().await {}
        }
    }

    async fn requested(&self, key: Key, message: &[u8]) -> Vec<u8> {
        let (request, signature) = message.split_at(33);
        let (count, proof) = signature.split_at(8);
        let count = u64::from_be_bytes(count.try_into().expect("a signature has a count"));
        let signed = relay_request(self.name(), &CHALLENGE, request);
        let computer: Key = request[1..].try_into().expect("a request names a computer");
        let known = self.change(|state| {
            let last = state.phones.enrolled.get_mut(&key)?;
            let signs = count > *last && proof == hashed(&key, count, &signed);
            *last = count;
            Some(signs)
        });
        match known {
            None => return refused(4030, 0),
            Some(false) => return refused(4031, 0),
            Some(true) => {}
        }
        if request[0] == 49 {
            let asked = self.change(|state| {
                let asks = state.computers.get(&computer).is_some_and(|c| c.connected.is_some());
                let (challenge, answered) = asks.then(|| state.phones.ask(computer, key))?;
                let asks = [&[3], &key[..], &challenge[..]].concat();
                state.computers.get(&computer).expect("it is connected").say(asks);
                Some(answered)
            });
            let Some(answered) = asked else { return refused(4035, 0) };
            match answered.await {
                Ok(true) => {}
                Ok(false) => return refused(4036, 0),
                Err(_) => return refused(4035, 0),
            }
        }
        self.change(|state| {
            let ends = state.phones.ends;
            let vouches = &mut state.computers.entry(computer).or_default().vouches;
            match (request[0], vouches.get(&key).copied()) {
                (49, _) | (50, Some(_)) => {
                    vouches.insert(key, ends);
                    state.phones.ended.remove(&(computer, key));
                    state.computers.entry(computer).or_default().tell_vouches();
                    vouched(ends)
                }
                (51, Some(ends)) => vouched(ends),
                (50 | 51, None) if state.phones.ended.contains(&(computer, key)) => {
                    refused(4039, 0)
                }
                (50 | 51, None) => refused(4040, 0),
                _ => panic!("a phone has no message {}", request[0]),
            }
        })
    }
}

/// The challenge that the relay sends each phone.
const CHALLENGE: Key = [9; 32];

/// What the phone's app does when coven uses its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TestKeyAnswers {
    /// It attests and signs.
    Well,
    /// Neither it nor its maker's service answers.
    NoAnswer,
    /// It has lost the enrolled key, and makes another one.
    KeyGone,
    /// It can't attest a key.
    CannotAttest,
}

/// A phone's key in this process, which stores of a test share.
pub struct TestKey {
    held: Arc<tokio::sync::Mutex<Hardware>>,
    state: Arc<Mutex<VouchingKeyState>>,
    answers: Arc<Mutex<TestKeyAnswers>>,
    /// How often the app said that a refused key may be tried again.
    again: watch::Sender<()>,
}

/// The key that the phone made last, and how often it signed.
struct Hardware {
    key: Key,
    count: u64,
}

impl TestKey {
    /// A phone that the relay doesn't know.
    pub fn new() -> Arc<Self> {
        let hardware = Hardware { key: [0; 32], count: 0 };
        Arc::new(Self {
            held: Arc::new(tokio::sync::Mutex::new(hardware)),
            state: Arc::new(Mutex::new(VouchingKeyState::NotEnrolled)),
            answers: Arc::new(Mutex::new(TestKeyAnswers::Well)),
            again: watch::channel(()).0,
        })
    }

    /// Have the phone answer so from now on.
    pub fn answer(&self, answers: TestKeyAnswers) {
        *lock_unpoisoned(&self.answers) = answers;
    }

    /// What the app keeps of the key.
    pub fn state(&self) -> VouchingKeyState {
        *lock_unpoisoned(&self.state)
    }

    /// The app may be tried again after a lasting refusal.
    pub fn try_again(&self) {
        *lock_unpoisoned(&self.state) = VouchingKeyState::NotEnrolled;
        self.again.send_replace(());
    }
}

#[async_trait::async_trait]
impl VouchingKey for TestKey {
    async fn lend(&self) -> Box<dyn LentKey> {
        Box::new(Lent {
            hardware: self.held.clone().lock_owned().await,
            state: self.state.clone(),
            answers: self.answers.clone(),
        })
    }

    async fn may_try_again(&self) {
        let mut again = self.again.subscribe();
        if matches!(self.state(), VouchingKeyState::Refused(_)) {
            again.changed().await.expect("the key has the sender");
        }
    }
}

struct Lent {
    hardware: tokio::sync::OwnedMutexGuard<Hardware>,
    state: Arc<Mutex<VouchingKeyState>>,
    answers: Arc<Mutex<TestKeyAnswers>>,
}

impl Lent {
    fn answers(&self) -> Result<(), VouchingKeyError> {
        match *lock_unpoisoned(&self.answers) {
            TestKeyAnswers::Well => Ok(()),
            TestKeyAnswers::NoAnswer => {
                Err(VouchingKeyError::NoAnswer("the test's phone is silent".into()))
            }
            TestKeyAnswers::KeyGone => Err(VouchingKeyError::KeyGone),
            TestKeyAnswers::CannotAttest => Err(VouchingKeyError::CannotAttest),
        }
    }
}

#[async_trait::async_trait]
impl LentKey for Lent {
    fn state(&self) -> VouchingKeyState {
        *lock_unpoisoned(&self.state)
    }

    async fn keep(&mut self, state: VouchingKeyState) -> Result<(), VouchingKeyError> {
        *lock_unpoisoned(&self.state) = state;
        Ok(())
    }

    async fn attest(&mut self, bytes: &[u8]) -> Result<Attestation, VouchingKeyError> {
        // A phone that lost its key makes another one.
        if *lock_unpoisoned(&self.answers) == TestKeyAnswers::KeyGone {
            *lock_unpoisoned(&self.answers) = TestKeyAnswers::Well;
        }
        self.answers()?;
        let halves = [uuid::Uuid::new_v4(), uuid::Uuid::new_v4()].map(uuid::Uuid::into_bytes);
        let key: Key = halves.concat().try_into().expect("two ids have 32 bytes");
        *self.hardware = Hardware { key, count: 0 };
        let proof = hashed(&key, 0, bytes);
        let bytes = [&key[..], &proof].concat();
        Ok(Attestation { phone: PhoneId(key), platform: PhonePlatform::Apple, bytes })
    }

    async fn sign(&mut self, bytes: &[u8]) -> Result<Vec<u8>, VouchingKeyError> {
        self.answers()?;
        self.hardware.count += 1;
        let Hardware { key, count } = &*self.hardware;
        Ok([count.to_be_bytes(), hashed(key, *count, bytes)].concat())
    }
}
