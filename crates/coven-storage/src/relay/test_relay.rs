//! A relay in the test's process, which speaks the messages of format.md D16
//! with code of its own. It checks what a side sends as the relay does: the
//! computer's proof, each stream's credit, and that a stream was opened.

use super::test_phones::{agreed, Phones};
use crate::computer::ByteStream;
use crate::{RelayConnector, RelayName, RelayUnreachable};
use coven_crypto::{ComputerKey, Signature, SigningKey};
use coven_foundation::clock::within;
use coven_foundation::locks::lock_unpoisoned;
use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};
use tokio::io::DuplexStream;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// The most bytes granted and not yet received.
const MOST_CREDIT: u32 = 524_288;

/// What a side of a stream hears from the relay.
pub(super) enum Said {
    Message(Vec<u8>),
    /// The relay closes the connection with this code and text.
    Close(u16, String),
    /// The connection is gone, with no word.
    Cut,
}

type Ear = mpsc::UnboundedSender<Said>;

/// One device's stream.
struct Stream {
    device: Ear,
    /// How many bytes each side may still send.
    of_device: u32,
    of_computer: u32,
}

#[derive(Default)]
pub(super) struct Computer {
    /// The connection that proved the key last, by its number.
    pub(super) connected: Option<(u64, Ear)>,
    /// Each valid vouch: the phone's id, and when it ends in seconds.
    pub(super) vouches: BTreeMap<[u8; 32], u64>,
    /// Whether the relay's lists of the vouches are still on their way.
    pub(super) lists_held: bool,
    streams: HashMap<u32, Stream>,
    /// How many streams this connection opened.
    opened: u32,
}

/// What the relay answers each connection of one side with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayAnswers {
    /// As its protocol says.
    Well,
    /// It can't be reached.
    Unreachable,
    /// It takes the connection and says nothing.
    Silent,
    /// It closes the connection with this code, and the time from which it
    /// accepts again in seconds, or 0.
    Closes(u16, u64),
    /// It begins with a message that is no challenge.
    NoChallenge,
    /// It takes the connection, and answers once the test says how.
    Waits,
}

pub(super) struct State {
    pub(super) computers: HashMap<[u8; 32], Computer>,
    pub(super) phones: Phones,
    to_computers: RelayAnswers,
    to_devices: RelayAnswers,
    to_phones: RelayAnswers,
    /// Whether the relay holds back its end of each connection that a computer closes.
    holds_ends: bool,
    /// Whether the relay changes the bytes that it passes.
    alters: bool,
    connections: u64,
    /// The path of each connection that a side tried to open.
    tried: Vec<String>,
    /// How many messages of a side woke the relay.
    woken: u64,
    /// How many times a side said that it is still there.
    pings: u64,
}

/// A relay in this process, which a test drives.
pub struct TestRelay {
    this: Weak<Self>,
    name: RelayName,
    state: Mutex<State>,
    changed: watch::Sender<()>,
}

impl TestRelay {
    /// A relay to which nobody is connected.
    pub fn new() -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            name: "relay.example.com".parse().expect("a domain name"),
            state: Mutex::new(State {
                computers: HashMap::new(),
                phones: Phones::new(),
                to_computers: RelayAnswers::Well,
                to_devices: RelayAnswers::Well,
                to_phones: RelayAnswers::Well,
                holds_ends: false,
                alters: false,
                connections: 0,
                tried: Vec::new(),
                woken: 0,
                pings: 0,
            }),
            changed: watch::channel(()).0,
        })
    }

    /// The relay as an app names it.
    pub fn named(self: &Arc<Self>) -> crate::Relay {
        crate::Relay::through(self.name.clone(), self.clone())
    }

    pub(super) fn name(&self) -> &str {
        self.name.as_str()
    }

    pub(super) fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let changed = change(&mut lock_unpoisoned(&self.state));
        self.changed.send_replace(());
        changed
    }

    /// Answer each later connection of a computer so.
    pub fn answer_computers(&self, answers: RelayAnswers) {
        self.change(|state| state.to_computers = answers);
    }

    /// Answer each later connection of a device so.
    pub fn answer_devices(&self, answers: RelayAnswers) {
        self.change(|state| state.to_devices = answers);
    }

    /// Answer each later connection of a phone that vouches so.
    pub fn answer_phone_connections(&self, answers: RelayAnswers) {
        self.change(|state| state.to_phones = answers);
    }

    /// Hold back the relay's end of each connection that a computer closes, or let
    /// them go. The relay knows at once that the computer is gone.
    pub fn hold_ends(&self, holds: bool) {
        self.change(|state| state.holds_ends = holds);
    }

    /// Change the bytes of each later message of a stream.
    pub fn alter_bytes(&self) {
        self.change(|state| state.alters = true);
    }

    /// Have `phone` vouch for `computer` until `end`, in seconds.
    pub fn vouch(&self, computer: &ComputerKey, phone: [u8; 32], end: u64) {
        self.change(|state| {
            let computer = state.computers.entry(*computer.as_bytes()).or_default();
            computer.vouches.insert(phone, end);
            computer.tell_vouches();
        });
    }

    /// Close the connection of `computer` with `code`.
    pub fn close_computer(&self, computer: &ComputerKey, code: u16) {
        self.change(|state| {
            if let Some(computer) = state.computers.get_mut(computer.as_bytes()) {
                computer.leave(closing(code, 0), &|| closing(4010, 0));
            }
        });
    }

    /// Close each device's connection to `computer` with `code`, and the time
    /// from which the relay accepts again in seconds, or 0.
    pub fn close_devices(&self, computer: &ComputerKey, code: u16, until: u64) {
        self.change(|state| {
            let Some(computer) = state.computers.get_mut(computer.as_bytes()) else { return };
            for (number, stream) in std::mem::take(&mut computer.streams) {
                drop(stream.device.send(closing(code, until)));
                computer.say(ended(number, code, until));
            }
        });
    }

    /// Lose each connection, as a restart of the relay does.
    pub fn restart(&self) {
        self.change(|state| {
            for computer in state.computers.values_mut() {
                computer.leave(Said::Cut, &|| Said::Cut);
            }
        });
    }

    /// How many connections to a path that begins with `start` were tried.
    pub fn tries(&self, start: &str) -> usize {
        let state = lock_unpoisoned(&self.state);
        state.tried.iter().filter(|path| path.starts_with(start)).count()
    }

    /// How many messages woke the relay.
    pub fn woken(&self) -> u64 {
        lock_unpoisoned(&self.state).woken
    }

    /// How many times a side said that it is still there, which wakes nobody.
    pub fn pings(&self) -> u64 {
        lock_unpoisoned(&self.state).pings
    }

    /// How many devices' streams to `computer` are open.
    pub fn streams(&self, computer: &ComputerKey) -> usize {
        let state = lock_unpoisoned(&self.state);
        state.computers.get(computer.as_bytes()).map_or(0, |computer| computer.streams.len())
    }

    /// Whether `computer` is connected.
    pub fn has(&self, computer: &ComputerKey) -> bool {
        let state = lock_unpoisoned(&self.state);
        let computer = state.computers.get(computer.as_bytes());
        computer.is_some_and(|computer| computer.connected.is_some())
    }

    /// Wait until `done` holds.
    pub async fn until(&self, done: impl Fn(&Self) -> bool) {
        let mut changed = self.changed.subscribe();
        let waited = async {
            while !done(self) {
                changed.changed().await.expect("the relay has the sender");
            }
        };
        within(waited).await.expect("the relay comes to what the test waits for");
    }

    /// How the relay answers a connection to `path`, once the test says.
    async fn decided(&self, path: &str) -> RelayAnswers {
        let mut changed = self.changed.subscribe();
        loop {
            let answers = lock_unpoisoned(&self.state).answers(path);
            if answers != RelayAnswers::Waits {
                return answers;
            }
            changed.changed().await.expect("the relay has the sender");
        }
    }

    async fn serve(self: Arc<Self>, path: String, bytes: DuplexStream, answers: RelayAnswers) {
        let mut socket = WebSocketStream::from_raw_socket(bytes, Role::Server, None).await;
        let answers = match answers {
            RelayAnswers::Waits => self.decided(&path).await,
            known => known,
        };
        match answers {
            RelayAnswers::Waits => unreachable!("the test said how the relay answers"),
            RelayAnswers::Well | RelayAnswers::Unreachable => {}
            RelayAnswers::Silent => {
                while let Some(Ok(_)) = socket.next().await {}
                return;
            }
            RelayAnswers::Closes(code, until) => {
                let Said::Close(code, text) = closing(code, until) else { return };
                return close(&mut socket, code, text).await;
            }
            RelayAnswers::NoChallenge => {
                // That it enrolled a key.
                drop(socket.send(Message::binary(vec![8])).await);
                while let Some(Ok(_)) = socket.next().await {}
                return;
            }
        }
        if path == "/enroll" {
            return self.enroll(socket).await;
        }
        let (side, key) = path[1..].split_once('/').expect("a path has a side and a key");
        let mut of = [0; 32];
        hex::decode_to_slice(key, &mut of).expect("a path has a key");
        match side {
            "computer" => self.computer(of, socket).await,
            "device" => self.device(of, socket).await,
            "phone" => self.phone(of, socket).await,
            _ => panic!("no side of the relay has the path {path}"),
        }
    }

    async fn computer(&self, key: [u8; 32], mut socket: WebSocketStream<DuplexStream>) {
        let challenge = [7; 32];
        let asks = [&[1], &challenge[..]].concat();
        if socket.send(Message::binary(asks)).await.is_err() {
            return;
        }
        let Some(Ok(Message::Binary(proof))) = socket.next().await else { return };
        let name = self.name.as_str();
        let mut signed = b"bae relay computer\0".to_vec();
        signed.push(name.len() as u8);
        signed.extend_from_slice(name.as_bytes());
        signed.extend_from_slice(&challenge);
        let signature = Signature::from_bytes(proof[1..].try_into().expect("a signature"));
        let proved = SigningKey::from_bytes(key)
            .is_ok_and(|key| proof[0] == 32 && key.verify(&signed, &signature).is_ok());
        if !proved {
            return close(&mut socket, 4001, "wrong-proof".into()).await;
        }
        let (ear, mut hears) = mpsc::unbounded_channel();
        let number = self.change(|state| {
            state.connections += 1;
            let number = state.connections;
            let computer = state.computers.entry(key).or_default();
            computer.leave(closing(4003, 0), &|| closing(4003, 0));
            computer.opened = 0;
            computer.connected = Some((number, ear));
            computer.tell_vouches();
            number
        });
        self.carry(&mut socket, &mut hears, |state, message| {
            state.of_computer(&key, number, message)
        })
        .await;
        self.change(|state| {
            let computer = state.computers.entry(key).or_default();
            if computer.connected.as_ref().is_some_and(|(now, _)| *now == number) {
                computer.leave(Said::Cut, &|| closing(4010, 0));
            }
        });
        let mut changed = self.changed.subscribe();
        while lock_unpoisoned(&self.state).holds_ends {
            changed.changed().await.expect("the relay has the sender");
        }
    }

    async fn device(&self, key: [u8; 32], mut socket: WebSocketStream<DuplexStream>) {
        let (ear, mut hears) = mpsc::unbounded_channel();
        let stream = self.change(|state| {
            let computer = state.computers.entry(key).or_default();
            if computer.connected.is_none() || computer.vouches.is_empty() {
                return None;
            }
            computer.opened += 1;
            let number = computer.opened;
            drop(ear.send(Said::Message(opened(0))));
            computer.say(opened(number));
            let stream = Stream { device: ear, of_device: 0, of_computer: 0 };
            computer.streams.insert(number, stream);
            let connection = computer.connected.as_ref().map(|(connection, _)| *connection);
            Some((connection, number))
        });
        let Some((connection, number)) = stream else {
            return close(&mut socket, 4010, "not-here".into()).await;
        };
        let finished = self
            .carry(&mut socket, &mut hears, |state, message| state.of_device(&key, number, message))
            .await;
        self.change(|state| {
            let computer = state.computers.entry(key).or_default();
            let now = computer.connected.as_ref().map(|(connection, _)| *connection);
            if now == connection && computer.streams.remove(&number).is_some() {
                computer.say(ended(number, if finished { 1000 } else { 4014 }, 0));
            }
        });
    }

    /// Carry a connection's messages until it ends, and say whether the side
    /// closed it with the code 1000. `act` says why a message breaks the
    /// protocol.
    async fn carry(
        &self,
        socket: &mut WebSocketStream<DuplexStream>,
        hears: &mut mpsc::UnboundedReceiver<Said>,
        act: impl Fn(&mut State, &[u8]) -> Result<(), &'static str>,
    ) -> bool {
        loop {
            tokio::select! {
                biased;
                said = hears.recv() => match said {
                    Some(Said::Message(message)) => {
                        if socket.send(Message::binary(message)).await.is_err() {
                            return false;
                        }
                    }
                    Some(Said::Close(code, text)) => {
                        close(socket, code, text).await;
                        return false;
                    }
                    Some(Said::Cut) | None => return false,
                },
                sent = socket.next() => match sent {
                    Some(Ok(Message::Binary(message))) => {
                        let acted = self.change(|state| {
                            state.woken += 1;
                            act(state, &message)
                        });
                        if let Err(broken) = acted {
                            close(socket, 4000, format!("broken-message {broken}")).await;
                            return false;
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        assert_eq!(text.as_str(), "ping", "a side says nothing else in text");
                        if socket.send(Message::text("pong")).await.is_err() {
                            return false;
                        }
                        self.change(|state| state.pings += 1);
                    }
                    Some(Ok(Message::Close(frame))) => {
                        return frame.is_some_and(|frame| u16::from(frame.code) == 1000);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return false,
                },
            }
        }
    }
}

impl State {
    /// How the relay answers a connection to `path`.
    fn answers(&self, path: &str) -> RelayAnswers {
        match &path[1..path.len().min(7)] {
            "comput" => self.to_computers,
            "device" => self.to_devices,
            _ => self.to_phones,
        }
    }

    fn of_computer(
        &mut self,
        key: &[u8; 32],
        connection: u64,
        message: &[u8],
    ) -> Result<(), &'static str> {
        let alters = self.alters;
        let computer = self.computers.get_mut(key).ok_or("no computer")?;
        if computer.connected.as_ref().is_none_or(|(now, _)| *now != connection) {
            return Ok(());
        }
        let (kind, rest) = message.split_first().ok_or("empty")?;
        if matches!(kind, 33..=35) {
            return self.of_phone(*key, *kind, rest);
        }
        let (number, rest) = number(rest).ok_or("short")?;
        if number == 0 || number > computer.opened {
            return Err("never opened");
        }
        // An end and a message can cross.
        let Some(stream) = computer.streams.get_mut(&number) else { return Ok(()) };
        match kind {
            16 => {
                spend(&mut stream.of_computer, rest)?;
                drop(stream.device.send(Said::Message(data(0, rest, alters))));
            }
            17 => {
                let count = grant(&mut stream.of_device, rest)?;
                drop(stream.device.send(Said::Message(granted(0, count))));
            }
            36 => {
                drop(stream.device.send(closing(1000, 0)));
                computer.streams.remove(&number);
            }
            _ => return Err("unknown"),
        }
        Ok(())
    }

    /// What the computer says of a phone.
    fn of_phone(&mut self, key: [u8; 32], kind: u8, rest: &[u8]) -> Result<(), &'static str> {
        let (phone, rest) = rest.split_first_chunk().ok_or("short")?;
        match (kind, rest.first_chunk()) {
            (33, Some(challenge)) => {
                // The relay would close the connection with 4001.
                assert!(agreed("relay.example.com", key, *phone, rest), "a false agreement");
                self.phones.answer(key, *phone, Some(*challenge), true);
            }
            (34, Some(challenge)) => self.phones.answer(key, *phone, Some(*challenge), false),
            (35, None) => {
                self.phones.answer(key, *phone, None, false);
                let computer = self.computers.get_mut(&key).ok_or("no computer")?;
                if computer.vouches.remove(phone).is_some() {
                    self.phones.ended.insert((key, *phone));
                    computer.tell_vouches();
                }
                computer.say([&[4], &phone[..]].concat());
                if computer.vouches.is_empty() {
                    for (number, stream) in std::mem::take(&mut computer.streams) {
                        drop(stream.device.send(closing(4010, 0)));
                        computer.say(ended(number, 4013, 0));
                    }
                }
            }
            _ => return Err("a message about a phone"),
        }
        Ok(())
    }

    fn of_device(
        &mut self,
        key: &[u8; 32],
        stream: u32,
        message: &[u8],
    ) -> Result<(), &'static str> {
        let alters = self.alters;
        let computer = self.computers.get_mut(key).ok_or("no computer")?;
        let (kind, rest) = message.split_first().ok_or("empty")?;
        let (named, rest) = number(rest).ok_or("short")?;
        if named != 0 {
            return Err("a device's stream is 0");
        }
        let Some(open) = computer.streams.get_mut(&stream) else { return Ok(()) };
        let passed = match kind {
            16 => {
                spend(&mut open.of_device, rest)?;
                data(stream, rest, alters)
            }
            17 => granted(stream, grant(&mut open.of_computer, rest)?),
            _ => return Err("unknown"),
        };
        computer.say(passed);
        Ok(())
    }
}

impl Computer {
    pub(super) fn say(&self, message: Vec<u8>) {
        if let Some((_, ear)) = &self.connected {
            drop(ear.send(Said::Message(message)));
        }
    }

    pub(super) fn tell_vouches(&self) {
        if self.lists_held {
            return;
        }
        let mut message = vec![2];
        for (phone, end) in &self.vouches {
            message.extend_from_slice(phone);
            message.extend_from_slice(&end.to_be_bytes());
        }
        self.say(message);
    }

    /// The computer's connection ends as `said` says, and the connection of
    /// each device as `devices` does.
    fn leave(&mut self, said: Said, devices: &dyn Fn() -> Said) {
        if let Some((_, ear)) = self.connected.take() {
            drop(ear.send(said));
        }
        for stream in std::mem::take(&mut self.streams).into_values() {
            drop(stream.device.send(devices()));
        }
    }
}

fn number(fields: &[u8]) -> Option<(u32, &[u8])> {
    let (number, rest) = fields.split_first_chunk()?;
    Some((u32::from_be_bytes(*number), rest))
}

/// Take the bytes `sent` off the credit of the side that sent them.
fn spend(credit: &mut u32, sent: &[u8]) -> Result<(), &'static str> {
    if sent.is_empty() || sent.len() > 65_536 {
        return Err("a stream's message has 1 to 65,536 bytes");
    }
    *credit = credit.checked_sub(sent.len() as u32).ok_or("more than the credit")?;
    Ok(())
}

/// Give the other side the count in `fields`.
fn grant(credit: &mut u32, fields: &[u8]) -> Result<u32, &'static str> {
    let (count, _) = number(fields).ok_or("short")?;
    *credit = credit.saturating_add(count);
    if count == 0 || *credit > MOST_CREDIT {
        return Err("a grant past the most");
    }
    Ok(count)
}

fn opened(number: u32) -> Vec<u8> {
    [&[5], &number.to_be_bytes()[..]].concat()
}

fn granted(number: u32, count: u32) -> Vec<u8> {
    [&[17], &number.to_be_bytes()[..], &count.to_be_bytes()[..]].concat()
}

fn data(number: u32, bytes: &[u8], alters: bool) -> Vec<u8> {
    let mut message = [&[16], &number.to_be_bytes()[..], bytes].concat();
    if alters {
        *message.last_mut().expect("a stream's message has bytes") ^= 1;
    }
    message
}

fn ended(number: u32, code: u16, until: u64) -> Vec<u8> {
    let (number, code, until) = (number.to_be_bytes(), code.to_be_bytes(), until.to_be_bytes());
    [&[6], &number[..], &code[..], &until[..]].concat()
}

fn closing(code: u16, until: u64) -> Said {
    let text = if until == 0 { "reason".into() } else { format!("reason {until}") };
    Said::Close(code, text)
}

/// Close `socket`, and let what was said before arrive.
pub(super) async fn close(socket: &mut WebSocketStream<DuplexStream>, code: u16, text: String) {
    let frame = CloseFrame { code: code.into(), reason: text.into() };
    if socket.close(Some(frame)).await.is_ok() {
        while let Some(Ok(_)) = socket.next().await {}
    }
}

#[async_trait::async_trait]
impl RelayConnector for TestRelay {
    async fn open(
        &self,
        relay: &RelayName,
        path: &str,
    ) -> Result<Box<dyn ByteStream>, RelayUnreachable> {
        assert_eq!(*relay, self.name);
        let answers = self.change(|state| {
            state.tried.push(path.to_owned());
            state.answers(path)
        });
        if answers == RelayAnswers::Unreachable {
            return Err(RelayUnreachable::new("the test's relay can't be reached"));
        }
        let (side, relay) = tokio::io::duplex(64 * 1024);
        let this = self.this.upgrade().expect("the test has the relay");
        drop(tokio::spawn(this.serve(path.to_owned(), relay, answers)));
        Ok(Box::new(side))
    }
}
