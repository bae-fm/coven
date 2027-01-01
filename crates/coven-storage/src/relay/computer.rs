//! The socket that the computer that keeps a store has to the relay, and the
//! devices' streams that the relay opens over it (§20.2).

use super::agreements::{Agreements, OfPhones};
use super::lane::{lane, Arrived, LaneEnd, RelayedStream};
use super::messages::{Closed, FromRelay, Reason, ToRelay};
use super::socket::{self, Socket, OUTGOING};
use super::{grown, path_of, Relay, LONG_WAIT};
use coven_crypto::{ComputerKeys, Signature};
use coven_foundation::clock::ClockRef;
use coven_foundation::counted::CountWatch;
use coven_foundation::task::{caught, report, Bug, BugSinkRef};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{mpsc, watch};

/// The wait after another computer proved the same key, so that two copies of
/// one computer don't replace each other in a loop.
const REPLACED_WAIT: Duration = Duration::from_secs(600);

/// How the computer that keeps the store stands with the relay (§20.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayServing {
    /// The app has the relay off, or gave none.
    Off,
    /// The computer has yet to hear from the relay.
    Connecting,
    /// Devices reach the computer through the relay.
    Open,
    /// The relay knows the computer, and no phone vouches for it, so no
    /// device reaches it there.
    NoVouch,
    /// The day's bytes are used up, until the relay's next day begins.
    OverLimit,
    /// The relay can't be reached. The computer tries again after a second,
    /// and doubles that wait up to a minute.
    Unreachable,
    /// The relay's owner blocked the computer. It tries again each hour.
    Blocked,
    /// Another computer has the same key, as after its disk was copied, and it
    /// connected later. This one tries again after 10 minutes.
    Replaced,
    /// A fault of coven's keeps the computer from the relay. It tries again
    /// each hour.
    Fault,
}

coven_foundation::column_names!(RelayServing, "computer's standing with the relay", {
    Off => "off",
    Connecting => "connecting",
    Open => "open",
    NoVouch => "no_vouch",
    OverLimit => "over_limit",
    Unreachable => "unreachable",
    Blocked => "blocked",
    Replaced => "replaced",
    Fault => "fault",
});

/// How the computer stands with the relay, and until when.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayStatus {
    /// How it stands.
    pub serving: RelayServing,
    /// When a day's limit ends. None with each other standing.
    pub until: Option<SystemTime>,
}

impl From<RelayServing> for RelayStatus {
    fn from(serving: RelayServing) -> Self {
        Self { serving, until: None }
    }
}

/// The relay through which a computer serves its store, where the app named one.
pub struct ServedRelay {
    relay: Relay,
    /// The reports that end a wait: the computer joined a network, or the
    /// person retries.
    reports: CountWatch,
    show: Box<dyn Fn(RelayStatus) + Send + Sync>,
}

impl ServedRelay {
    /// Serve through `relay`, have each of `reports` end the wait before a relay
    /// that couldn't be reached is tried again, and give `show` how the computer
    /// stands with it, as that changes.
    pub fn new(
        relay: Relay,
        reports: CountWatch,
        show: impl Fn(RelayStatus) + Send + Sync + 'static,
    ) -> Self {
        Self { relay, reports, show: Box::new(show) }
    }

    /// The relay.
    pub(crate) fn relay(&self) -> &Relay {
        &self.relay
    }
}

/// The app's switch for the relay. Each turn has a number, so that an off and an on
/// that come close together still end the connection from before them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Switch {
    pub(super) on: bool,
    pub(super) turn: u64,
}

impl Switch {
    /// The switch of a server that starts.
    pub(crate) fn new(on: bool) -> Self {
        Self { on, turn: 0 }
    }

    /// The switch after its next turn, or none where it is `on` already.
    pub(crate) fn turned(self, on: bool) -> Option<Self> {
        (self.on != on).then_some(Self { on, turn: self.turn + 1 })
    }
}

/// Resolves once the app turned `switch` again after its turn `turn`.
async fn turned_again(turn: u64, switch: &mut watch::Receiver<Switch>) {
    // A server that is gone serves nobody through the relay either.
    drop(switch.wait_for(|switch| switch.turn != turn).await);
}

/// The socket of one computer to its relay.
pub(crate) struct RelaySocket {
    relay: Relay,
    keys: ComputerKeys,
    /// The phones that may vouch for the computer.
    agreements: Arc<Agreements>,
    /// Where each stream that a device opens goes to be served.
    streams: mpsc::UnboundedSender<RelayedStream>,
    /// How the computer stands with the relay, as `show` was told last.
    shown: Option<RelayStatus>,
    show: Box<dyn Fn(RelayStatus) + Send + Sync>,
    reports: CountWatch,
    /// When the day's limit that the relay told last ends. The relay names it
    /// only as it ends a stream, so it outlasts a connection.
    limit: Option<SystemTime>,
    clock: ClockRef,
    bugs: BugSinkRef,
}

/// What a connection led to.
struct Ended {
    closed: Closed,
    /// Whether the relay accepted the computer's proof.
    opened: bool,
}

/// How long the computer waits after an end, and what it shows meanwhile.
struct Wait {
    shown: RelayServing,
    wait: Duration,
}

impl RelaySocket {
    pub(crate) fn new(
        served: ServedRelay,
        keys: ComputerKeys,
        agreements: Arc<Agreements>,
        streams: mpsc::UnboundedSender<RelayedStream>,
        clock: ClockRef,
        bugs: BugSinkRef,
    ) -> Self {
        let ServedRelay { relay, reports, show } = served;
        Self {
            relay,
            keys,
            agreements,
            streams,
            shown: None,
            show,
            reports,
            limit: None,
            clock,
            bugs,
        }
    }

    /// Keep the socket while `switch` has the relay on, until the server that
    /// turns it is gone.
    pub(crate) async fn keep(&mut self, mut switch: watch::Receiver<Switch>) {
        loop {
            self.show(RelayServing::Off);
            let turn = match switch.wait_for(|switch| switch.on).await {
                Ok(on) => on.turn,
                Err(_) => return,
            };
            self.show(RelayServing::Connecting);
            self.keep_while_on(turn, &mut switch).await;
        }
    }

    /// Connect again after each end, once its wait is over, until the turn `turn` of
    /// `switch` is over.
    async fn keep_while_on(&mut self, turn: u64, switch: &mut watch::Receiver<Switch>) {
        let mut failures = 0;
        let agreements = self.agreements.clone();
        loop {
            self.reports.read();
            let connection = agreements.reaching(turn, self.connect(turn, switch));
            let Wait { shown, wait } = match caught(SERVING, connection).await {
                Ok(None) => return,
                Ok(Some(Ended { closed, opened })) => {
                    if opened {
                        // A report from before the end says nothing of it.
                        self.reports.read();
                        failures = 0;
                    }
                    self.after(closed, &mut failures)
                }
                Err(bug) => {
                    report(self.bugs.as_ref(), &bug);
                    Wait { shown: RelayServing::Fault, wait: LONG_WAIT }
                }
            };
            self.show(shown);
            let over = self.clock.wait_out(wait);
            let report = async {
                // The store's waits end with the store.
                if self.reports.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                biased;
                () = turned_again(turn, switch) => return,
                () = over => {}
                () = report => {}
            }
        }
    }

    fn show(&mut self, status: impl Into<RelayStatus>) {
        let status = status.into();
        if self.shown.replace(status) != Some(status) {
            (self.show)(status);
        }
    }

    /// What follows an end of the socket.
    fn after(&self, closed: Closed, failures: &mut u32) -> Wait {
        let fault = |said: &'static str| {
            report(self.bugs.as_ref(), &Bug::new(SERVING, said));
            Wait { shown: RelayServing::Fault, wait: LONG_WAIT }
        };
        match closed.reason {
            Some(Reason::Blocked) => Wait { shown: RelayServing::Blocked, wait: LONG_WAIT },
            Some(Reason::Replaced) => Wait { shown: RelayServing::Replaced, wait: REPLACED_WAIT },
            Some(Reason::BrokenMessage) => {
                fault("the relay says that this computer broke the protocol")
            }
            Some(Reason::WrongProof) => {
                fault("the relay says that this computer's signature is wrong")
            }
            _ => {
                let wait = grown(*failures);
                *failures += 1;
                Wait { shown: RelayServing::Unreachable, wait }
            }
        }
    }

    /// Open a WebSocket to the relay, and sign its challenge.
    async fn meet(&self) -> Result<(Socket, Signature), Closed> {
        let path = path_of("computer", &self.keys.public());
        let mut socket = socket::open(&self.relay, &path, &self.clock).await?;
        match socket.first().await? {
            FromRelay::Challenge(challenge) => {
                let proof = self.keys.relay_proof(self.relay.name().as_str(), &challenge);
                Ok((socket, proof))
            }
            _ => Err(Closed::UNSAID),
        }
    }

    /// Connect, and serve until the connection ends, or until the turn `turn` of
    /// `switch` is over: none then. The streams that are open at that moment have
    /// [`LAST_WORDS`] to end.
    async fn connect(&mut self, turn: u64, switch: &mut watch::Receiver<Switch>) -> Option<Ended> {
        let met = tokio::select! {
            met = self.meet() => met,
            () = turned_again(turn, switch) => return None,
        };
        let (socket, proof) = match met {
            Ok(met) => met,
            Err(closed) => return Some(Ended { closed, opened: false }),
        };
        let (out, outgoing) = mpsc::channel(OUTGOING);
        let (hears, heard) = mpsc::unbounded_channel();
        let hear = move |message| {
            // The other half ends with this one.
            drop(hears.send(message));
            Ok(())
        };
        let (clock, leaves) = (self.clock.clone(), switch.clone());
        let serving = async {
            tokio::join!(socket.carry(outgoing, hear), self.answer(proof, heard, out, turn, leaves))
        };
        tokio::select! {
            (closed, answered) = serving => match answered {
                Answered::Left => None,
                Answered::Ended { opened } => Some(Ended { closed, opened }),
            },
            () = async { turned_again(turn, switch).await; clock.deadline(LAST_WORDS).await } => None,
        }
    }

    /// How the computer stands now, which the relay last told of its vouches.
    fn standing(&self, vouched: RelayServing) -> RelayStatus {
        match (vouched, self.limit) {
            (RelayServing::Open, Some(until)) if until > self.clock.now() => {
                RelayStatus { serving: RelayServing::OverLimit, until: Some(until) }
            }
            _ => vouched.into(),
        }
    }

    /// Ends as the day's limit does.
    fn limit_over(&self) -> Deadline {
        match self.limit {
            Some(until) => {
                self.clock.deadline(until.duration_since(self.clock.now()).unwrap_or_default())
            }
            None => Box::pin(std::future::pending()),
        }
    }

    /// Prove the key, then act on each message until the connection ends. Once
    /// the turn `turn` of `switch` is over, this ends with the last stream.
    async fn answer(
        &mut self,
        proof: Signature,
        mut heard: mpsc::UnboundedReceiver<FromRelay>,
        out: mpsc::Sender<ToRelay>,
        turn: u64,
        mut switch: watch::Receiver<Switch>,
    ) -> Answered {
        let mut opened = false;
        if out.send(ToRelay::Proof(*proof.as_bytes())).await.is_err() {
            return Answered::Ended { opened };
        }
        // The streams wait for places among the messages that go out, and need
        // this loop to take theirs. So the loop's own answers wait beside it, in
        // their order.
        let (post, mut posted) = mpsc::unbounded_channel();
        let posting = async {
            while let Some(answer) = posted.recv().await {
                if out.send(answer).await.is_err() {
                    return;
                }
            }
        };
        let mut posting = std::pin::pin!(posting);
        // So do the answers about phones, which wait for nothing of this loop.
        let (asks, asked) = mpsc::unbounded_channel();
        let agreements = self.agreements.clone();
        let (relay, keys) = (self.relay.name().clone(), self.keys.clone());
        let agreeing = agreements.answer(turn, &relay, &keys, asked, post.clone());
        let mut agreeing = Box::pin(agreeing);
        let of_phones = |said| asks.send(said).expect("the answers last as long as the loop");
        let mut streams: HashMap<u32, mpsc::UnboundedSender<Arrived>> = HashMap::new();
        let mut lanes = FuturesUnordered::new();
        // What the relay said of the vouches.
        let mut vouched = RelayServing::Connecting;
        let mut limit_over = self.limit_over();
        let mut leaves = false;
        while !leaves || !lanes.is_empty() {
            let answer = tokio::select! {
                biased;
                message = heard.recv() => match message {
                    None => return Answered::Ended { opened },
                    Some(FromRelay::Vouches(vouches)) => {
                        opened = true;
                        vouched = match vouches.is_empty() {
                            true => RelayServing::NoVouch,
                            false => RelayServing::Open,
                        };
                        self.show(self.standing(vouched));
                        let phones = vouches.into_iter().map(|(phone, _)| phone).collect();
                        of_phones(OfPhones::Vouch(phones));
                        None
                    }
                    Some(FromRelay::AgreementAsked(phone, challenge)) => {
                        of_phones(OfPhones::Asked(phone, challenge));
                        None
                    }
                    Some(FromRelay::AgreementEnded(phone)) => {
                        of_phones(OfPhones::Ended(phone));
                        None
                    }
                    Some(FromRelay::AgreementNotEnded(phone)) => {
                        of_phones(OfPhones::NotEnded(phone));
                        None
                    }
                    Some(FromRelay::Opened(number)) => {
                        let (lane, stream) = lane(number, self.clock.clone());
                        let (arrives, arrived) = mpsc::unbounded_channel();
                        streams.insert(number, arrives);
                        let out = &out;
                        lanes.push(async move { (number, lane.carry(arrived, out).await) });
                        // A server that stops ends the stream with its drop.
                        drop(self.streams.send(stream));
                        None
                    }
                    Some(FromRelay::Ended(number, closed)) => {
                        // The lane hands over what arrived before, and ends.
                        streams.remove(&number);
                        tracing::debug!(number, reason = ?closed.reason, "a relayed stream ended");
                        match (closed.reason, closed.until) {
                            (Some(Reason::DayLimit), Some(until)) => {
                                self.limit = Some(until);
                                limit_over = self.limit_over();
                                self.show(self.standing(vouched));
                            }
                            (Some(Reason::DayLimit), None) => {
                                tracing::warn!("the relay told a day's limit without its end");
                            }
                            _ => {}
                        }
                        None
                    }
                    Some(FromRelay::Data(number, bytes)) => {
                        pass(&streams, number, Arrived::Data(bytes));
                        None
                    }
                    Some(FromRelay::Grant(number, count)) => {
                        pass(&streams, number, Arrived::Grant(count));
                        None
                    }
                    // The relay challenges a computer once, and has the rest
                    // for phones.
                    Some(
                        FromRelay::Challenge(_)
                        | FromRelay::Enrolled
                        | FromRelay::Vouched(_)
                        | FromRelay::Refused(_),
                    ) => {
                        tracing::warn!("the relay sent this computer what it has for another side");
                        return Answered::Ended { opened };
                    }
                },
                () = &mut posting => return Answered::Ended { opened },
                () = &mut agreeing => unreachable!("the answers last as long as the loop"),
                () = &mut limit_over => {
                    self.limit = None;
                    limit_over = self.limit_over();
                    self.show(vouched);
                    None
                }
                () = turned_again(turn, &mut switch), if !leaves => {
                    leaves = true;
                    None
                }
                Some((number, end)) = lanes.next() => {
                    streams.remove(&number);
                    match end {
                        LaneEnd::There => None,
                        LaneEnd::Here => Some(ToRelay::EndStream(number)),
                        LaneEnd::Broken => {
                            tracing::debug!(number, "a peer sent more than this computer granted");
                            Some(ToRelay::EndStream(number))
                        }
                    }
                }
            };
            if let Some(answer) = answer {
                post.send(answer).expect("the loop has the other end");
            }
        }
        // The answers have the other way to post one.
        drop((agreeing, post));
        posting.await;
        Answered::Left
    }
}

/// Why the computer stopped answering a connection.
enum Answered {
    /// The connection ended. `opened` says whether the relay accepted the
    /// computer's proof on it.
    Ended { opened: bool },
    /// The app turned the switch, and each stream has ended.
    Left,
}

type Deadline = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// What serving through the relay is called in a bug.
const SERVING: &str = "serve the store through the relay";

/// How long the open streams have to tell their devices that the relay is off.
const LAST_WORDS: Duration = Duration::from_secs(5);

/// Give a stream what arrived for it. A message and the stream's end can
/// cross, and then nobody takes it.
fn pass(streams: &HashMap<u32, mpsc::UnboundedSender<Arrived>>, number: u32, arrived: Arrived) {
    if let Some(stream) = streams.get(&number) {
        drop(stream.send(arrived));
    }
}

#[cfg(test)]
#[path = "computer_tests.rs"]
pub(super) mod tests;
