//! When a phone vouches at the relay for the computer that keeps its store
//! (§20.2): at first, again once a vouch ended, and to renew one.

use super::Connections;
use crate::computer::wire::{Reply, Request};
use crate::relay::{
    Gave, GivesPhone, Phone, PhoneAsks, PhoneId, RelayVouch, SavedVouch, Tried, VouchLimit,
    VouchRecord, VouchStatus, VouchingRefusal, DAY, LONG_WAIT,
};
use crate::{ByteProgress, StorageError, StorageFailure};
use coven_foundation::clock::WallTimerError;
use coven_foundation::task::{report, report_carried, Bug, BugSinkRef};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// How long before its end a vouch is renewed. The relay gives 90 days, so a phone
/// renews after 30, and one that is used each month keeps its vouch.
const RENEWED_BEFORE: Duration = Duration::from_secs(60 * 24 * 60 * 60);

/// The wait after the unanswered try number `failures`, counted from 0: a minute,
/// doubled with each, up to an hour. The relay takes 60 requests of a phone in an
/// hour, for each store on it together.
fn grown(failures: u32) -> Duration {
    Duration::from_secs(60 << failures.min(6)).min(LONG_WAIT)
}

/// An open store's phone at the relay.
pub(crate) struct Voucher {
    phone: Phone,
    record: Arc<dyn VouchRecord>,
    bugs: BugSinkRef,
}

impl Voucher {
    pub(crate) fn new(phone: Phone, record: Arc<dyn VouchRecord>, bugs: BugSinkRef) -> Self {
        Self { phone, record, bugs }
    }

    /// Vouch for the computer of `connections` while its list says that the relay is
    /// on, for as long as they are there.
    pub(crate) async fn keep(&self, connections: &Connections) {
        let Err(error) = self.keep_until_no_timer(connections).await;
        // Without its timer the phone would ask late, or never.
        report(self.bugs.as_ref(), &Bug::new("wait to vouch again", error.to_string()));
        let vouch = RelayVouch::Fault;
        self.record.show(VouchStatus { vouch, until: None, next: None });
    }

    async fn keep_until_no_timer(
        &self,
        connections: &Connections,
    ) -> Result<Infallible, WallTimerError> {
        let saved = self.read(connections).await?;
        let (voucher, next) = (self, Next::after(&saved));
        let giving = Giving { given: None, failed: None, failures: 0 };
        Vouched { connections, voucher, saved, next, failures: 0, giving }.keep().await
    }

    /// What the store keeps of its vouch. The phone asks the relay nothing before it
    /// has read that: a limit of the relay's may be among it.
    async fn read(&self, connections: &Connections) -> Result<SavedVouch, WallTimerError> {
        let (reach, clock) = (&connections.reach, &connections.clock);
        let mut way = reach.follow();
        let mut failures = 0;
        loop {
            let reports = self.reports();
            match self.record.saved().await {
                Ok(saved) => return Ok(saved),
                Err(error) => self.failed("read its vouch", &error),
            }
            let at = clock.now() + grown(failures);
            failures += 1;
            while clock.now() < at && self.reports() == reports {
                let (vouch, next) = match connections.has_relay_on() {
                    true => (RelayVouch::Unanswered, Some(at)),
                    false => (RelayVouch::Off, None),
                };
                self.record.show(VouchStatus { vouch, until: None, next });
                tokio::select! {
                    biased;
                    () = way.changed() => {}
                    woke = clock.sleep_until(at) => woke?,
                }
            }
        }
    }

    /// How many reports came that end the wait after an unanswered try: the person
    /// retried, or the phone reached a network. That the person needs the computer
    /// is none. An app says so at each track, and the relay counts the requests.
    fn reports(&self) -> u64 {
        self.record.retries() + self.record.networks()
    }

    /// Log that the store's record failed `work`, or hand on the bug behind that.
    fn failed(&self, work: &'static str, error: &StorageError) {
        if !report_carried(self.bugs.as_ref(), error) {
            tracing::warn!(%error, "the store failed to {work}");
        }
    }
}

/// What the phone does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Next {
    /// Ask the relay now.
    Ask,
    /// The vouch stands, and is renewed on a connection to the computer from then
    /// on.
    Renew(SystemTime),
    /// Ask again at a time, or once `or` came.
    Wait { shown: RelayVouch, at: SystemTime, or: Or },
    /// Ask again once the app says so.
    Refused(VouchingRefusal),
}

/// What ends a wait early.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Or {
    Nothing,
    /// A report beyond the first so many, as [`Voucher::reports`] counts them.
    Report(u64),
    /// A retry of the person's beyond the first so many.
    Retry(u64),
    /// A connection to the computer beyond the first so many.
    Connection(u64),
}

impl Next {
    /// What a store that opens does after what it kept.
    fn after(saved: &SavedVouch) -> Self {
        match (saved.held, saved.until) {
            (Some((limit, at)), _) => Self::Wait { shown: shown(limit), at, or: Or::Nothing },
            (None, Some(until)) => Self::Renew(until - RENEWED_BEFORE),
            (None, None) => Self::Ask,
        }
    }
}

fn shown(limit: VouchLimit) -> RelayVouch {
    match limit {
        VouchLimit::Requests => RelayVouch::TooManyRequests,
        VouchLimit::Computers => RelayVouch::TooManyComputers,
    }
}

/// The phone's vouch for one computer.
struct Vouched<'a> {
    connections: &'a Connections,
    voucher: &'a Voucher,
    saved: SavedVouch,
    next: Next,
    /// How many tries in a row had no answer, or found no place at the relay.
    failures: u32,
    giving: Giving,
}

/// How far the computer has the phone's id. Connections are told apart by how many
/// had opened.
struct Giving {
    /// The connection on which the computer got it last.
    given: Option<u64>,
    /// The connection on which the computer failed to keep it, and when the phone
    /// gives it there again.
    failed: Option<(u64, SystemTime)>,
    /// How often in a row the computer failed to keep it.
    failures: u32,
}

impl Giving {
    /// The computer has the id, and answered on the connection numbered `opens`.
    fn keeps(opens: u64) -> Self {
        Self { given: Some(opens), failed: None, failures: 0 }
    }

    /// When to give the id on the open connection numbered `opens`, unless the
    /// computer got it there.
    fn due(&self, opens: u64, now: SystemTime) -> Option<SystemTime> {
        let again = self.failed.filter(|(failed, _)| *failed == opens).map(|(_, at)| at);
        (self.given != Some(opens)).then_some(again.unwrap_or(now))
    }
}

impl Vouched<'_> {
    async fn keep(mut self) -> Result<Infallible, WallTimerError> {
        let Self { connections, voucher, .. } = self;
        let (reach, clock) = (&connections.reach, &connections.clock);
        let mut way = reach.follow();
        loop {
            let now = clock.now();
            self.drop_ended(now);
            let wakes = if connections.has_relay_on() {
                if let Some(asks) = self.due(now) {
                    self.show(RelayVouch::Asking, None);
                    self.ask(asks).await;
                    continue;
                }
                let gives = self.gives(now);
                if gives.is_some_and(|at| at <= now) {
                    self.give_again().await;
                    continue;
                }
                let (shown, at) = match self.next {
                    Next::Ask => unreachable!("it is due"),
                    // Its end makes a new one due, also where no connection comes.
                    Next::Renew(at) => (RelayVouch::Valid, Some(at).filter(|at| *at > now)),
                    Next::Wait { shown, at, .. } => (shown, Some(at)),
                    Next::Refused(VouchingRefusal::CannotAttest) => {
                        (RelayVouch::CannotAttest, None)
                    }
                    Next::Refused(VouchingRefusal::Revoked) => (RelayVouch::Revoked, None),
                };
                self.show(shown, at.filter(|_| matches!(self.next, Next::Wait { .. })));
                [at, gives, self.saved.until].into_iter().flatten().min()
            } else {
                self.show(RelayVouch::Off, None);
                self.saved.until
            };
            let time = async {
                match wakes {
                    Some(at) => clock.sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = way.changed() => {}
                () = voucher.phone.may_try_again(), if matches!(self.next, Next::Refused(_)) => {
                    self.next = Next::Ask;
                }
                woke = time => woke?,
            }
        }
    }

    /// A vouch whose end has passed makes way for a new one.
    fn drop_ended(&mut self, now: SystemTime) {
        if self.saved.until.is_some_and(|until| until <= now) {
            self.saved.until = None;
            if matches!(self.next, Next::Renew(_)) {
                self.next = Next::Ask;
            }
        }
    }

    /// What the phone asks the relay at `now`, if anything is due.
    fn due(&self, now: SystemTime) -> Option<PhoneAsks> {
        let reach = &self.connections.reach;
        let due = match self.next {
            Next::Ask => true,
            Next::Renew(at) => at <= now && reach.is_connected(),
            Next::Wait { at, or, .. } => {
                at <= now
                    || match or {
                        Or::Nothing => false,
                        Or::Report(seen) => self.voucher.reports() != seen,
                        Or::Retry(seen) => self.voucher.record.retries() != seen,
                        Or::Connection(seen) => reach.opens() != seen,
                    }
            }
            Next::Refused(_) => false,
        };
        let renews = self.saved.until.is_some();
        due.then_some(if renews { PhoneAsks::Renew } else { PhoneAsks::Vouch })
    }

    /// Ask the relay, and settle what follows its answer.
    async fn ask(&mut self, asks: PhoneAsks) {
        let Self { connections, voucher, .. } = *self;
        let (reach, before) = (&connections.reach, self.saved);
        // Counted from before the try, so one of them during it counts.
        let (reports, retries, opens) =
            (voucher.reports(), voucher.record.retries(), reach.opens());
        let (tried, phone) =
            voucher.phone.vouch(&connections.key, asks, connections as &dyn GivesPhone).await;
        self.saved.phone = phone.or(self.saved.phone);
        self.saved.held = None;
        let now = connections.clock.now();
        let wait = |shown, at, or| Next::Wait { shown, at, or };
        self.next = match tried {
            Tried::Vouched(until) if until > now => {
                self.failures = 0;
                self.giving = Giving::keeps(reach.opens());
                self.saved.until = Some(until);
                // To a clock that is ahead, the time to renew seems to have come.
                Next::Renew((until - RENEWED_BEFORE).max(now + DAY))
            }
            Tried::Vouched(until) => {
                tracing::warn!(?until, "the vouch ended already by this phone's clock");
                self.unanswered(now, reports)
            }
            Tried::Unanswered => self.unanswered(now, reports),
            Tried::TooManyRequests(at) => {
                self.saved.held = Some((VouchLimit::Requests, at));
                wait(RelayVouch::TooManyRequests, at, Or::Nothing)
            }
            Tried::TooManyComputers(until) => {
                self.saved.held = Some((VouchLimit::Computers, until));
                wait(RelayVouch::TooManyComputers, until, Or::Nothing)
            }
            // The place of a store that the person deleted is free once its computer
            // ended its agreement, which can be after they retry.
            Tried::NoPlace(until) => {
                let again = self.grown(now);
                let at = until.map_or(again, |until| until.min(again));
                wait(RelayVouch::TooManyComputers, at, Or::Retry(retries))
            }
            Tried::NeedsConnection => {
                wait(RelayVouch::NeedsConnection, now + DAY, Or::Connection(opens))
            }
            Tried::NoVouch => {
                self.saved.until = None;
                match asks {
                    PhoneAsks::Renew => Next::Ask,
                    PhoneAsks::Vouch | PhoneAsks::Read => self.unanswered(now, reports),
                }
            }
            Tried::Refused(refusal) => {
                // The relay ends the vouches of a revoked phone.
                if refusal == VouchingRefusal::Revoked {
                    self.saved.until = None;
                }
                Next::Refused(refusal)
            }
            Tried::Fault => wait(RelayVouch::Fault, now + LONG_WAIT, Or::Nothing),
        };
        if self.saved != before {
            self.save().await;
        }
    }

    /// Nobody could answer: the next try is at the end of a wait that grows, or at
    /// a report after the first `reports`.
    fn unanswered(&mut self, now: SystemTime, reports: u64) -> Next {
        let at = self.grown(now);
        Next::Wait { shown: RelayVouch::Unanswered, at, or: Or::Report(reports) }
    }

    /// The end of the wait after one more try that gave no vouch.
    fn grown(&mut self, now: SystemTime) -> SystemTime {
        self.failures += 1;
        now + grown(self.failures - 1)
    }

    /// When to give the computer the phone's id on the connection that is open,
    /// unless the computer got it there.
    fn gives(&self, now: SystemTime) -> Option<SystemTime> {
        let reach = &self.connections.reach;
        let gives = self.saved.phone.is_some() && reach.is_connected();
        gives.then(|| self.giving.due(reach.opens(), now)).flatten()
    }

    /// Give the computer the phone's id, and hear whether the relay lists the phone.
    /// A vouch that the relay doesn't list is over: the computer or the relay ended
    /// it.
    async fn give_again(&mut self) {
        let Self { connections, .. } = *self;
        let reach = &connections.reach;
        let Some(phone) = self.saved.phone else { return };
        let listed = match connections.give_phone(phone).await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::debug!(%error, "the computer doesn't have the phone's id now");
                let at = connections.clock.now() + grown(self.giving.failures);
                self.giving.failed = Some((reach.opens(), at));
                self.giving.failures += 1;
                return;
            }
        };
        self.giving = Giving::keeps(reach.opens());
        if listed == Some(false) && self.saved.until.is_some() {
            tracing::info!("the phone's vouch is over, and it asks for another one");
            self.saved.until = None;
            self.save().await;
            let held = matches!(self.next, Next::Wait { or: Or::Nothing, .. } | Next::Refused(_));
            if !held {
                self.next = Next::Ask;
            }
        }
    }

    async fn save(&self) {
        if let Err(error) = self.voucher.record.save(self.saved).await {
            self.voucher.failed("keep its vouch", &error);
        }
    }

    fn show(&self, vouch: RelayVouch, next: Option<SystemTime>) {
        self.voucher.record.show(VouchStatus { vouch, until: self.saved.until, next });
    }
}

impl Connections {
    /// Whether the computer's list says that its relay is on.
    fn has_relay_on(&self) -> bool {
        self.known().is_some_and(|known| known.has_relay())
    }

    /// Give the computer the id of the phone that vouches. Answers whether the
    /// relay lists it, or none where the computer can't tell.
    async fn give_phone(&self, phone: PhoneId) -> Result<Option<bool>, StorageError> {
        let (reply, lease) =
            self.ask(Request::GivePhone { phone }, &[], &ByteProgress::unread()).await?;
        let Reply::PhoneKept { listed } = reply else {
            return Err(crate::computer::client::unexpected());
        };
        lease.give_back();
        Ok(listed)
    }
}

#[async_trait::async_trait]
impl GivesPhone for Connections {
    async fn give(&self, phone: PhoneId) -> Gave {
        match self.give_phone(phone).await {
            Ok(_) => Gave::Kept,
            Err(error) => {
                tracing::debug!(%error, "the computer doesn't have the phone's id");
                match error.failure() {
                    StorageFailure::ComputerNotReached | StorageFailure::Network => {
                        Gave::NoConnection
                    }
                    _ => Gave::Failed,
                }
            }
        }
    }
}
