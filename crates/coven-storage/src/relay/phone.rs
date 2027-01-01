//! What a phone says to the relay to vouch for the computer that keeps its store
//! (§20.2, format.md D16): it enrolls its key once, and then asks for a vouch of
//! each store's computer with it.

use super::messages::{Challenge, Closed, FromRelay, PhoneAsks, PhoneId, Reason, ToRelay};
use super::socket::{self, Socket};
use super::vouching_key::{
    LentKey, VouchingKey, VouchingKeyError, VouchingKeyState, VouchingRefusal,
};
use super::{Relay, DAY, LONG_WAIT};
use coven_crypto::{relay_enrollment, relay_request, ComputerKey};
use coven_foundation::clock::ClockRef;
use coven_foundation::task::{report, Bug, BugSinkRef};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// Vouching, as a bug names it.
const VOUCHING: &str = "vouch for the computer that keeps the store";

/// What became of giving the phone's id to the computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Gave {
    /// The computer keeps it.
    Kept,
    /// The phone has no connection to the computer.
    NoConnection,
    /// The computer answered, and doesn't keep it now.
    Failed,
}

/// Gives the computer that keeps the store the id of the phone that vouches.
#[async_trait::async_trait]
pub(crate) trait GivesPhone: Send + Sync {
    async fn give(&self, phone: PhoneId) -> Gave;
}

/// What one try to vouch led to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tried {
    /// The phone vouches until then.
    Vouched(SystemTime),
    /// The relay, the computer or the phone's key gives no answer now.
    Unanswered,
    /// The phone asked the relay too often.
    TooManyRequests(SystemTime),
    /// The phone vouches for as many computers as it may. A place is free once one
    /// of those vouches ends, at the time that the relay names at the latest.
    NoPlace(Option<SystemTime>),
    /// The phone vouched lately for too many computers.
    TooManyComputers(SystemTime),
    /// The computer doesn't know the phone's key, and the phone couldn't give it.
    NeedsConnection,
    /// There is no vouch to renew.
    NoVouch,
    /// The phone can't vouch until the app says so.
    Refused(VouchingRefusal),
    /// Coven or the relay broke the protocol, which the bug sink has.
    Fault,
}

/// A phone at the relay.
pub(crate) struct Phone {
    relay: Relay,
    key: Arc<dyn VouchingKey>,
    clock: ClockRef,
    bugs: BugSinkRef,
}

impl Phone {
    pub(crate) fn new(
        relay: Relay,
        key: Arc<dyn VouchingKey>,
        clock: ClockRef,
        bugs: BugSinkRef,
    ) -> Self {
        Self { relay, key, clock, bugs }
    }

    /// Resolves once the app says that a refused key may be tried again.
    pub(crate) async fn may_try_again(&self) {
        self.key.may_try_again().await;
    }

    /// Vouch for `computer`, or renew the vouch, with the phone's key, which the
    /// phone enrolls first where the relay lacks it. `computer_hears` gives the
    /// computer the key's id before the relay asks the computer about it. Also
    /// answers the id of the key, once the relay has one.
    pub(crate) async fn vouch(
        &self,
        computer: &ComputerKey,
        asks: PhoneAsks,
        computer_hears: &dyn GivesPhone,
    ) -> (Tried, Option<PhoneId>) {
        let mut key = self.key.lend().await;
        // A key that the relay or the phone has lost makes way for another one,
        // once.
        for _ in 0..2 {
            let phone = match self.enrolled(key.as_mut(), computer).await {
                Ok(phone) => phone,
                Err(tried) => return (tried, None),
            };
            let gave = computer_hears.give(phone).await;
            if gave == Gave::Failed {
                return (Tried::Unanswered, Some(phone));
            }
            let answer = self.request(key.as_mut(), phone, computer, asks).await;
            match answer {
                Ok(FromRelay::Vouched(until)) => return (Tried::Vouched(until), Some(phone)),
                Ok(FromRelay::Refused(Closed { reason: Some(Reason::NotEnrolled), .. }))
                | Err(Unheard::Key(VouchingKeyError::KeyGone)) => {}
                Ok(FromRelay::Refused(closed)) => {
                    return (self.refused(key.as_mut(), closed, gave).await, Some(phone))
                }
                Ok(other) => return (self.fault(&format!("answered with {other:?}")), Some(phone)),
                Err(Unheard::Closed(closed)) => {
                    return (self.refused(key.as_mut(), closed, gave).await, Some(phone))
                }
                Err(Unheard::Key(error)) => return (unanswered(&error), Some(phone)),
                Err(Unheard::Fault) => return (Tried::Fault, Some(phone)),
            }
            if let Err(error) = key.keep(VouchingKeyState::NotEnrolled).await {
                return (unanswered(&error), None);
            }
        }
        (Tried::Unanswered, None)
    }

    /// The id of the phone's key at the relay, which enrolls it where that is still
    /// to be done.
    async fn enrolled(
        &self,
        key: &mut dyn LentKey,
        computer: &ComputerKey,
    ) -> Result<PhoneId, Tried> {
        match key.state() {
            VouchingKeyState::Enrolled(phone) => Ok(phone),
            VouchingKeyState::Refused(refusal) => Err(Tried::Refused(refusal)),
            VouchingKeyState::NotEnrolled => self.enroll(key).await,
            // The answer to the enrollment was lost. The relay has the key where it
            // says anything of the phone's vouch.
            VouchingKeyState::Sent(phone) => {
                let unheard = match self.request(key, phone, computer, PhoneAsks::Read).await {
                    Ok(FromRelay::Vouched(_)) => None,
                    Ok(FromRelay::Refused(closed)) => match closed.reason {
                        Some(Reason::NotEnrolled) => return self.enroll_another(key).await,
                        Some(Reason::VouchExpired | Reason::VouchEnded | Reason::NoVouch) => None,
                        _ => Some(closed),
                    },
                    Ok(other) => return Err(self.fault(&format!("answered with {other:?}"))),
                    Err(Unheard::Key(VouchingKeyError::KeyGone)) => {
                        return self.enroll_another(key).await
                    }
                    Err(Unheard::Key(error)) => return Err(unanswered(&error)),
                    Err(Unheard::Fault) => return Err(Tried::Fault),
                    Err(Unheard::Closed(closed)) => Some(closed),
                };
                match unheard {
                    Some(closed) => Err(self.refused(key, closed, Gave::NoConnection).await),
                    None => {
                        let kept = key.keep(VouchingKeyState::Enrolled(phone)).await;
                        kept.map(|()| phone).map_err(|error| unanswered(&error))
                    }
                }
            }
        }
    }

    async fn enroll_another(&self, key: &mut dyn LentKey) -> Result<PhoneId, Tried> {
        let kept = key.keep(VouchingKeyState::NotEnrolled).await;
        kept.map_err(|error| unanswered(&error))?;
        self.enroll(key).await
    }

    /// Attest a key of the phone's, and have the relay keep it. The app keeps that
    /// the attestation is sent before it is, so that a lost answer costs no
    /// second key.
    async fn enroll(&self, key: &mut dyn LentKey) -> Result<PhoneId, Tried> {
        // The relay can refuse one attestation that it would take the next time.
        for last in [false, true] {
            let sent = self.send_attestation(key).await;
            let refused = match sent {
                Ok((phone, FromRelay::Enrolled)) => {
                    let kept = key.keep(VouchingKeyState::Enrolled(phone)).await;
                    return kept.map(|()| phone).map_err(|error| unanswered(&error));
                }
                Ok((_, FromRelay::Refused(closed))) => closed,
                Ok((_, other)) => return Err(self.fault(&format!("answered with {other:?}"))),
                Err(Unheard::Key(VouchingKeyError::CannotAttest)) => {
                    return Err(self.lasting(key, VouchingRefusal::CannotAttest).await)
                }
                Err(Unheard::Key(error)) => return Err(unanswered(&error)),
                Err(Unheard::Fault) => return Err(Tried::Fault),
                Err(Unheard::Closed(closed)) => {
                    return Err(self.refused(key, closed, Gave::NoConnection).await)
                }
            };
            // It may have failed after it kept the key.
            if refused.reason != Some(Reason::RelayFailed) {
                let kept = key.keep(VouchingKeyState::NotEnrolled).await;
                kept.map_err(|error| unanswered(&error))?;
            }
            if refused.reason != Some(Reason::WrongAttestation) {
                return Err(self.refused(key, refused, Gave::NoConnection).await);
            }
            if last {
                return Err(self.lasting(key, VouchingRefusal::CannotAttest).await);
            }
        }
        unreachable!("the second refusal is the last")
    }

    async fn send_attestation(
        &self,
        key: &mut dyn LentKey,
    ) -> Result<(PhoneId, FromRelay), Unheard> {
        let (mut socket, challenge) = self.open("/enroll").await?;
        let bytes = relay_enrollment(self.relay.name().as_str(), &challenge);
        let attested = key.attest(&bytes).await?;
        key.keep(VouchingKeyState::Sent(attested.phone)).await?;
        let enroll = ToRelay::Enroll(attested.platform, attested.bytes);
        Ok((attested.phone, socket.ask(enroll).await?))
    }

    /// Ask the relay for what `asks` says of `computer`, signed with the key called
    /// `phone`.
    async fn request(
        &self,
        key: &mut dyn LentKey,
        phone: PhoneId,
        computer: &ComputerKey,
        asks: PhoneAsks,
    ) -> Result<FromRelay, Unheard> {
        let (mut socket, challenge) = self.open(&format!("/phone/{phone}")).await?;
        let request = asks.of(computer);
        let bytes = relay_request(self.relay.name().as_str(), &challenge, &request);
        let signature = key.sign(&bytes).await?;
        let answer = socket.ask(ToRelay::Request(request, signature)).await?;
        socket.finish().await;
        Ok(answer)
    }

    /// Open a WebSocket to `path` of the relay, and hear its challenge.
    async fn open(&self, path: &str) -> Result<(Socket, Challenge), Unheard> {
        let mut socket = socket::open(&self.relay, path, &self.clock).await?;
        match socket.first().await? {
            FromRelay::Challenge(challenge) => Ok((socket, challenge)),
            other => {
                self.fault(&format!("began with {other:?}"));
                Err(Unheard::Fault)
            }
        }
    }

    /// What follows a refusal of the relay, or an end of the connection. `gave`
    /// says what the computer did with the phone's id.
    async fn refused(&self, key: &mut dyn LentKey, closed: Closed, gave: Gave) -> Tried {
        let Some(reason) = closed.reason else { return Tried::Unanswered };
        tracing::info!(?reason, "the relay refused the phone that vouches");
        let now = self.clock.now();
        // By a clock that is ahead of the relay's, the relay's time can be over.
        let named = closed.until.filter(|until| *until > now);
        let until = |without: Duration| named.unwrap_or(now + without);
        match reason {
            Reason::ComputerDisagreed if gave == Gave::NoConnection => Tried::NeedsConnection,
            Reason::TooManyRequests => Tried::TooManyRequests(until(LONG_WAIT)),
            Reason::FiveComputers => Tried::NoPlace(named),
            Reason::TenComputers => Tried::TooManyComputers(until(DAY)),
            Reason::VouchExpired | Reason::VouchEnded | Reason::NoVouch => Tried::NoVouch,
            Reason::PlatformOff
            | Reason::WrongAttestation
            | Reason::AnotherApp
            | Reason::DevelopmentBuild
            | Reason::UnlockedPhone => self.lasting(key, VouchingRefusal::CannotAttest).await,
            Reason::PhoneRevoked => self.lasting(key, VouchingRefusal::Revoked).await,
            Reason::BrokenMessage | Reason::WrongSignature => {
                self.fault(&format!("refused the phone with {reason:?}"))
            }
            _ => Tried::Unanswered,
        }
    }

    /// Have each store on the phone know that the relay refuses the phone for good.
    /// A refusal that the app doesn't keep is met again at the next try.
    async fn lasting(&self, key: &mut dyn LentKey, refusal: VouchingRefusal) -> Tried {
        match key.keep(VouchingKeyState::Refused(refusal)).await {
            Ok(()) => Tried::Refused(refusal),
            Err(error) => unanswered(&error),
        }
    }

    /// The relay said something that its protocol has only after a fault of a side.
    fn fault(&self, said: &str) -> Tried {
        report(self.bugs.as_ref(), &Bug::new(VOUCHING, format!("the relay {said}")));
        Tried::Fault
    }
}

/// Why the relay's answer didn't come.
enum Unheard {
    Closed(Closed),
    /// The phone's key gave nothing to send.
    Key(VouchingKeyError),
    /// The relay broke the protocol, which the bug sink has.
    Fault,
}

impl From<Closed> for Unheard {
    fn from(closed: Closed) -> Self {
        Self::Closed(closed)
    }
}

impl From<VouchingKeyError> for Unheard {
    fn from(error: VouchingKeyError) -> Self {
        Self::Key(error)
    }
}

fn unanswered(error: &VouchingKeyError) -> Tried {
    tracing::warn!(error = error as &dyn std::error::Error, "the phone's key can't vouch now");
    Tried::Unanswered
}

#[cfg(test)]
#[path = "phone_tests.rs"]
mod tests;
