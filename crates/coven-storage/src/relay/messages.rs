//! The relay's messages (format.md D16): one binary WebSocket message each, a
//! byte for the kind and then the fields, with the high byte of a number
//! first.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use coven_crypto::ComputerKey;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The text that a side sends to say that it is still there, and the relay's
/// answer.
pub(super) const PING: &str = "ping";
pub(super) const PONG: &str = "pong";

/// The most bytes of a stream in one message.
pub(super) const MOST_DATA: usize = 65_536;

/// The most bytes that a receiver has granted and not yet received.
pub(super) const MOST_CREDIT: u32 = 524_288;

/// The bytes before those of a stream: the kind and the stream's number.
const STREAM_HEAD: usize = 5;

/// A random value that the relay has one side sign.
pub(super) type Challenge = [u8; 32];

/// What names a phone to a relay: the SHA-256 of the key that it enrolled
/// there. Written as 64 lowercase hexadecimal digits.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct PhoneId(pub [u8; 32]);

/// Text that is no phone's id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a phone's id at a relay is 64 lowercase hexadecimal digits")]
pub struct InvalidPhoneId;

impl fmt::Display for PhoneId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::encode(self.0))
    }
}

impl From<PhoneId> for String {
    fn from(phone: PhoneId) -> Self {
        phone.to_string()
    }
}

impl TryFrom<String> for PhoneId {
    type Error = InvalidPhoneId;

    fn try_from(text: String) -> Result<Self, InvalidPhoneId> {
        let mut bytes = [0; 32];
        let read = hex::decode_to_slice(&text, &mut bytes).is_ok();
        let phone = Self(bytes);
        (read && phone.to_string() == text).then_some(phone).ok_or(InvalidPhoneId)
    }
}

/// A message that the relay sends to a computer, a device or a phone.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FromRelay {
    Challenge(Challenge),
    /// Each valid vouch for the computer: the phone, and when it ends.
    Vouches(Vec<(PhoneId, SystemTime)>),
    AgreementAsked(PhoneId, Challenge),
    AgreementEnded(PhoneId),
    AgreementNotEnded(PhoneId),
    Opened(u32),
    Ended(u32, Closed),
    Data(u32, Bytes),
    Grant(u32, u32),
    /// The phone's key is enrolled.
    Enrolled,
    /// The phone's vouch ends then.
    Vouched(SystemTime),
    Refused(Closed),
}

/// Why the relay ended something, and the time from which it accepts again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Closed {
    /// None when a connection ended without a word of the relay.
    pub(super) reason: Option<Reason>,
    pub(super) until: Option<SystemTime>,
}

impl Closed {
    pub(super) const UNSAID: Self = Self { reason: None, until: None };
}

/// The relay's reasons, by the codes of its protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reason {
    Finished,
    BrokenMessage,
    WrongProof,
    TimeUp,
    Replaced,
    Blocked,
    RelayFailed,
    TooManyConnections,
    NotHere,
    TooManyDevices,
    DayLimit,
    LastVouchEnded,
    DeviceLost,
    TooManyEnrollments,
    PlatformOff,
    ListsOld,
    WrongAttestation,
    AnotherApp,
    DevelopmentBuild,
    UnlockedPhone,
    PhoneRevoked,
    NotEnrolled,
    WrongSignature,
    TooManyRequests,
    FiveComputers,
    TenComputers,
    ComputerAway,
    ComputerDisagreed,
    ComputerSilent,
    VouchExpired,
    VouchEnded,
    NoVouch,
}

impl Reason {
    /// The reason with the number `code`. One that this version doesn't know
    /// is none.
    pub(super) fn of_code(code: u16) -> Option<Self> {
        Some(match code {
            1000 => Self::Finished,
            4000 => Self::BrokenMessage,
            4001 => Self::WrongProof,
            4002 => Self::TimeUp,
            4003 => Self::Replaced,
            4004 => Self::Blocked,
            4005 => Self::RelayFailed,
            4006 => Self::TooManyConnections,
            4010 => Self::NotHere,
            4011 => Self::TooManyDevices,
            4012 => Self::DayLimit,
            4013 => Self::LastVouchEnded,
            4014 => Self::DeviceLost,
            4020 => Self::TooManyEnrollments,
            4021 => Self::PlatformOff,
            4022 => Self::ListsOld,
            4023 => Self::WrongAttestation,
            4024 => Self::AnotherApp,
            4025 => Self::DevelopmentBuild,
            4026 => Self::UnlockedPhone,
            4027 => Self::PhoneRevoked,
            4030 => Self::NotEnrolled,
            4031 => Self::WrongSignature,
            4032 => Self::TooManyRequests,
            4033 => Self::FiveComputers,
            4034 => Self::TenComputers,
            4035 => Self::ComputerAway,
            4036 => Self::ComputerDisagreed,
            4037 => Self::ComputerSilent,
            4038 => Self::VouchExpired,
            4039 => Self::VouchEnded,
            4040 => Self::NoVouch,
            _ => return None,
        })
    }
}

/// A message that no side of this protocol sends here.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the relay sent a message that is none of its protocol")]
pub(super) struct NoMessage;

/// The maker of a phone's system, whose attestation the relay checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhonePlatform {
    /// An iPhone, with App Attest.
    Apple,
    /// An Android phone, with a hardware key's chain of certificates.
    Android,
}

/// What an enrolled phone asks the relay of one computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PhoneAsks {
    /// Vouch for it, which the computer has to agree to.
    Vouch,
    /// Move the end of a valid vouch.
    Renew,
    /// Say when the vouch ends.
    Read,
}

impl PhoneAsks {
    /// The request without its signature, which the phone signs.
    pub(super) fn of(self, computer: &ComputerKey) -> [u8; 33] {
        let mut request = [0; 33];
        request[0] = match self {
            Self::Vouch => 49,
            Self::Renew => 50,
            Self::Read => 51,
        };
        request[1..].copy_from_slice(computer.as_bytes());
        request
    }
}

/// A message of a computer, a device or a phone.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ToRelay {
    Proof([u8; 64]),
    Agree(PhoneId, Challenge, [u8; 64]),
    Disagree(PhoneId, Challenge),
    EndAgreement(PhoneId),
    EndStream(u32),
    Data(u32, Bytes),
    Grant(u32, u32),
    /// A phone's attestation of its key.
    Enroll(PhonePlatform, Vec<u8>),
    /// A phone's request, as it signed it, and its signature.
    Request([u8; 33], Vec<u8>),
}

/// A time as the relay writes it: seconds since 1970 in UTC, and 0 for none.
/// One past the year 9999, which a column can't hold in milliseconds or a
/// clock can't name, is none either.
pub(super) fn time(seconds: u64) -> Option<SystemTime> {
    let named = (1..=LAST_SECOND).contains(&seconds);
    named.then(|| UNIX_EPOCH + Duration::from_secs(seconds))
}

/// The last second of the year 9999.
const LAST_SECOND: u64 = 253_402_300_799;

/// Reads a message's fields, one after the other.
struct Fields(Bytes);

impl Fields {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], NoMessage> {
        let field = self.0.get(..N).and_then(|field| field.try_into().ok()).ok_or(NoMessage)?;
        self.0.advance(N);
        Ok(field)
    }

    fn u16(&mut self) -> Result<u16, NoMessage> {
        self.take().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Result<u32, NoMessage> {
        self.take().map(u32::from_be_bytes)
    }

    fn time(&mut self) -> Result<Option<SystemTime>, NoMessage> {
        self.take().map(u64::from_be_bytes).map(time)
    }

    fn closed(&mut self) -> Result<Closed, NoMessage> {
        let reason = Reason::of_code(self.u16()?);
        Ok(Closed { reason, until: self.time()? })
    }

    fn phone(&mut self) -> Result<PhoneId, NoMessage> {
        self.take().map(PhoneId)
    }
}

impl FromRelay {
    pub(super) fn read(message: Bytes) -> Result<Self, NoMessage> {
        let mut fields = Fields(message);
        let [kind] = fields.take()?;
        let read = match kind {
            1 => Self::Challenge(fields.take()?),
            2 => {
                let mut vouches = Vec::new();
                while !fields.0.is_empty() {
                    let phone = fields.phone()?;
                    vouches.push((phone, fields.time()?.ok_or(NoMessage)?));
                }
                Self::Vouches(vouches)
            }
            3 => Self::AgreementAsked(fields.phone()?, fields.take()?),
            4 => Self::AgreementEnded(fields.phone()?),
            10 => Self::AgreementNotEnded(fields.phone()?),
            5 => Self::Opened(fields.u32()?),
            6 => Self::Ended(fields.u32()?, fields.closed()?),
            7 => Self::Refused(fields.closed()?),
            8 => Self::Enrolled,
            9 => Self::Vouched(fields.time()?.ok_or(NoMessage)?),
            16 => {
                let stream = fields.u32()?;
                let bytes = std::mem::take(&mut fields.0);
                if bytes.is_empty() || bytes.len() > MOST_DATA {
                    return Err(NoMessage);
                }
                Self::Data(stream, bytes)
            }
            17 => Self::Grant(fields.u32()?, fields.u32()?),
            _ => return Err(NoMessage),
        };
        if fields.0.is_empty() {
            Ok(read)
        } else {
            Err(NoMessage)
        }
    }
}

impl ToRelay {
    pub(super) fn write(&self) -> Bytes {
        let mut message = BytesMut::new();
        match self {
            Self::Proof(signature) => {
                message.put_u8(32);
                message.put_slice(signature);
            }
            Self::Agree(phone, challenge, signature) => {
                message.put_u8(33);
                message.put_slice(&phone.0);
                message.put_slice(challenge);
                message.put_slice(signature);
            }
            Self::EndAgreement(phone) => {
                message.put_u8(35);
                message.put_slice(&phone.0);
            }
            Self::Enroll(platform, attestation) => {
                message.reserve(2 + attestation.len());
                message.put_u8(48);
                message.put_u8(match platform {
                    PhonePlatform::Apple => 1,
                    PhonePlatform::Android => 2,
                });
                message.put_slice(attestation);
            }
            Self::Request(request, signature) => {
                message.reserve(request.len() + signature.len());
                message.put_slice(request);
                message.put_slice(signature);
            }
            Self::Disagree(phone, challenge) => {
                message.put_u8(34);
                message.put_slice(&phone.0);
                message.put_slice(challenge);
            }
            Self::EndStream(stream) => {
                message.put_u8(36);
                message.put_u32(*stream);
            }
            Self::Data(stream, bytes) => {
                message.reserve(STREAM_HEAD + bytes.len());
                message.put_u8(16);
                message.put_u32(*stream);
                message.put_slice(bytes);
            }
            Self::Grant(stream, count) => {
                message.put_u8(17);
                message.put_u32(*stream);
                message.put_u32(*count);
            }
        }
        message.freeze()
    }
}

#[cfg(test)]
#[path = "messages_tests.rs"]
mod tests;
