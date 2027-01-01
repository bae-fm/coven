//! The relay's messages (format.md D16): one binary WebSocket message each, a
//! byte for the kind and then the fields, with the high byte of a number
//! first.

use bytes::{Buf, BufMut, Bytes, BytesMut};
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

/// What names a phone to the relay: the SHA-256 of its enrolled key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct PhoneId(pub(super) [u8; 32]);

/// A message that the relay sends to a computer or a device.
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

/// The relay's reasons that a computer or a device can hear.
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
            _ => return None,
        })
    }
}

/// A message that no side of this protocol sends here.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the relay sent a message that is none of its protocol")]
pub(super) struct NoMessage;

/// A message of a computer or a device.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ToRelay {
    Proof([u8; 64]),
    Disagree(PhoneId, Challenge),
    EndStream(u32),
    Data(u32, Bytes),
    Grant(u32, u32),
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
            6 => {
                let stream = fields.u32()?;
                let reason = Reason::of_code(fields.u16()?);
                Self::Ended(stream, Closed { reason, until: fields.time()? })
            }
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
