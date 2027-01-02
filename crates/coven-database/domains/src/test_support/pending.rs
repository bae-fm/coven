//! The pending records of tests: what a store keeps of conditions that wait
//! on something, as the tests' own record type writes them.

use coven_database_base::pending::PendingValue;
use coven_database_base::{BuildId, OperationId};
use serde::{Deserialize, Serialize};

/// A pending record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// What the record is about.
    pub subject: Subject,
    /// Why the record is kept.
    pub reason: Reason,
    /// The operation the record belongs to.
    pub operation: Option<OperationId>,
    /// The failure the record last saw, which is not stored.
    #[serde(skip)]
    pub cause: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Subject {
    Number(u64),
    Audience(String),
    Slot(u64),
}
impl From<u64> for Subject {
    fn from(value: u64) -> Self {
        Self::Number(value)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reason {
    Missing,
    Refused,
    Update(u32),
    WritesRefused,
    /// A move's original is missing: the record names the move and the
    /// original's path, as `PendingReason::Original` serializes it: a JSON
    /// array of the path's bytes.
    Original {
        path: Vec<u8>,
        of: i64,
    },
}
impl PendingValue for Record {
    fn provider_access(id: OperationId, _account: String, _grant: bool) -> Self {
        operation_record(id)
    }
    fn reload(audience: coven_merge::Audience) -> Self {
        Self {
            subject: Subject::Audience(audience.to_string()),
            reason: Reason::Missing,
            operation: None,
            cause: None,
        }
    }
    fn writes_refused(
        slot: coven_database_base::Slot,
        _cutoff: coven_database_base::Slot,
        _cause: coven_database_base::WriteCutoff,
    ) -> Self {
        Self {
            subject: Subject::Slot(slot.get()),
            reason: Reason::WritesRefused,
            operation: None,
            cause: None,
        }
    }
    type Subject = Subject;
    fn subject(&self) -> &Subject {
        &self.subject
    }
    fn object(
        &self,
    ) -> Option<(coven_foundation::id_source::DeviceId, coven_foundation::id_source::ObjectId)>
    {
        None
    }
    fn download_of(&self) -> Option<coven_database_base::DownloadId> {
        None
    }
    fn operation(&self) -> Option<OperationId> {
        self.operation
    }
    fn move_of(&self) -> Option<coven_database_base::MoveId> {
        match self.reason {
            Reason::Original { of, .. } => Some(coven_database_base::MoveId(of)),
            _ => None,
        }
    }
    fn pin_of(&self) -> Option<coven_foundation::id_source::FileId> {
        None
    }
    fn slot(&self) -> Option<coven_database_base::Slot> {
        match self.subject {
            Subject::Slot(number) => coven_database_base::Slot::new(number),
            _ => None,
        }
    }
    fn ends_when_covered(&self) -> bool {
        !matches!(self.reason, Reason::Refused | Reason::WritesRefused)
    }
    fn can_retry(&self, recorded: BuildId, current: BuildId, schema: u32) -> bool {
        match self.reason {
            Reason::Missing | Reason::Original { .. } => true,
            Reason::WritesRefused => false,
            Reason::Refused => recorded != current,
            Reason::Update(required) => schema >= required,
        }
    }
    fn cause(&self) -> Option<&str> {
        self.cause.as_deref()
    }
    fn with_cause(self, cause: Option<String>) -> Self {
        Self { cause, ..self }
    }
}
/// A missing-object record about a numbered subject with no operation.
pub fn missing(subject: u64) -> Record {
    Record { subject: subject.into(), reason: Reason::Missing, operation: None, cause: None }
}
/// The bytes of the path every move record names its original by.
pub const ORIGINAL_PATH: &[u8] = b"/music/Caf\xC3\xA9/01 Intro.flac";
/// A record that a move's original is missing, about a numbered subject.
pub fn moving(subject: u64, of: coven_database_base::MoveId) -> Record {
    Record {
        subject: subject.into(),
        reason: Reason::Original { path: ORIGINAL_PATH.to_vec(), of: of.0 },
        operation: None,
        cause: None,
    }
}
pub fn operation_record(id: OperationId) -> Record {
    Record {
        subject: Subject::Number(id.0.try_into().unwrap()),
        reason: Reason::Missing,
        operation: Some(id),
        cause: None,
    }
}
/// A failure an operation reported, as a provider request's grants left in
/// place are.
pub fn failed_operation_record(id: OperationId) -> Record {
    Record { reason: Reason::Refused, ..operation_record(id) }
}
pub fn record(subject: u64) -> Record {
    Record { subject: subject.into(), reason: Reason::Refused, operation: None, cause: None }
}
