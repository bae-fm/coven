//! One of this device's open invites, as `coven_invites` lists it (§13.2).

use super::{InviteState, InviteWork};
use coven_crypto::SecretText;
use coven_database::{DbError, OperationId};
use coven_format::admin::MemberRole;
use coven_foundation::id_source::{InviteId, MemberId};
#[cfg(any(test, feature = "test-utils"))]
use coven_sync_base::JoinRequest;
use coven_sync_base::{InviteStage, SyncError};
use std::time::SystemTime;

/// Whom an invite admits, and what its approval gives them (§13.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invitee {
    /// A new person, whom the approval adds to the store.
    NewPerson {
        /// The role that the admin picked for them.
        role: MemberRole,
    },
    /// An existing member's new keys. The invite gives no role: the member
    /// keeps the one they have.
    MemberKeys,
}

/// One of this device's open invites (§13.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invite {
    /// The one-time request path's identity.
    pub id: InviteId,
    /// The invite's operation, which names its pending record in
    /// `coven_pending` while its check or its grant waits or is refused.
    pub operation: coven_database::OperationId,
    /// The stable member id the invite fixed.
    pub member: MemberId,
    /// Whether the invite admits a new person, and with which role, or a
    /// member's new keys.
    pub admits: Invitee,
    /// The access the invite grants: the account shared with, or the id of
    /// the S3 key it carries, never its secret (§14.3).
    pub access: coven_format::MemberAccess,
    /// When the app's write made the invite, on the inviting device's clock.
    pub made_at: SystemTime,
    /// The invite's lifetime after `made_at`, on the same clock.
    pub expires_at: SystemTime,
    /// Where the invite is: granting its access, waiting for its request or
    /// the app's decision, or approving its request.
    pub stage: InviteStage,
}

impl Invite {
    /// The statement that lists `coven_invites`, in the order the invites were
    /// made: the `invite` and `operation` columns [`Self::from_columns`]
    /// decodes. An app composes it into its own reads.
    pub const LIST: &'static str = "SELECT invite,operation FROM coven_invites ORDER BY operation";

    /// Decode one invite from the `invite` and `operation` columns of a
    /// `coven_invites` row. `Invite::list` decodes its rows with this.
    pub fn from_columns(invite: &[u8], operation: OperationId) -> Result<Self, SyncError> {
        let work: InviteWork = serde_json::from_slice(invite)?;
        let shown = |code: &SecretText| code.as_str().to_owned();
        let stage = match &work.state {
            InviteState::Requested | InviteState::Sharing { .. } | InviteState::Grant => {
                coven_sync_base::InviteStage::Granting
            }
            InviteState::Waiting { code, request } => coven_sync_base::InviteStage::Waiting {
                code: shown(code),
                request: request.as_deref().map(|bytes| work.present_request(bytes)).transpose()?,
            },
            InviteState::Approving { code, request, binding } => {
                coven_sync_base::InviteStage::Approving {
                    code: shown(code),
                    request: work.present_request(request)?,
                    binding: *binding,
                }
            }
            InviteState::Settled { .. } => {
                return Err(coven_database::DbError::Invariant {
                    what: "coven_invites lists invites that haven't ended",
                }
                .into())
            }
        };
        Ok(work.shown(operation, stage))
    }

    /// Read `coven_invites` in a one-shot read: `handle.read(Invite::list)`.
    /// This device's invites that haven't ended, in the order they were
    /// made (§13.2).
    pub fn list(sql: coven_database::SqlReadContext<'_>) -> Result<Vec<Self>, DbError> {
        Ok(sql.query(Self::LIST, [], Self::listed)?)
    }

    /// `coven_invites` as a live query follows it:
    /// `handle.subscribe(Invite::live())`, which `list` reads once.
    pub fn live() -> coven_database::CovenRead<Self, Vec<Self>> {
        coven_database::CovenRead::new(Self::LIST, coven_database::unbound, Self::listed)
    }

    /// The invite a row of `LIST` holds.
    fn listed(row: &coven_database::Row<'_>) -> coven_database::SqliteResult<Self> {
        let data: Vec<u8> = row.get(0)?;
        Self::from_columns(&data, OperationId(row.get(1)?)).map_err(|error| {
            coven_database::SqliteError::FromSqlConversionFailure(
                0,
                coven_database::types::Type::Blob,
                Box::new(error),
            )
        })
    }

    /// The code the invite shows.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn shown_code(&self) -> &str {
        match &self.stage {
            coven_sync_base::InviteStage::Granting => {
                panic!("the invite shows no code before its grant")
            }
            coven_sync_base::InviteStage::Waiting { code, .. }
            | coven_sync_base::InviteStage::Approving { code, .. } => code,
        }
    }

    /// The checked request, waiting for the app or being approved.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn shown_request(&self) -> Option<&JoinRequest> {
        match &self.stage {
            coven_sync_base::InviteStage::Granting => None,
            coven_sync_base::InviteStage::Waiting { request, .. } => request.as_ref(),
            coven_sync_base::InviteStage::Approving { request, .. } => Some(request),
        }
    }

    /// Follow `coven_invites` with a live query, as an app does.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn follow(
        database: &coven_database::StoreDatabase,
    ) -> coven_database::test_utils::Followed<Vec<Self>, DbError> {
        coven_database::test_utils::Followed::new(database.subscribe(Self::live()))
    }
}

#[cfg(test)]
#[path = "sequence_invite_listing_tests.rs"]
mod tests;
