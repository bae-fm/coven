//! The app's decisions about an invite as steps of its write (§4, §13.2):
//! each reads the invite in the write's transaction and decides it there,
//! with or without storage; a pass does the storage work after. The store's
//! `OperationSteps` run them and wake that pass.

use super::*;

/// Whom an invite admits.
enum Admits {
    /// A new person, with this role.
    Person(MemberRole),
    /// This member's new keys, after they lost every device.
    MemberKeys(MemberId),
}

/// What the app asks an invite for: whom it admits, how they reach storage,
/// and how long it stays open (§13.2).
pub struct NewInvite {
    admits: Admits,
    access: InviteAccess,
    lifetime: InviteLifetime,
    inviter: String,
}

impl NewInvite {
    /// An invite for a new person, added with `role`. `access` is the
    /// provider account to share with or the S3 key made for them; the invite
    /// expires `lifetime` after it is made; `inviter` is the inviting admin's
    /// name, a format `name`, which the invite carries for the joining
    /// person's screens (§13.2).
    pub fn person(
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Self {
        Self { admits: Admits::Person(role), access, lifetime, inviter }
    }

    /// An invite for `member`'s new keys: the member lost every device, and
    /// approval binds the requester's new keys to their id, keeping its
    /// role, circles and devices. The other fields are those of `person`.
    pub fn member_keys(
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Self {
        Self { admits: Admits::MemberKeys(member), access, lifetime, inviter }
    }
}

/// Make an invite, as a step of a write (§13.2), and return its id, the
/// member id it fixes and its operation. The write checks the invite against
/// the slots this device has applied, then journals it, with or without
/// storage; the invite is listed in `coven_invites` from its commit, without
/// a code. Once the write commits, a pass is asked for, which checks the
/// invite again against the history it catches up with, grants its storage
/// access and fixes its code. A check that fails there, or a failed grant,
/// is the invite's pending record in `coven_pending`, under its operation;
/// the app cancels the invite to end it. The invite expires after its
/// lifetime by this device's clock, from `now`.
///
/// Made by a device that isn't a registered admin, the step fails with
/// `Rejected(NotAllowed)`; for a replacement of a member who isn't active,
/// with `Rejected(TargetGone)`, and of this device's own member, with
/// `Rejected(NotAllowed)`. Access that doesn't fit `location` fails with its
/// storage failure.
pub(crate) fn make_invite(
    sql: &SqlContext<'_, '_>,
    device: DeviceId,
    held: &MemberIdentity,
    ids: &dyn IdSource,
    now: SystemTime,
    location: &coven_storage::StorageConfig,
    custody: &coven_sync_keys::DeviceCredentials,
    invite: NewInvite,
) -> Result<(InviteId, MemberId, OperationId), SyncError> {
    let NewInvite { admits, access, lifetime, inviter } = invite;
    coven_format::value::name(&inviter)?;
    if matches!(
        location,
        coven_storage::StorageConfig::Dropbox {
            location: coven_storage::DropboxLocation::AppFolder,
            ..
        }
    ) {
        return Err(StorageFailure::DropboxAppFolderNotShareable.into());
    }
    location.check_reachable()?;
    let grant = invite_grant(access, location, custody)?;
    let secret = InviteSecret::generate()?;
    let secret = SecretText::new(serde_json::to_string(secret.to_secret_bytes().as_bytes())?);
    let expires_at = now.checked_add(lifetime.duration()).ok_or(
        StorageFailure::InvalidConfiguration
            .with_source("the clock cannot represent the invite's expiry"),
    )?;
    let id = InviteId(ids.new_id());
    let started_by = match admits {
        Admits::Person(_) => "create_invite",
        Admits::MemberKeys(_) => "add_device_for",
    };
    let made = sql.journal_step(|journal| {
        let applied = journal.store_state()?;
        let me = coven_sync_operations::registered(&applied, device, held)?;
        if !applied.active_admin(&me) {
            return Err(SyncError::Rejected(OperationRejection::NotAllowed));
        }
        let (member, binding) = match admits {
            Admits::Person(role) => (MemberId(ids.new_id()), InviteBinding::Add { role }),
            Admits::MemberKeys(target) => {
                let Some(existing) = applied.active_member(&target) else {
                    return Err(SyncError::Rejected(OperationRejection::TargetGone(
                        coven_sync_base::EntryTarget::Member(target),
                    )));
                };
                // Replacing this installation's own pair stops the device that
                // must finish the invite; members replace their own keys directly.
                if target == me {
                    return Err(SyncError::Rejected(OperationRejection::NotAllowed));
                }
                if let InviteGrant::Account { email } = &grant {
                    let account = MemberAccess::ProviderAccount(email.clone());
                    if !existing.access.as_ref().is_some_and(|held| held.same_credential(&account))
                    {
                        return Err(StorageFailure::InvalidConfiguration
                            .with_source(
                                "a replacement invite shares the member's recorded account",
                            )
                            .into());
                    }
                }
                (target, InviteBinding::Replace { expected: existing.keys })
            }
        };
        let work = InviteWork {
            id,
            device,
            member,
            inviter,
            binding,
            access: grant,
            secret,
            made_at: now,
            expires_at,
            state: InviteState::Requested,
        };
        let operation = journal.start_operation(&NewOperation {
            kind: operation_kind::INVITE.into(),
            data: serde_json::to_vec(&work)?,
            started_by: started_by.into(),
            pauses_writes: false,
        })?;
        Ok((id, member, operation))
    })?;
    Ok(made)
}

/// The storage access an invite grants, as the location allows it: a
/// provider account to share with, on S3 a key the person made for the
/// invitee or the one this device connects with, read from `custody`, or the
/// computer or the storage service that keeps the store.
fn invite_grant(
    access: InviteAccess,
    location: &coven_storage::StorageConfig,
    custody: &coven_sync_keys::DeviceCredentials,
) -> Result<InviteGrant, SyncError> {
    let provider = location.provider();
    let kept = match location {
        coven_storage::StorageConfig::OwnComputer { key, .. } => {
            Some(InviteGrant::KeepingComputer { key: *key })
        }
        coven_storage::StorageConfig::StorageService { .. } => Some(InviteGrant::StorageService),
        _ => None,
    };
    if let Some(grant) = kept {
        return match access {
            InviteAccess::Keeper => Ok(grant),
            InviteAccess::ProviderAccount { .. }
            | InviteAccess::S3AccessKey { .. }
            | InviteAccess::HeldS3AccessKey => Err(StorageFailure::InvalidConfiguration
                .with_source("the store's keeper shares it with no account and no key")
                .into()),
        };
    }
    match access {
        InviteAccess::Keeper => Err(StorageFailure::InvalidConfiguration
            .with_source("no computer or storage service keeps the store")
            .into()),
        InviteAccess::ProviderAccount { email } => {
            let email = MemberAccess::normalized_account(&email);
            if email.is_empty() {
                return Err(StorageFailure::InvalidConfiguration
                    .with_source("invite account is empty")
                    .into());
            }
            if provider == CloudProvider::S3 {
                return Err(StorageFailure::InvalidConfiguration
                    .with_source("an S3 invitation needs its own access key")
                    .into());
            }
            Ok(InviteGrant::Account { email })
        }
        InviteAccess::S3AccessKey { .. } | InviteAccess::HeldS3AccessKey
            if provider != CloudProvider::S3 =>
        {
            Err(StorageFailure::InvalidConfiguration
                .with_source("an access-key invitation requires S3")
                .into())
        }
        InviteAccess::S3AccessKey { access_key_id, secret_access_key } => {
            let credentials = S3Credentials { access_key_id, secret_access_key };
            credentials.validate()?;
            Ok(InviteGrant::S3Key(credentials))
        }
        InviteAccess::HeldS3AccessKey => match custody.connection()? {
            Some(coven_storage::ConnectionCredentials {
                credentials: coven_storage::StorageCredentials::S3(key),
                ..
            }) => Ok(InviteGrant::S3Key(key)),
            Some(_) | None => Err(StorageFailure::InvalidConfiguration
                .with_source("this device holds no S3 key to give")
                .into()),
        },
    }
}

/// Approve exactly this checked request, as a step of a write (§13.2), and
/// return the operation that binds its pair: the write journals it, and the
/// invite's approval begins, with or without storage. Once the write commits, a
/// pass is asked for, which catches up and claims one admission: the entry
/// admitting the member with the request's pair, or rebinding their pair, and
/// registering the request's device, carrying copies of every store key and
/// the held circle keys for that pair; once begun, approval finishes. The
/// operation's outcome is listed in `coven_operations`: a rejection ends the
/// invite as a decline does. The step doesn't check the approval against the
/// applied state, so the app is never refused an approval it was shown as
/// waiting: one the history refuses, as when this admin was demoted, is refused
/// by the pass, as its binding's outcome. A request the invite no longer shows,
/// and an invite whose lifetime ended by `now`, fail the step with
/// `InvitationChanged`.
pub(crate) fn approve_request(
    sql: &SqlContext<'_, '_>,
    now: SystemTime,
    request: &JoinRequest,
) -> Result<(OperationId, OperationId), SyncError> {
    sql.journal_step(|journal| {
        let (record, mut work) = invite_record(journal, request.invite)?;
        if work.expired(now) {
            return Err(SyncError::InvitationChanged);
        }
        let InviteState::Waiting { code, request: Some(stored) } = &work.state else {
            return Err(SyncError::InvitationChanged);
        };
        let (code, stored) = (code.clone(), stored.clone());
        if work.present_request(&stored)? != *request {
            return Err(SyncError::InvitationChanged);
        }
        let admission = work.binding_admission(&stored)?;
        let binding =
            SequenceOperation::admission(admission).start(journal, operation_kind::INVITE)?;
        work.state = InviteState::Approving { code, request: stored, binding };
        journal.advance_operation(&work.update(&record)?)?;
        Ok((record.id, binding))
    })
}

/// End the invite in the write, for a decline of `request` or a cancel.
/// Reading the invite and ending it share the write's transaction, so no
/// expiry comes between. An invite whose lifetime ended is left to its
/// expiry, a write of its own that the handle makes at that time.
pub(crate) fn end_invite(
    sql: &SqlContext<'_, '_>,
    now: SystemTime,
    invite: InviteId,
    request: Option<&JoinRequest>,
) -> Result<OperationId, SyncError> {
    sql.journal_step(|journal| {
        let (record, mut work) = invite_record(journal, invite)?;
        if work.expired(now) {
            return Err(SyncError::InvitationChanged);
        }
        match (&work.state, request) {
            (InviteState::Waiting { request: Some(stored), .. }, Some(request)) => {
                if work.present_request(stored)? != *request {
                    return Err(SyncError::InvitationChanged);
                }
            }
            (
                InviteState::Requested
                | InviteState::Sharing { .. }
                | InviteState::Grant
                | InviteState::Waiting { .. },
                None,
            ) => {}
            _ => return Err(SyncError::InvitationChanged),
        }
        work.end();
        journal.advance_operation(&work.update(&record)?)?;
        Ok(record.id)
    })
}

/// The invite's journal row and its state, as the write sees them; a
/// finished or unknown invite fails with `InvitationChanged`.
fn invite_record(
    journal: &Journal<'_>,
    invite: InviteId,
) -> Result<(OperationRecord, InviteWork), SyncError> {
    for record in journal.operations(operation_kind::INVITE)? {
        let work = InviteWork::read(&record)?;
        if work.id == invite {
            return Ok((record, work));
        }
    }
    Err(SyncError::InvitationChanged)
}

#[cfg(test)]
#[path = "sequence_invite_steps_tests.rs"]
mod tests;

/// An invite a test records outside a store, as `make_invite` journals one
/// and later steps advance it (api.md E4): its id, the member it fixes, and
/// its stage.
#[cfg(any(test, feature = "test-utils"))]
pub struct RecordedInvite {
    /// The invite's id.
    pub id: InviteId,
    /// The member id the invite fixes, which its request repeats.
    pub member: MemberId,
    /// Where the invite is, with the request it holds.
    pub stage: RecordedInviteStage,
}

/// Where an invite a test records is, as `coven_invites.stage` names it.
#[cfg(any(test, feature = "test-utils"))]
pub enum RecordedInviteStage {
    /// coven checks the invite and grants its access before its code shows.
    Granting,
    /// Its code shows, and the request that arrived, if any, waits for the
    /// app.
    Waiting {
        /// Who asks, once a request arrived.
        joiner: Option<RecordedJoiner>,
    },
    /// The app approved the request, and `binding` is the operation that
    /// claims its admission.
    Approving {
        /// Who asks.
        joiner: RecordedJoiner,
        /// The operation that claims the request's admission.
        binding: OperationId,
    },
}

/// Who asks in the request of an invite a test records.
#[cfg(any(test, feature = "test-utils"))]
pub enum RecordedJoiner {
    /// A new person, with the name they typed; the invite adds a member.
    NewPerson(String),
    /// A member recovering after losing every device; the request carries
    /// no name, and the invite binds the member's new keys.
    Recovering,
}

/// The journal row of `invite`, as `make_invite` journals an invite and
/// later steps record its state: the invite made by device 1 for an
/// account, with a fixed secret, made seven days before its expiry in 2096,
/// for a new person with the member role unless its joiner recovers, and the
/// request as
/// coven-format's fixture request with `invite`'s id, member and joiner
/// (api.md E4).
#[cfg(any(test, feature = "test-utils"))]
pub fn invite_operation(invite: RecordedInvite) -> Result<NewOperation, SyncError> {
    let request = |joiner: &RecordedJoiner| -> Result<Vec<u8>, SyncError> {
        let mut request = coven_format::test_utils::join_request();
        request.invite = invite.id;
        request.member = invite.member;
        if let RecordedJoiner::NewPerson(name) = joiner {
            request.joiner = coven_format::objects::Joiner::NewPerson {
                name: name.clone(),
                circle: coven_format::objects::JoiningCircle {
                    circle: coven_format::test_utils::recovered_circle(),
                    copy: coven_format::test_utils::recovered_circle_copy(),
                },
            };
        }
        Ok(Object::JoinRequest(request).encode()?)
    };
    let binding = |joiner: Option<&RecordedJoiner>| match joiner {
        Some(RecordedJoiner::Recovering) => {
            InviteBinding::Replace { expected: coven_format::test_utils::replacement() }
        }
        Some(RecordedJoiner::NewPerson(_)) | None => {
            InviteBinding::Add { role: MemberRole::Member }
        }
    };
    let code = || SecretText::new("code".into());
    let (binding, state) = match &invite.stage {
        RecordedInviteStage::Granting => (binding(None), InviteState::Requested),
        RecordedInviteStage::Waiting { joiner } => (
            binding(joiner.as_ref()),
            InviteState::Waiting {
                code: code(),
                request: joiner.as_ref().map(request).transpose()?,
            },
        ),
        RecordedInviteStage::Approving { joiner, binding: claim } => (
            binding(Some(joiner)),
            InviteState::Approving { code: code(), request: request(joiner)?, binding: *claim },
        ),
    };
    let expires_at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_000_000_000);
    let work = InviteWork {
        id: invite.id,
        device: DeviceId(1),
        member: invite.member,
        inviter: "Ana".into(),
        binding,
        access: InviteGrant::Account { email: "invited@example.com".into() },
        secret: SecretText::new(serde_json::to_string(&[7_u8; 32])?),
        made_at: expires_at - InviteLifetime::SevenDays.duration(),
        expires_at,
        state,
    };
    Ok(NewOperation {
        kind: operation_kind::INVITE.into(),
        data: serde_json::to_vec(&work)?,
        started_by: "record_invite".into(),
        pauses_writes: false,
    })
}
