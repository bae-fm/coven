//! Joining with an invite: the fixed request, provider access and the wait for
//! approval, which ends once the join finds its admission and publishes the
//! store, which loads after (§13.2).

use super::*;
use coven_crypto::{CodeStatement, ConfirmationNumber};
use coven_foundation::files::StoreDir;
use coven_foundation::locks::lock_unpoisoned;
use coven_sync::{ApprovalWaits, HeldIntervals, JoinOutcome, JoinPoll, JoiningIdentity, Parks};

/// Accept provider access, retain one signed request across restarts, and wait
/// for approval. Returns the open store, or None when the join ends without
/// it: the request is declined, the invite is cancelled or expires, the
/// join's access to the shared location is gone before it finds its
/// admission, or an approval of this device was followed by one that gave its
/// member another pair and storage no longer carries a key copy for this
/// device's (§13.2).
/// `name` is the name the new person typed when the invite admits a new
/// person, and `None` when it admits a member's new keys, as the invite's
/// `InviteInfo::admits` says; the other fails with `CodeError::WrongJoiner`
/// before anything changes. `circle_name` names the circle the request makes
/// for the person, which the admission creates with them as its only member
/// (§13.2). Dropping the future before the join finds its
/// admission preserves the unfinished join for a subsequent call with the
/// same invite, device name, name and circle name, or `resume_join`. On Dropbox and
/// OneDrive the builder's sign-in is kept on the device beside the saved code
/// until the join ends, and a later call without one uses it (§13.2).
/// `control` cancels the join or asks for a check for approval at once.
/// Cancelling before the request may have been sent removes the unpublished
/// installation; after, the call ends with `BootstrapError::JoinRequestSent`
/// and keeps it, as dropping does. Once the join finds its admission it
/// publishes the store, a cancel notwithstanding, then loads it, reporting
/// `Loading`; a failure while it loads returns `BootstrapError::Published`
/// with the open handle (§13.2). A store whose unfinished installation
/// holds a restore's record is refused with `StoreLockError::BootstrapPending`
/// before anything changes (§13.4).
pub async fn join_with_invite(
    builder: CovenBuilder,
    code: &str,
    name: Option<String>,
    circle_name: &str,
    device_name: &str,
    on_status: impl Fn(BootstrapStatus),
    control: &JoinControl,
) -> Result<Option<CovenHandle>, BootstrapError> {
    // Whether a cancel may still remove the join is known only once its
    // saved request is read, so the call checks after preparing it.
    let cancel = control.cancel.subscribe();
    Box::pin(bootstrap_device(
        builder,
        BootstrapRequest::Join {
            code: coven_sync::read_invite_code(code)?,
            terms: RequestTerms::Given {
                device_name: device_name.into(),
                name,
                circle_name: circle_name.into(),
            },
            held: control.often.subscribe(),
            parks: control.parks.clone(),
        },
        on_status,
        &cancel,
    ))
    .await
}

/// The joins under way on this device, ordered by store id: each unfinished
/// first installation with a saved invite code, as `decode_invite_info` reads
/// it (`CovenBuilder::unfinished_joins`).
pub(crate) async fn unfinished_joins(
    builder: &CovenBuilder,
) -> Result<Vec<InviteInfo>, BootstrapError> {
    let keychain = builder.keychain()?;
    let mut joins = Vec::new();
    for store in builder.directories.unfinished_first_installations().await? {
        // An unfinished restore saves no code; an installation that keeps
        // nothing is reclaimed.
        let entries = StoreKeychain::new(keychain.clone(), store);
        let Kept::Join(text) = kept(builder, &entries, store).await? else {
            continue;
        };
        let info = coven_sync::decode_invite_info(text.as_str())?;
        CodeError::require_store(store, info.metadata.store_id)?;
        joins.push(info);
    }
    Ok(joins)
}

/// Continue an unfinished join from its saved code and the device name and
/// person its saved request carries (`CovenBuilder::resume_join`).
pub(crate) async fn resume_join(
    builder: CovenBuilder,
    store: StoreId,
    on_status: impl Fn(BootstrapStatus),
    control: &JoinControl,
) -> Result<Option<CovenHandle>, BootstrapError> {
    let code = saved_invite_code(&StoreKeychain::new(builder.keychain()?, store), store)?
        .ok_or(BootstrapError::NoUnfinishedJoin(store))?;
    let cancel = control.cancel.subscribe();
    Box::pin(bootstrap_device(
        builder,
        BootstrapRequest::Join {
            code,
            terms: RequestTerms::Saved,
            held: control.often.subscribe(),
            parks: control.parks.clone(),
        },
        on_status,
        &cancel,
    ))
    .await
}

/// The invite code a join under way saved for `store`.
fn saved_invite_code(
    keychain: &StoreKeychain,
    store: StoreId,
) -> Result<Option<InviteCode>, BootstrapError> {
    let Some(text) = keychain.invite_code()? else {
        return Ok(None);
    };
    let code = coven_sync::read_invite_code(text.as_str())?;
    CodeError::require_store(store, code.store)?;
    Ok(Some(code))
}

/// A prepared join request with the provider access its invite grants.
pub(super) struct InviteJoin {
    identity: JoiningIdentity,
    invitation: coven_storage::StorageInvitation,
    /// What the code says to a computer that keeps the store.
    statement: Option<CodeStatement>,
    /// The intervals the app asks the join to check at.
    held: HeldIntervals,
    parks: Parks,
}

/// Restore or fix the request, then obtain credentials for the invite's
/// location: S3 invites carry them, Dropbox and OneDrive use the sign-in the
/// join keeps on the device beside its code, CloudKit the Apple account, and a
/// computer that keeps the store this call's access pair.
pub(super) async fn prepare_request(
    builder: &mut CovenBuilder,
    directory: &StoreDir,
    code: &InviteCode,
    terms: &RequestTerms,
    held: HeldIntervals,
    parks: Parks,
) -> Result<(InviteJoin, ConnectionCredentials, SignInCustody), BootstrapError> {
    let identity = match terms {
        RequestTerms::Given { device_name, name, circle_name } => {
            let device = directory.settings().map_err(CovenError::from)?.device_id;
            // The request names the version this app's newest breaking
            // migration reaches, as a store's first run of them would; the
            // circle starts at it or at the store's, whichever is later
            // (§15.5).
            let migrations = builder
                .migrations
                .as_deref()
                .ok_or(CovenError::MissingConfiguration { field: "migrations" })?;
            let circle = coven_sync::CircleTerms {
                name: circle_name.clone(),
                breaking_version: coven_database::newest_breaking_version(migrations),
            };
            JoiningIdentity::prepare(
                directory,
                code,
                device,
                device_name,
                name.clone(),
                &circle,
                builder.ids.as_ref(),
            )?
        }
        RequestTerms::Saved => JoiningIdentity::resume(directory, code)?,
    };
    // Kept from before the request can be sent until the join ends, so a
    // join that may have sent its request is always listed and resumable
    // (§13.2). Its request is saved first: a listed join can be read.
    StoreKeychain::new(builder.keychain()?, code.store)
        .set_invite_code(&SecretText::new(code.to_text().map_err(SyncError::from)?.to_string()))?;
    let mut statement = None;
    let (invitation, credentials, custody) = match InviteStorage::decode(code.storage.as_bytes())
        .map_err(SyncError::from)?
    {
        InviteStorage::S3 { invitation, credentials } => {
            (invitation, StorageCredentials::S3(credentials), SignInCustody::None)
        }
        InviteStorage::Kept { invitation, maker, signature } => {
            let credentials = kept_access(builder, code.store, invitation.location())?;
            statement = Some(CodeStatement::from_code(
                maker,
                code.inviting_writer,
                code.invite,
                code.expires_at,
                signature,
            ));
            (invitation, credentials, SignInCustody::None)
        }
        InviteStorage::Account(invitation) => match invitation.location().provider() {
            CloudProvider::CloudKit => {
                (invitation, StorageCredentials::CloudKit, SignInCustody::None)
            }
            // The sign-in is kept only once the code is: a kept sign-in
            // always belongs to a listed join.
            CloudProvider::Dropbox | CloudProvider::OneDrive => {
                let (custody, tokens) =
                    join_sign_in(builder, code.store, invitation.location(), invitation.account())
                        .await?;
                (invitation, StorageCredentials::OAuth(tokens), custody)
            }
            CloudProvider::S3 | CloudProvider::OwnComputer | CloudProvider::StorageService => {
                unreachable!("decoding gives an account's invitation on other providers alone")
            }
        },
    };
    // An earlier call can have heard a later address list than the code has.
    let location = coven_sync::with_heard_addresses(directory, invitation.location().clone())
        .map_err(SyncError::from)?;
    let data = ConnectionCredentials { location, credentials };
    // Validation refuses a sign-in without the location's access.
    data.validate().map_err(SyncError::from)?;
    Ok((InviteJoin { identity, invitation, statement, held, parks }, data, custody))
}

impl InviteJoin {
    pub(super) fn identity(&self) -> coven_crypto::MemberIdentity {
        self.identity.identity()
    }

    /// The statement by which a computer or a storage service that keeps the
    /// store lets the join place its request (§13.2).
    pub(super) fn statement(&self) -> Option<CodeStatement> {
        self.statement.clone()
    }

    /// The name the device gave itself in its request.
    pub(super) fn device_name(&self) -> &str {
        self.identity.device_name()
    }

    /// Whether the request may have been sent, here or before a restart.
    pub(super) fn sent(&self) -> bool {
        self.identity.attempted()
    }

    /// Whether the invite's share may have been accepted for this account
    /// while the request is unsent, here or before a restart: a cancel takes
    /// the acceptance back first (§13.2).
    pub(super) fn accepted(&self) -> bool {
        self.identity.accepted()
    }

    /// Take back the provider acceptance, for a join cancelled before its
    /// request was sent (§13.2).
    pub(super) async fn leave(&self, sync: &SequenceSync) -> Result<(), BootstrapError> {
        Ok(sync.invites().leave_join(&self.invitation).await?)
    }

    /// Accept provider access, recording first that it accepts. Returns
    /// false when the invite has ended before the request was sent: it takes
    /// no first request (§13.2).
    pub(super) async fn accept(
        &mut self,
        sync: &SequenceSync,
        status: &impl Fn(BootstrapStatus),
    ) -> Result<bool, BootstrapError> {
        if !self.identity.attempted() && !sync.invites().join_open(&self.identity) {
            return Ok(false);
        }
        status(BootstrapStatus::Connecting);
        self.identity.record_acceptance()?;
        match sync.invites().accept_join(&self.invitation).await {
            Ok(()) => Ok(true),
            // A refusal for the invited account's own access: the invite
            // ended (§13.2). Dropbox's and OneDrive's sign-in was shown to be
            // that account's; iCloud's acceptance counts once it succeeded,
            // which a join that sent its request has seen.
            Err(SyncError::Storage(error))
                if (self.invitation.account().is_some() || self.identity.attempted())
                    && error.failure().share_refused() =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Send the request once, once the share is accepted, and wait for its
    /// outcome. Returns true once the join finds its admission, its copies'
    /// keys in the sync's custody, and false when the request was declined
    /// or expired. The connection refreshes its sign-in on rejection however
    /// long the wait lasts (§20.2).
    pub(super) async fn admit(
        &mut self,
        sync: &SequenceSync,
        approval: &ApprovalWaits,
        database: &StoreDatabase,
        status: &impl Fn(BootstrapStatus),
    ) -> Result<bool, BootstrapError> {
        let sent_before = self.identity.attempted() && !self.identity.opened();
        if !self.identity.attempted() {
            self.identity.record_attempt()?;
            match sync.invites().submit_join(&self.identity).await {
                Ok(true) => (),
                // The invite ended first; its marker holds the path.
                Ok(false) => return Ok(false),
                Err(error) => {
                    // Only a request that may be stored makes its absence final.
                    if matches!(&error, SyncError::Storage(error) if error.refused()) {
                        self.identity.record_refusal()?;
                    }
                    return Err(error.into());
                }
            }
        }
        // A send an earlier call recorded may not have reached storage.
        if sent_before && !sync.invites().resend_join(&self.identity).await? {
            return Ok(false);
        }
        let confirmation = self.identity.confirmation();
        // Each status is shown once, when it changes.
        let shown = std::sync::Mutex::new(None);
        let show = |next: BootstrapStatus| {
            let mut shown = lock_unpoisoned(&shown);
            if shown.as_ref() != Some(&next) {
                status(next.clone());
                *shown = Some(next);
            }
        };
        // The conditions the last check found unmet, shown instead of the wait.
        let mut pending = Vec::new();
        let _running = self.parks.running();
        let mut poll = JoinPoll::new(approval.clone(), self.held.clone(), self.parks.clone());
        // Once its copies open, in its admission, in this call or an earlier
        // one, its status stays at loading, never going back to waiting
        // (E10). Polls back off 1, 2, 4, … 300 seconds apart; the persisted
        // delay survives reopening and a provider cooldown holds them (§6.7).
        loop {
            if !self.identity.opened() {
                show(waiting(confirmation, &pending));
            }
            poll.due().await?;
            match loading(sync, sync.invites().join_outcome(&mut self.identity), status).await? {
                JoinOutcome::Admitted => {
                    approval.settled().await?;
                    return Ok(true);
                }
                JoinOutcome::Declined => {
                    approval.settled().await?;
                    return Ok(false);
                }
                JoinOutcome::Waiting => {
                    pending = database.pending::<coven_sync::PendingRecord>().await?;
                    approval.waiting().await?
                }
            }
        }
    }
}

/// What a waiting join shows: the unmet conditions its last check found, or
/// its wait for approval.
fn waiting(
    confirmation: ConfirmationNumber,
    pending: &[coven_sync::PendingRecord],
) -> BootstrapStatus {
    if pending.is_empty() {
        BootstrapStatus::WaitingForApproval { confirmation }
    } else {
        BootstrapStatus::Pending(pending.to_vec())
    }
}
