//! One journal owns validation, prerequisite artifacts, claims and undo.

use crate::{
    operations_facet::snapshot_capture::{Capture, SnapshotArtifact, SnapshotRequest},
    Operations,
};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_database::{
    ClaimSettlement, ClaimWork, Journal, NewOperation, OperationId, OperationRecord,
};
use coven_format::{
    admin::StoreChange,
    sealed_key::KeyCopyPrefix,
    sequence::{Purpose, SlotHeader},
};
use coven_merge::{Audience, Slot};
use coven_sync_base::operation_outcome::EntryOutcome;
use coven_sync_base::{OperationRejection, SyncError};
use coven_sync_history::OperationState;
use coven_sync_history::{next_slot, Session};
use serde::{Deserialize, Serialize};

use crate::sequence_copies::{change, route, ApprovedAdmission};
use coven_sync_history::required_copies;

/// What an operation asks the engine to do.
#[derive(Clone, Serialize, Deserialize)]
pub enum Request {
    /// An administrative change.
    Change(#[serde(with = "change")] StoreChange),
    /// An approved join request's admission, with the member's own copy.
    Admission(ApprovedAdmission),
    /// A snapshot of an audience.
    Snapshot(SnapshotRequest),
    /// The preparation of a key.
    Key(crate::operations_facet::key_preparation::KeyPreparation),
    /// One key copy this device's member owes a current member (§12.1).
    Copy(#[serde(with = "route")] KeyCopyPrefix),
}

impl Request {
    /// Whether this journaled request is the work `asked` asks for, so a
    /// call asking for it again runs this one (§11.4). An installation
    /// registers once, so every registration is the same work, whatever
    /// name it carries.
    pub fn carries(&self, asked: &Request) -> bool {
        match (self, asked) {
            (
                Self::Change(StoreChange::AddDevice { .. }),
                Self::Change(StoreChange::AddDevice { .. }),
            ) => true,
            (Self::Change(journaled), Self::Change(asked)) => journaled == asked,
            (Self::Snapshot(journaled), Self::Snapshot(asked)) => {
                journaled.audience == asked.audience && journaled.purpose == asked.purpose
            }
            _ => false,
        }
    }

    pub(crate) fn kind(&self) -> coven_sync_base::OperationKind {
        match self {
            Self::Key(target) => target.kind(),
            Self::Copy(_) => coven_sync_base::OperationKind::SendKeyCopy,
            Self::Change(change) => coven_sync_base::OperationKind::of(change),
            Self::Admission(admission) => coven_sync_base::OperationKind::of(&admission.change),
            Self::Snapshot(request) => match request.purpose {
                Purpose::Ordinary => coven_sync_base::OperationKind::WriteSnapshot,
                Purpose::Raise(_) => coven_sync_base::OperationKind::SchemaChange,
                Purpose::Reset => coven_sync_base::OperationKind::Reset,
            },
        }
    }
}

/// The step an operation has reached.
#[derive(Serialize, Deserialize)]
pub enum OperationStep {
    /// Before the first step: copies and keys are prepared.
    Preparing,
    /// Sending the key copy to a member.
    Copy(#[serde(with = "route")] KeyCopyPrefix),
    /// Claiming the slot.
    Claiming,
    /// Capturing a snapshot.
    Capturing(Capture),
    /// Uploading the snapshot body.
    Uploading(SnapshotArtifact),
    /// Announcing the uploaded snapshot.
    Announcing(SnapshotArtifact),
    /// Activating the announced snapshot.
    Activating {
        /// The captured snapshot.
        artifact: SnapshotArtifact,
        /// The announcement slot.
        #[serde(with = "coven_database::slot_json")]
        announcement: Slot,
    },
    /// The operation's slot applied.
    Applied(#[serde(with = "coven_database::slot_json")] Slot),
    /// The snapshot's announcement applied.
    SnapshotApplied {
        /// The captured snapshot.
        artifact: SnapshotArtifact,
        /// The slot that applied.
        #[serde(with = "coven_database::slot_json")]
        slot: Slot,
    },
    /// The operation needs nothing more.
    Satisfied,
}
/// How far an operation has got.
#[derive(Serialize, Deserialize)]
pub enum OperationProgress {
    /// Running at a step.
    Running(OperationStep),
    /// Undoing the step that was refused.
    Undo {
        /// The step that was refused.
        step: OperationStep,
        /// Why it was refused.
        reason: OperationRejection,
    },
}
/// An operation the engine runs: its request and its progress.
#[derive(Serialize, Deserialize)]
pub struct SequenceOperation {
    /// What the operation does.
    pub request: Request,
    /// How far it has got.
    pub progress: OperationProgress,
}
impl OperationState for SequenceOperation {}

impl SequenceOperation {
    /// The journal row that starts this operation, before its first step.
    pub fn journaled(&self, started_by: &str) -> Result<NewOperation, SyncError> {
        Ok(NewOperation {
            kind: operation_kind::SEQUENCE.into(),
            data: serde_json::to_vec(self)?,
            started_by: started_by.into(),
            pauses_writes: false,
        })
    }

    /// Journal the operation as one the app's write asked for.
    pub fn start(self, journal: &Journal<'_>, started_by: &str) -> Result<OperationId, SyncError> {
        let kind = self.request.kind().listed();
        Ok(journal.start_app_operation(&self.journaled(started_by)?, &kind)?)
    }

    /// An administrative change, before its first step.
    pub(crate) fn change(change: StoreChange) -> Self {
        Self {
            request: Request::Change(change),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }

    /// An admission, before its first step.
    pub fn admission(admission: ApprovedAdmission) -> Self {
        Self {
            request: Request::Admission(admission),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }
}

impl Operations {
    /// Administrative requests retain their target across contention and reopening.
    pub async fn administer(&self, change: StoreChange) -> Result<(), SyncError> {
        self.administer_at(change).await.map(drop)
    }

    /// Administer `change`, answering the slot its entry landed at, or
    /// `None` when the applied state already had it. A store's creation
    /// lands at slot 1, though its key copy lands after it.
    pub async fn administer_at(&self, change: StoreChange) -> Result<Option<Slot>, SyncError> {
        // An admission carries its member's own copy, which only an approved
        // join request holds (§13.2).
        if matches!(change, StoreChange::AdmitMember { .. } | StoreChange::RecoverMember { .. }) {
            return Err(SyncError::Rejected(OperationRejection::NotAllowed));
        }
        self.submit(Request::Change(change)).await
    }

    /// Catch up, settle this device's open claim and run its journaled
    /// operations to their ends, as every new operation does first (§11.4).
    /// A storage setup a crash cut past its point of no return finishes a
    /// creation this way.
    pub async fn settle_operations(&self) -> Result<(), SyncError> {
        let owner = self.clone();
        let settling = async move {
            let mut session = owner.history.lock().await;
            let member =
                owner.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
            let mut ring = owner.sequence.ring(&mut session, &member).await?;
            owner.sequence.read_forward(&mut session, &mut ring, &member).await?;
            owner.sequence.settle_open(&mut session, &mut ring, &member).await?;
            owner.resume_administration(&mut session, &mut ring, &member).await
        };
        coven_foundation::task::spawn_completing(
            "settle operations",
            self.database.bugs().clone(),
            self.unless_closing(settling),
        )
        .await?
    }

    /// Send the slot 1 a store's creation decided, as the attempt it kept,
    /// and settle it (§10.3). Answers `StoreExists` once another device's
    /// bytes hold slot 1, and nothing when the creation is already
    /// published.
    pub async fn publish_creation(&self) -> Result<(), SyncError> {
        let owner = self.clone();
        let publishing = async move {
            let mut session = owner.history.lock().await;
            let member =
                owner.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
            let mut ring = owner.sequence.ring(&mut session, &member).await?;
            owner.sequence.read_forward(&mut session, &mut ring, &member).await?;
            owner.sequence.settle_open(&mut session, &mut ring, &member).await?;
            let Some(id) = owner
                .journaled(|request| {
                    matches!(request, Request::Change(StoreChange::CreateStore { .. }))
                })
                .await?
            else {
                return Ok(());
            };
            owner.history.retry_operation(id).await?;
            owner
                .run_administration(&mut session, &mut ring, &member, id)
                .await
                .and_then(EntryOutcome::into_slot)
                .map(drop)
        };
        coven_foundation::task::spawn_completing(
            "publish a store's creation",
            self.database.bugs().clone(),
            self.unless_closing(publishing),
        )
        .await?
    }

    /// Register this installation for its member once the applied history
    /// binds the member's current pair (§13). `replaces` names this member's
    /// earlier installation that a reset supersedes.
    pub async fn register_device(
        &self,
        name: String,
        replaces: Option<coven_foundation::id_source::DeviceId>,
    ) -> Result<(), SyncError> {
        self.submit(Request::Change(StoreChange::AddDevice { name, replaces })).await.map(drop)
    }

    /// Capture the counted audience prefix, upload it, then claim its announcement.
    pub async fn snapshot(&self, audience: Audience) -> Result<Slot, SyncError> {
        self.submit(Request::Snapshot(SnapshotRequest { audience, purpose: Purpose::Ordinary }))
            .await
            .map(|slot| slot.expect("snapshot completion has a counted announcement"))
    }

    /// Publish a prepared reset and activate it through the same operation journal.
    pub async fn reset(&self, audience: Audience) -> Result<(), SyncError> {
        self.submit(Request::Snapshot(SnapshotRequest { audience, purpose: Purpose::Reset }))
            .await
            .map(drop)
    }

    /// Publish the captured breaking migration and activate its audience version.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn raise_schema(&self, audience: Audience, version: u32) -> Result<(), SyncError> {
        self.submit(Request::Snapshot(SnapshotRequest {
            audience,
            purpose: Purpose::Raise(version),
        }))
        .await
        .map(drop)
    }

    pub(crate) async fn submit(&self, request: Request) -> Result<Option<Slot>, SyncError> {
        let owner = self.clone();
        // The owned task survives cancellation of the app's waiter, including
        // requests that the provider cannot cancel once sent.
        let submitting = async move {
            let mut session = owner.history.lock().await;
            let member =
                owner.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
            let mut ring = owner.sequence.ring(&mut session, &member).await?;
            owner.sequence.read_forward(&mut session, &mut ring, &member).await?;
            owner.sequence.settle_open(&mut session, &mut ring, &member).await?;
            owner.resume_administration(&mut session, &mut ring, &member).await?;
            if let Request::Change(StoreChange::AddDevice { .. }) = &request {
                coven_sync_sequence::restorable(
                    owner.sequence.admission(&session, &member),
                    &member,
                    &session.history().state,
                )?;
                // A registration journaled before a restart has just ended:
                // landed, this device is registered and needs no other.
                if session.history().state.device_acts_for(&owner.device, &member.member()) {
                    return Ok(None);
                }
            }
            let creation = matches!(request, Request::Change(StoreChange::CreateStore { .. }));
            // Work the journal already holds runs now, even while it waits
            // for the app to ask again: a second operation for it would meet
            // the first's open claim, and a claimed entry is final (§11.4).
            let ran = match owner.journaled(|journaled| journaled.carries(&request)).await? {
                Some(id) => {
                    owner.history.retry_operation(id).await?;
                    owner.run_administration(&mut session, &mut ring, &member, id).await
                }
                None => {
                    owner
                        .start_request(&mut session, &mut ring, &member, request, "operation")
                        .await
                }
            };
            match ran.and_then(EntryOutcome::into_slot) {
                // Another creation claimed slot 1 first (§10).
                Err(SyncError::Rejected(_)) if creation => {
                    Err(coven_storage::StorageFailure::StoreExists.into())
                }
                result => result,
            }
        };
        coven_foundation::task::spawn_completing(
            "submit an operation",
            self.database.bugs().clone(),
            self.unless_closing(submitting),
        )
        .await?
    }

    /// `work`, what one of the tasks of their own runs, until it ends or the
    /// store begins closing. Closing drops it where it waits; what it
    /// journaled goes on as the store opens again.
    fn unless_closing<T: Send + 'static>(
        &self,
        work: impl std::future::Future<Output = Result<T, SyncError>> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<T, SyncError>> + Send + 'static {
        let database = self.database.clone();
        async move { database.until_closing(work).await? }
    }

    /// Journal `request` as a new sequence operation, before its first step.
    pub async fn start_request_row(
        &self,
        request: Request,
        started_by: &str,
    ) -> Result<OperationId, SyncError> {
        let work = SequenceOperation {
            request,
            progress: OperationProgress::Running(OperationStep::Preparing),
        };
        Ok(self.database.start_operation(work.journaled(started_by)?).await?)
    }

    /// Journal `request` as coven's own work and run it, for a caller that
    /// receives its error.
    pub async fn start_request(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        request: Request,
        started_by: &str,
    ) -> Result<EntryOutcome, SyncError> {
        if !self.validate_request(session, member, &request)?? {
            return Ok(EntryOutcome::Satisfied);
        }
        let id = self.start_request_row(request, started_by).await?;
        self.run_administration(session, ring, member, id).await
    }

    fn operation_header(
        &self,
        session: &Session,
        member: &MemberIdentity,
        claim: u64,
    ) -> SlotHeader {
        SlotHeader { device: self.device, claim, author: member.member(), after: session.through() }
    }

    /// Whether `request` still has work to claim, or the applied history's
    /// rejection of it. Validating a change needs the slot it would take,
    /// and none follows the last one.
    pub fn validate_request(
        &self,
        session: &Session,
        member: &MemberIdentity,
        request: &Request,
    ) -> Result<Result<bool, OperationRejection>, SyncError> {
        Ok(match request {
            Request::Key(_) => unreachable!("key preparation supplies its public commitment first"),
            Request::Change(change) => session
                .history()
                .validate(
                    &self.operation_header(session, member, 1),
                    next_slot(session.through())?,
                    change,
                )
                .map(|effect| effect.is_some()),
            Request::Admission(admission) => session
                .history()
                .validate(
                    &self.operation_header(session, member, 1),
                    next_slot(session.through())?,
                    &admission.change,
                )
                .map(|effect| effect.is_some()),
            Request::Copy(route) => Ok(session.history().copy_wanted(route, member.member())),
            Request::Snapshot(request) => self.validate_snapshot(session, member, request),
        })
    }

    /// Whether a snapshot `request` still has work to claim, or the applied
    /// history's rejection of it.
    fn validate_snapshot(
        &self,
        session: &Session,
        member: &MemberIdentity,
        request: &SnapshotRequest,
    ) -> Result<bool, OperationRejection> {
        // Nobody raises a deleted circle: a raise started before the
        // deletion applied finds nothing to claim, and adopts that
        // state as it would an established version (§15.9, §18.3).
        if matches!(request.purpose, Purpose::Raise(_))
            && session.history().state.deleted(&request.audience)
        {
            return Ok(false);
        }
        let state = &session.history().state;
        let author = member.member();
        if state.active_member(&author).is_none() || !state.device_acts_for(&self.device, &author) {
            return Err(OperationRejection::NotAllowed);
        }
        // A snapshot of a gone circle meets a gone target, as every
        // change aimed at it does (§10.4).
        if let Audience::Circle(circle) = &request.audience {
            if state.gone_circle(circle) {
                return Err(OperationRejection::TargetGone(coven_sync_base::EntryTarget::Circle(
                    *circle,
                )));
            }
        }
        if !coven_sync_base::effects::belongs(state, &request.audience, &author)
            || (request.purpose == Purpose::Reset
                && request.audience == Audience::Store
                && !state.active_admin(&author))
        {
            return Err(OperationRejection::NotAllowed);
        }
        // A raise that finds its version established adopts that
        // state and claims nothing (§18.3).
        if let Purpose::Raise(version) = request.purpose {
            return Ok(session.history().state.reached(&request.audience) < version);
        }
        Ok(true)
    }

    /// The journaled operation whose request `carries` picks, if one runs.
    pub async fn journaled(
        &self,
        carries: impl Fn(&Request) -> bool,
    ) -> Result<Option<OperationId>, SyncError> {
        for record in self.database.operations().await? {
            if record.kind == operation_kind::SEQUENCE
                && carries(&serde_json::from_slice::<SequenceOperation>(&record.data)?.request)
            {
                return Ok(Some(record.id));
            }
        }
        Ok(None)
    }

    /// The operation the open claim belongs to, when one does.
    pub async fn claiming_operation(&self) -> Result<Option<OperationId>, SyncError> {
        Ok(self.database.current_claim().await?.and_then(|claim| match claim.work {
            ClaimWork::Operation(id) => Some(id),
            ClaimWork::Writes(_) => None,
        }))
    }

    /// Whether a landed replacement of this member's keys retired `member`'s
    /// pair, and the replacement has yet to install the new one. No device
    /// accepts what the retired pair signs after the replacement (§12.3).
    pub fn pair_retired(session: &Session, member: &MemberIdentity) -> bool {
        session
            .history()
            .state
            .members
            .get(&member.member())
            .is_some_and(|bound| bound.keys != member.keys().public_keys())
    }

    /// Refuse to claim with a retired pair.
    fn check_pair(session: &Session, member: &MemberIdentity) -> Result<(), SyncError> {
        if Self::pair_retired(session, member) {
            return Err(coven_database::DbError::MemberKeysChanging.into());
        }
        Ok(())
    }

    /// Whether `error` is a step stopped by the retired pair, which is no
    /// failure of its operation: it runs on once the new pair is installed.
    pub fn stopped_for_new_pair(error: &SyncError) -> bool {
        matches!(error, SyncError::Database(coven_database::DbError::MemberKeysChanging))
    }

    /// Whether a pass may claim a slot for the journaled operation `entry`, or
    /// with `None` for work it has yet to journal. The sequence keeps one claim
    /// open at a time: while one is, an operation claims under its own alone
    /// (§11.4). With none open, `member` must not be retired (§12.3).
    pub async fn may_claim(
        &self,
        session: &Session,
        member: &MemberIdentity,
        entry: Option<OperationId>,
    ) -> Result<bool, SyncError> {
        Ok(match self.database.current_claim().await?.map(|claim| claim.work) {
            Some(ClaimWork::Operation(claiming)) => entry == Some(claiming),
            Some(ClaimWork::Writes(_)) => false,
            None => !Self::pair_retired(session, member),
        })
    }

    /// Journal `request` as coven's own work in a pass and run it, unless it
    /// can't claim a slot now: the work then starts in a later pass (§11.4). A
    /// failure before the work is journaled ends the pass. Once journaled, a
    /// failure is settled as a resumed operation's is, and the pass goes on.
    pub async fn start_in_pass(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        request: Request,
        started_by: &str,
    ) -> Result<(), SyncError> {
        if !self.may_claim(session, member, None).await? {
            return Ok(());
        }
        // A key's preparation is checked once it has its public commitment.
        if !matches!(request, Request::Key(_))
            && !self.validate_request(session, member, &request)??
        {
            return Ok(());
        }
        let kind = request.kind();
        let id = self.start_request_row(request, started_by).await?;
        self.run_in_pass(session, ring, member, id, kind).await
    }

    /// Run the journaled operations that are ready, for a call that runs them
    /// before its own work: the failure of one is the call's. While a claim is
    /// open, its operation alone runs. A retired pair refuses the call before
    /// it claims anything with it, its own request included (§12.3).
    pub async fn resume_administration(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let mut waiting = self.resumable().await?;
        loop {
            Self::check_pair(session, member)?;
            let Some(record) = self.next_to_run(&mut waiting, session, member).await? else {
                return Ok(());
            };
            if self.history.operation_ready(&record, ring).await? {
                // Its outcome is the journal's to keep: one the app's write
                // journaled is listed until the app acknowledges it (§11.4).
                let outcome = self.run_administration(session, ring, member, record.id).await?;
                tracing::debug!(id = ?record.id, ?outcome, "resumed operation ended");
            }
        }
    }

    /// Run each journaled operation that is ready, as a pass does: a failure
    /// is settled in the operation's record, and the pass goes on. While a
    /// claim is open, its operation alone runs, and the others follow once it
    /// ends (§11.4). None follows a replacement that retired the pass's pair:
    /// a later pass runs them with the new one.
    pub(crate) async fn resume_in_pass(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let mut waiting = self.resumable().await?;
        while let Some(record) = self.next_to_run(&mut waiting, session, member).await? {
            if self.history.operation_ready(&record, ring).await? {
                let work: SequenceOperation = serde_json::from_slice(&record.data)?;
                let kind = work.request.kind();
                self.run_in_pass(session, ring, member, record.id, kind).await?;
            }
        }
        // Evaluate those passed over, so that the sync loop doesn't wake again
        // and again for a wait that has ended.
        for record in waiting {
            self.history.operation_ready(&record, ring).await?;
        }
        Ok(())
    }

    /// Take from `waiting` the operation that may run next. Each run may open
    /// a claim or end it, so each is chosen after the one before.
    async fn next_to_run(
        &self,
        waiting: &mut Vec<OperationRecord>,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<Option<OperationRecord>, SyncError> {
        let next = match self.database.current_claim().await?.map(|claim| claim.work) {
            Some(ClaimWork::Operation(claiming)) => {
                waiting.iter().position(|record| record.id == claiming)
            }
            Some(ClaimWork::Writes(_)) => None,
            None => (!waiting.is_empty() && !Self::pair_retired(session, member)).then_some(0),
        };
        Ok(next.map(|next| waiting.remove(next)))
    }

    /// The journaled operations that a run of the journal takes, in its
    /// order: an invite runs its own.
    async fn resumable(&self) -> Result<Vec<OperationRecord>, SyncError> {
        let mut records = self.database.operations().await?;
        self.waits.retain_operations(&records.iter().map(|r| r.id).collect());
        records.retain(|r| r.kind == operation_kind::SEQUENCE && !parent_owned(r));
        Ok(records)
    }

    /// Run the journaled operation `id` in a pass. Nothing waits for it, so
    /// its record keeps a failure with its cause.
    async fn run_in_pass(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        id: OperationId,
        kind: coven_sync_base::OperationKind,
    ) -> Result<(), SyncError> {
        let result = self.attempt(session, ring, member, id).await.map(|outcome| {
            tracing::debug!(?id, ?outcome, "an operation a pass ran ended");
        });
        if result.as_ref().is_err_and(Self::stopped_for_new_pair) {
            return Ok(());
        }
        self.history.settle_resumed(id, kind, result, ring).await
    }

    /// Run the journaled operation `id` one step at a time, for a caller that
    /// receives its error.
    pub async fn run_administration(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        id: OperationId,
    ) -> Result<EntryOutcome, SyncError> {
        let record = self.database.operation(id).await?.ok_or(SyncError::NotPending(id))?;
        if parent_owned(&record) {
            // The parent records the failure and owns its retry scope (§11.4).
            return self.advance_administration(session, ring, member, id).await;
        }
        let result = self.attempt(session, ring, member, id).await;
        if let Err(error) = &result {
            if Self::stopped_for_new_pair(error) {
                return result;
            }
            if let Some(record) = self.database.operation(id).await? {
                let work: SequenceOperation = serde_json::from_slice(&record.data)?;
                self.history
                    .record_operation_error(
                        id,
                        work.request.kind(),
                        coven_sync_history::OperationFailure::Returned(error),
                        ring,
                    )
                    .await?;
            }
        } else {
            self.waits.operation_advanced(id);
        }
        result
    }

    /// One attempt at the operation `id`, in the scope of its retry.
    async fn attempt(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        id: OperationId,
    ) -> Result<EntryOutcome, SyncError> {
        let scope = self.waits.begin_attempt(id);
        coven_database::in_commit_scope(
            scope,
            self.advance_administration(session, ring, member, id),
        )
        .await
    }

    async fn advance_administration(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        id: OperationId,
    ) -> Result<EntryOutcome, SyncError> {
        loop {
            let record = self
                .database
                .operation(id)
                .await?
                .ok_or(coven_database::DbError::OperationChanged(id))?;
            let work: SequenceOperation = serde_json::from_slice(&record.data)?;
            let SequenceOperation { request, progress } = work;
            let kind = request.kind();
            let mut step = match progress {
                OperationProgress::Undo { step, reason } => {
                    self.abandon_settled_claim(id).await?;
                    if let Err(cleanup) = self.undo_step(&step).await {
                        return Err(SyncError::cleanup(reason.into(), cleanup));
                    }
                    return self.finish(&record, kind, EntryOutcome::Rejected(reason)).await;
                }
                OperationProgress::Running(step) => step,
            };
            match &step {
                OperationStep::Applied(slot) => {
                    return self.finish(&record, kind, EntryOutcome::Landed(*slot)).await
                }
                OperationStep::Satisfied => {
                    return self.finish(&record, kind, EntryOutcome::Satisfied).await
                }
                OperationStep::SnapshotApplied { artifact, slot } => {
                    self.remove_artifact(&artifact.capture.name).await?;
                    return self.finish(&record, kind, EntryOutcome::Landed(*slot)).await;
                }
                _ => (),
            }
            if let Request::Key(target) = request {
                Self::check_pair(session, member)?;
                self.prepare_audience_key(session, ring, member, &record, target).await?;
                continue;
            }
            if let Some(claim) = self.database.current_claim().await? {
                if claim.work != ClaimWork::Operation(id) {
                    return Err(coven_database::DbError::ClaimPending.into());
                }
                match self.settle_claim(session, ring, member, &claim).await? {
                    ClaimSettlement::Landed => {
                        let slot = claim
                            .attempts
                            .last()
                            .expect("claim attempt")
                            .slot_number()
                            .expect("slot");
                        step = match step {
                            OperationStep::Copy(_) => OperationStep::Preparing,
                            OperationStep::Claiming => OperationStep::Applied(slot),
                            OperationStep::Announcing(artifact)
                                if artifact.capture.purpose == Purpose::Ordinary =>
                            {
                                OperationStep::SnapshotApplied { artifact, slot }
                            }
                            OperationStep::Announcing(artifact) => {
                                OperationStep::Activating { artifact, announcement: slot }
                            }
                            OperationStep::Activating { artifact, .. } => {
                                OperationStep::SnapshotApplied { artifact, slot }
                            }
                            _ => unreachable!("a publication step owns each claim"),
                        };
                        self.database
                            .finish_claim(Some(
                                SequenceOperation {
                                    request,
                                    progress: OperationProgress::Running(step),
                                }
                                .update(&record)?,
                            ))
                            .await?;
                        continue;
                    }
                    // Slot 1 was decided and applied when the store was
                    // created: another device's bytes holding it leave
                    // this store unable to ever sync, and every attempt
                    // to send it says so (§10.3).
                    ClaimSettlement::NotLanded
                        if matches!(request, Request::Change(StoreChange::CreateStore { .. })) =>
                    {
                        return Err(coven_storage::StorageFailure::StoreExists.into());
                    }
                    ClaimSettlement::NotLanded => {
                        if claim
                            .attempts
                            .last()
                            .expect("attempt")
                            .slot_number()
                            .expect("slot")
                            .get()
                            > session.through()
                        {
                            match self.sequence.read_forward(session, ring, member).await {
                                Ok(())
                                | Err(
                                    SyncError::Removed(_) | SyncError::MemberKeysReplaced { .. },
                                ) => {}
                                Err(error) => return Err(error),
                            }
                            if matches!(step, OperationStep::Copy(_) | OperationStep::Claiming) {
                                step = OperationStep::Preparing;
                            }
                        }
                    }
                    ClaimSettlement::DeviceIdInUse => {
                        return Err(self
                            .history
                            .stop_copy(coven_sync_base::DeviceIdEvidence::UnattemptedSlot {
                                slot: claim
                                    .attempts
                                    .last()
                                    .expect("attempt")
                                    .slot_number()
                                    .expect("slot"),
                            })
                            .await)
                    }
                    _ => unreachable!("settled create"),
                }
            }
            let validation = if self.awaits_access_key(member, &request).await {
                // A key this connection doesn't hold: the call that journaled
                // the entry never took it (§14.3).
                Ok(false)
            } else {
                self.validate_request(session, member, &request)?
            };
            match validation {
                Ok(false) => {
                    self.abandon_settled_claim(id).await?;
                    self.undo_step(&step).await?;
                    self.database
                        .advance_operation(
                            SequenceOperation {
                                request,
                                progress: OperationProgress::Running(OperationStep::Satisfied),
                            }
                            .update(&record)?,
                        )
                        .await?;
                    continue;
                }
                Err(reason) => {
                    self.database
                        .advance_operation(
                            SequenceOperation {
                                request,
                                progress: OperationProgress::Undo { step, reason },
                            }
                            .update(&record)?,
                        )
                        .await?;
                    continue;
                }
                // A step forward signs with the pair, or claims a slot with it.
                Ok(true) => Self::check_pair(session, member)?,
            }
            if matches!(step, OperationStep::Preparing) {
                step = match &request {
                    Request::Key(_) => unreachable!("key preparation has advanced"),
                    Request::Copy(route) => OperationStep::Copy(route.clone()),
                    // An admission carries its copies in its own slot.
                    Request::Admission(_) => OperationStep::Claiming,
                    Request::Change(change) => {
                        match required_copies(session.history(), ring, change, member.member())
                            .into_iter()
                            .find(|route| !session.history().has_copy(route))
                        {
                            Some(route) => OperationStep::Copy(route),
                            None => OperationStep::Claiming,
                        }
                    }
                    Request::Snapshot(request) => {
                        let number = self.database.reserve_snapshot_number().await?.get();
                        OperationStep::Capturing(Capture {
                            id: coven_format::admin::SnapshotId {
                                audience: request.audience.clone(),
                                device: self.device,
                                number,
                            },
                            purpose: request.purpose,
                            key: session.history().sending_key(
                                ring,
                                member.member(),
                                &request.audience,
                            )?,
                            name: format!("snapshot-{number}.sealed"),
                        })
                    }
                };
                self.database
                    .advance_operation(
                        SequenceOperation { request, progress: OperationProgress::Running(step) }
                            .update(&record)?,
                    )
                    .await?;
                continue;
            }
            match step {
                OperationStep::Capturing(capture) => {
                    // No snapshot is taken at a version the history doesn't
                    // hold while this device's raise waits (§16.2).
                    let progress = match self.capture_snapshot(&capture, ring, member).await {
                        Err(SyncError::Database(coven_database::DbError::RaiseWaiting)) => {
                            OperationProgress::Undo {
                                step: OperationStep::Capturing(capture),
                                reason: OperationRejection::NotAllowed,
                            }
                        }
                        // A raise whose capture moved to a later version has
                        // nothing left to raise; that capture raises it (§18.5).
                        Ok(None) => OperationProgress::Running(OperationStep::Satisfied),
                        Ok(Some(artifact)) => {
                            OperationProgress::Running(OperationStep::Uploading(artifact))
                        }
                        Err(error) => return Err(error),
                    };
                    let captured = match &progress {
                        OperationProgress::Running(OperationStep::Uploading(artifact)) => {
                            Some((artifact.capture.name.clone(), artifact.size))
                        }
                        _ => None,
                    };
                    let update = SequenceOperation { request, progress }.update(&record)?;
                    match captured {
                        Some((name, size)) => {
                            self.database
                                .advance_operation_counting_capture(update, name, size)
                                .await?
                        }
                        None => self.database.advance_operation(update).await?,
                    }
                }
                OperationStep::Uploading(artifact) => {
                    self.upload_snapshot(record, request, artifact).await?;
                }
                OperationStep::Announcing(ref artifact)
                | OperationStep::Activating { ref artifact, .. }
                    if !session.history().preparation_current(&artifact.announcement()) =>
                {
                    // No activation has landed. Its counted announcement
                    // remains history while its unusable body is reclaimed.
                    self.undo_step(&step).await?;
                    self.database
                        .advance_operation(
                            SequenceOperation {
                                request,
                                progress: OperationProgress::Running(OperationStep::Preparing),
                            }
                            .update(&record)?,
                        )
                        .await?;
                }
                _ => self.claim_step(session, ring, member, &record, &request, &step).await?,
            }
        }
    }

    /// End the operation's journal row with its outcome, which the app's
    /// record of it keeps in the same transaction, in the outcome type of
    /// its kind (§11.4). An operation an invite started stays journaled at
    /// its last step: the invite names it, and ends it in the transaction
    /// that moves the invite on or ends the invite, so a restart never finds
    /// one without the other (§13.2).
    async fn finish(
        &self,
        record: &OperationRecord,
        kind: coven_sync_base::OperationKind,
        outcome: EntryOutcome,
    ) -> Result<EntryOutcome, SyncError> {
        if !parent_owned(record) {
            let listed = kind.listed_outcome(outcome.clone())?;
            self.database.finish_operation_with_outcome(record.id, listed).await?;
        }
        Ok(outcome)
    }
}

/// The journal row of `change` as the app's write journals it, and the kind
/// `coven_operations` lists it under, for a test that journals it outside a
/// store (api.md E4).
#[cfg(any(test, feature = "test-utils"))]
pub fn change_operation(change: StoreChange) -> Result<(NewOperation, String), SyncError> {
    let operation = SequenceOperation::change(change);
    Ok((operation.journaled("record_change")?, operation.request.kind().listed()))
}

fn parent_owned(record: &OperationRecord) -> bool {
    record.started_by == operation_kind::INVITE
}

#[path = "sequence_operations_claim.rs"]
mod claim;

#[cfg(test)]
#[path = "sequence_operations_tests.rs"]
mod tests;
