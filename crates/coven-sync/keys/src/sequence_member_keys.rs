//! Replacing a member's signing and sealing pair (§10.1, §12.3, §11.5): this
//! member's own, which pauses app writes, confirms the queue and keeps a
//! candidate before claiming its copies and binding, or a prepared public
//! pair for another member, which is only the entry and its copies.

use crate::Keys;
use coven_crypto::{MemberIdentity, MemberKeys, MemberPublicKeys, StoreKeyring};
use coven_database::{NewOperation, OperationId};
use coven_format::admin::StoreChange;
use coven_sync_history::OperationState;
use coven_sync_history::Session;
use coven_sync_operations::Operations;
use coven_sync_operations::Request;

use coven_storage::StorageFailure;
use coven_sync_base::{
    OperationKind, OperationRejection, PendingReason, PendingRecord, PendingSubject, Prerequisite,
    SyncError,
};
use serde::{Deserialize, Serialize};

pub(crate) const MEMBER_KEYS: &str = "member-keys";

/// Self-replacement keeps the write pause through the restore-code commit.
#[derive(Serialize, Deserialize)]
enum MemberKeysWork {
    Draining,
    Replacing(#[serde(with = "coven_sync_base::pending_encoding::public_keys")] MemberPublicKeys),
    RefreshingCode,
}
impl OperationState for MemberKeysWork {}

/// Who advances a self-replacement, and so what becomes of the entry that
/// binds its candidate once the journal holds it.
#[derive(Clone, Copy)]
enum Advancer {
    /// The app's call: it runs the journaled entry and receives its error,
    /// as asking again does for an operation (§11.4).
    Call,
    /// A pass: it ran the entry with the other journaled operations, and
    /// the entry's record says what it waits for.
    Pass,
}

/// This member's held active pair, or its kept candidate, must be its
/// current binding: only those sign or install the replacement (§12.3).
fn held_current(session: &Session, identity: &MemberIdentity) -> Result<(), SyncError> {
    match session.history().state.members.get(&identity.member()) {
        None => Err(SyncError::Rejected(OperationRejection::TargetGone(
            coven_sync_base::EntryTarget::Member(identity.member()),
        ))),
        Some(current) if current.removed => {
            Err(SyncError::Removed(coven_database::Removal::Member))
        }
        Some(current)
            if current.keys == identity.keys().public_keys()
                || identity.candidate().is_some_and(|keys| keys.public_keys() == current.keys) =>
        {
            Ok(())
        }
        Some(_) => Err(SyncError::keys_replaced(&session.history().state, identity.member())),
    }
}

impl Keys {
    /// Replace this member's own pair and return the installed identity.
    /// App writes wait with `MemberKeysChanging` until the binding applies
    /// and identity and restore-code custody finish, or replacement fails (§12.3, E9).
    pub async fn replace_member_keys(&self) -> Result<MemberIdentity, SyncError> {
        let mut session = self.history.lock().await;
        let identity = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &identity).await?;
        self.sequence.read_forward(&mut session, &mut ring, &identity).await?;
        self.sequence.settle_open(&mut session, &mut ring, &identity).await?;
        if !self.history.registered(&session) {
            return Err(SyncError::Rejected(OperationRejection::NotAllowed));
        }
        let id = match self
            .database
            .operations()
            .await?
            .into_iter()
            .find(|record| record.kind == MEMBER_KEYS)
        {
            Some(record) => record.id,
            None => {
                held_current(&session, &identity)?;
                self.database
                    .start_operation(NewOperation {
                        kind: MEMBER_KEYS.into(),
                        data: serde_json::to_vec(&MemberKeysWork::Draining)?,
                        started_by: "replace_member_keys".into(),
                        pauses_writes: true,
                    })
                    .await?
            }
        };
        match self.advance_member_keys(&mut session, &mut ring, id, Advancer::Call).await {
            Ok(Some(identity)) => Ok(identity),
            Ok(None) => unreachable!("a self-replacement call runs to its binding"),
            Err(error) => {
                if self.database.operation(id).await?.is_some() {
                    self.history
                        .record_operation_error(
                            id,
                            OperationKind::ReplaceMemberKeys,
                            coven_sync_history::OperationFailure::Returned(&error),
                            &ring,
                        )
                        .await?;
                }
                Err(error)
            }
        }
    }

    /// Complete code custody before releasing this replacement's write pause.
    /// Background attempts honor the operation's wait; its initiating call
    /// reaches this step immediately after installing the selected identity.
    pub(crate) async fn finish_member_keys(
        &self,
        foreground: bool,
        refresh: impl FnOnce(
            &MemberIdentity,
            &coven_database::StoreIdentity,
        ) -> Result<coven_crypto::SecretText, SyncError>,
    ) -> Result<Option<coven_crypto::SecretText>, SyncError> {
        let mut session = self.history.lock().await;
        let Some(record) =
            self.database.operations().await?.into_iter().find(|record| record.kind == MEMBER_KEYS)
        else {
            return Ok(None);
        };
        let work: MemberKeysWork = serde_json::from_slice(&record.data)?;
        if !matches!(work, MemberKeysWork::RefreshingCode) {
            return Ok(None);
        }
        let identity = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let ring = self.sequence.ring(&mut session, &identity).await?;
        if !foreground && !self.history.operation_ready(&record, &ring).await? {
            return Ok(None);
        }
        let store = session.history().state.store.as_ref().ok_or(SyncError::NoStorage)?;
        match refresh(&identity, store) {
            Ok(code) => {
                self.database.finish_operation(record.id).await?;
                self.waits.operation_advanced(record.id);
                Ok(Some(code))
            }
            Err(error) => {
                self.history
                    .record_operation_error(
                        record.id,
                        OperationKind::ReplaceMemberKeys,
                        coven_sync_history::OperationFailure::Returned(&error),
                        &ring,
                    )
                    .await?;
                Err(error)
            }
        }
    }

    /// Resume an interrupted self-replacement in a pass.
    pub async fn resume_member_keys(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
    ) -> Result<(), SyncError> {
        for record in self.database.operations().await? {
            if record.kind != MEMBER_KEYS {
                continue;
            }
            // A landed binding is installed whatever the replacement waits
            // for: installing claims nothing, and until then nothing else does.
            let retired = Operations::pair_retired(session, &self.history.pass_member()?);
            if !retired && !self.history.operation_ready(&record, ring).await? {
                continue;
            }
            let scope = self.waits.begin_attempt(record.id);
            let result = coven_database::in_commit_scope(
                scope,
                self.advance_member_keys(session, ring, record.id, Advancer::Pass),
            )
            .await;
            self.history
                .settle_resumed(
                    session,
                    record.id,
                    OperationKind::ReplaceMemberKeys,
                    result.map(drop),
                    ring,
                )
                .await?;
        }
        Ok(())
    }

    /// The wait of the replacement `id` for what must land before it goes on,
    /// which passes retry by themselves.
    fn drain_wait(id: OperationId) -> SyncError {
        SyncError::Pending(Box::new(PendingRecord::new(
            PendingSubject::Operation { id, kind: OperationKind::ReplaceMemberKeys },
            PendingReason::Waits(Prerequisite::SequenceCatchUp),
        )))
    }

    /// Run the self-replacement `id` as far as it goes, and return the
    /// identity it installed. A pass returns `None` while the replacement
    /// waits: for its journaled entry to run again, or for another
    /// operation's claim to end.
    async fn advance_member_keys(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        id: OperationId,
        advancer: Advancer,
    ) -> Result<Option<MemberIdentity>, SyncError> {
        loop {
            let record = self.database.operation(id).await?.ok_or(SyncError::NotPending(id))?;
            let mut work: MemberKeysWork = serde_json::from_slice(&record.data)?;
            let identity = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
            let candidate = match work {
                MemberKeysWork::RefreshingCode => return Ok(Some(identity)),
                MemberKeysWork::Replacing(candidate) => Some(candidate),
                MemberKeysWork::Draining => None,
            };
            let Some(candidate) = candidate else {
                // Nothing sends while an operation's claim is open, so the
                // queue can't drain: a replacement journaled now could bind
                // before the queued writes land (§12.3).
                if self.operations.claiming_operation().await?.is_some() {
                    return Err(Self::drain_wait(id));
                }
                // Writes fixed under the pair about to be retired must reach
                // storage first: after the binding they count for nothing (§12.3).
                if let Some(through) = self.database.sendable_through().await? {
                    self.sequence.send_writes(session, ring, &identity, through).await?;
                    if self.database.waiting_snapshot_headers().await?.last().is_some() {
                        return Err(Self::drain_wait(id));
                    }
                }
                held_current(session, &identity)?;
                let candidate = match identity.candidate() {
                    Some(candidate) => candidate.public_keys(),
                    None => {
                        let candidate = MemberKeys::generate()?;
                        let keys = candidate.public_keys();
                        // Recorded before custody keeps it, so no binding to
                        // it can apply unrecorded (§12.3).
                        self.database.hold_member_keys(vec![keys]).await?;
                        self.member.persist(&identity.with_candidate(candidate))?;
                        session.drop_copy_scan();
                        keys
                    }
                };
                work = MemberKeysWork::Replacing(candidate);
                self.database.advance_operation(work.update(&record)?).await?;
                continue;
            };
            let change = StoreChange::ReplaceMemberKeys {
                member: identity.member(),
                expected: identity.keys().public_keys(),
                keys: candidate,
            };
            // One entry binds the candidate: a second would meet the first's
            // claim.
            let request = Request::Change(change);
            let journaled =
                self.operations.journaled(|journaled| journaled.carries(&request)).await?;
            let current =
                session.history().state.members.get(&identity.member()).map(|value| value.keys);
            if current == Some(candidate) {
                // The slot landed: end the entry's claim before the install,
                // so that it holds nothing back. This sends nothing.
                let claiming = self.operations.claiming_operation().await?;
                if let Some(entry) = journaled.filter(|entry| claiming == Some(*entry)) {
                    self.operations.run_administration(session, ring, &identity, entry).await?;
                }
                // The binding applied: install its pair, keeping the previous
                // one for copies that name it (§12.3). Code custody still owns the pause.
                let installed = identity.activate(&candidate).ok_or_else(|| {
                    SyncError::keys_replaced(&session.history().state, identity.member())
                })?;
                self.member.persist(&installed)?;
                self.database
                    .advance_operation(MemberKeysWork::RefreshingCode.update(&record)?)
                    .await?;
                // The operations the retired pair held back run in it.
                self.state.request_pass();
                return Ok(Some(installed));
            }
            let ran = match (journaled, advancer) {
                (Some(_), Advancer::Pass) => return Ok(None),
                // The entry claims nothing while another claim is open, and
                // none is journaled then.
                _ if !self.operations.may_claim(session, &identity, journaled).await? => {
                    return match advancer {
                        Advancer::Pass => Ok(None),
                        Advancer::Call => Err(Self::drain_wait(id)),
                    }
                }
                (Some(entry), Advancer::Call) => {
                    self.history.retry_operation(entry).await?;
                    self.operations.run_administration(session, ring, &identity, entry).await
                }
                (None, Advancer::Call) => {
                    self.operations
                        .start_request(session, ring, &identity, request, MEMBER_KEYS)
                        .await
                }
                (None, Advancer::Pass) => {
                    self.operations
                        .start_request_in_pass(session, ring, &identity, request, MEMBER_KEYS)
                        .await
                }
            };
            match ran.and_then(coven_sync_base::operation_outcome::EntryOutcome::into_slot) {
                Ok(_) => continue,
                Err(SyncError::Rejected(reason)) => {
                    // Contention may have installed an unheld pair or this
                    // candidate. Neither permits releasing the pause here (§12.3).
                    held_current(session, &identity)?;
                    if session.history().state.members[&identity.member()].keys == candidate {
                        continue;
                    }
                    // A replacement that never became current leaves its
                    // copies, so its pair stays held as retired (§12.3).
                    self.member.persist(&identity.retire_candidate())?;
                    self.database.finish_operation(id).await?;
                    return Err(SyncError::Rejected(reason));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
#[path = "sequence_member_keys_tests.rs"]
mod tests;
