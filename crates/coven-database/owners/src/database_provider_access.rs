//! Atomic provider intentions and request confirmations.
use coven_crypto::SecretBytes;
use coven_database_base::{DbError, OperationId, PendingValue};
use coven_database_domains::sending::provider_access::{adopt, finish, read, retake};
use coven_database_domains::{
    NewOperation, ProviderAccess, ProviderAccessChange, ProviderAccessRequest,
};

impl crate::StoreDatabase {
    /// Read confirmed sharing and its unfinished request from one committed row.
    pub async fn provider_access(
        &self,
        account: String,
    ) -> Result<Option<ProviderAccess>, DbError> {
        self.call(move |inner| inner.access.with_writer(|db, _| read(db, &account))).await
    }

    /// Record a new invitation and its account intention atomically.
    pub async fn start_operation_with_access<P: PendingValue>(
        &self,
        operation: NewOperation,
        changes: Vec<ProviderAccessChange>,
    ) -> Result<OperationId, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                db.transaction(|db| {
                    let id = coven_database_domains::sending::operation::insert(db, &operation)?;
                    adopt::<P>(db, call, &changes)?;
                    Ok(id)
                })
            })
        })
        .await
    }

    /// Advance an invitation and its account intention atomically, ending
    /// the operation it started for the step it leaves, `child`, in the same
    /// transaction (§13.2). `coven_operations` lists no such operation, so
    /// its outcome is nobody's to read.
    pub async fn advance_operation_with_access<P: PendingValue>(
        &self,
        update: coven_database_domains::OperationUpdate,
        changes: Vec<ProviderAccessChange>,
        child: Option<OperationId>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                db.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    if let Some(child) = child {
                        coven_database_domains::sending::operation::finish_with_outcome(
                            db, child, None,
                        )?;
                    }
                    adopt::<P>(db, call, &changes)
                })
            })
        })
        .await
    }

    /// Forget each account's confirmed grant and queue a request for its
    /// intention, atomically (`provider_access::retake`).
    pub async fn retake_provider_access<P: PendingValue>(
        &self,
        changes: Vec<ProviderAccessChange>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner
                .access
                .with_writer(|db, call| db.transaction(|db| retake::<P>(db, call, &changes)))
        })
        .await
    }

    /// Fix the request's target before calling storage. A failed or interrupted
    /// request has unknown provider state, so retry must confirm the target again.
    pub async fn start_provider_request<P: PendingValue>(
        &self,
        account: String,
        id: OperationId,
    ) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                db.transaction(|db| {
                    let state = read(db, &account)?.ok_or(DbError::OperationChanged(id))?;
                    if state.request.as_ref().map(|r| r.operation) != Some(id) {
                        return Err(DbError::OperationChanged(id));
                    }
                    let record = coven_database_domains::sending::operation::find(db, id)?
                        .ok_or(DbError::OperationChanged(id))?;
                    if record.last_step
                        == coven_database_domains::sending::provider_access::REQUEST_FIXED_STEP
                    {
                        return Err(DbError::OperationChanged(id));
                    }
                    coven_database_domains::sending::provider_access::fix_target(db, &account)?;
                    coven_database_domains::sending::operation::set_step(
                        db,
                        id,
                        coven_database_domains::sending::provider_access::REQUEST_FIXED_STEP,
                    )?;
                    coven_database_base::retry::clear(
                        db,
                        coven_database_base::RetrySubject::Operation(id),
                    )?;
                    coven_database_base::pending::save(
                        db,
                        call,
                        &P::provider_access(id, account, state.intended),
                    )?;
                    Ok(state.intended)
                })
            })
        })
        .await
    }

    /// Record a revocation's reply that listed grants left in place: the
    /// operation `id` moves from its fixed request to a reported failure,
    /// recording `data`, with `pending` as its record. An entry that made
    /// the account intended again while the request ran makes the reply
    /// obsolete: the opposite request is queued on the same pending subject
    /// instead, as a confirmation's is, and this returns false (§20.9).
    pub async fn fail_provider_request<P: PendingValue>(
        &self,
        account: String,
        id: OperationId,
        data: Vec<u8>,
        pending: P,
    ) -> Result<bool, DbError> {
        let update = coven_database_domains::OperationUpdate {
            id,
            previous: coven_database_domains::sending::provider_access::REQUEST_FIXED_STEP,
            last_step: coven_database_domains::sending::provider_access::REQUEST_FAILED_STEP,
            data,
        };
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                db.transaction(|db| {
                    let state = read(db, &account)?.ok_or(DbError::OperationChanged(update.id))?;
                    let request = state.request.ok_or(DbError::OperationChanged(update.id))?;
                    if request.operation != update.id || pending.operation() != Some(update.id) {
                        return Err(DbError::Invariant {
                            what: "a provider request's condition names its own operation",
                        });
                    }
                    let target = request.target.ok_or(DbError::OperationChanged(update.id))?;
                    if state.intended != target {
                        coven_database_domains::sending::provider_access::requeue(
                            db, &account, update.id,
                        )?;
                        coven_database_base::pending::save(
                            db,
                            call,
                            &P::provider_access(update.id, account, state.intended),
                        )?;
                        return Ok(false);
                    }
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    coven_database_base::pending::save(db, call, &pending)?;
                    Ok(true)
                })
            })
        })
        .await
    }

    /// Advance an invite whose grant the provider refused for good, and end
    /// the account's grant request `grant` as not granted, in one commit: the
    /// refusal leaves nothing shared, and retrying the grant would be refused
    /// the same way. The account's intention is the invite's end's to change
    /// (§13.2). A request that is not `grant`, fixed on granting, fails with
    /// `OperationChanged`.
    pub async fn advance_operation_refusing_grant(
        &self,
        update: coven_database_domains::OperationUpdate,
        account: String,
        grant: OperationId,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, _| {
                db.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    let state = read(db, &account)?.ok_or(DbError::OperationChanged(grant))?;
                    if state.request
                        != Some(ProviderAccessRequest { operation: grant, target: Some(true) })
                    {
                        return Err(DbError::OperationChanged(grant));
                    }
                    coven_database_domains::sending::provider_access::confirm(
                        db, &account, false, None,
                    )?;
                    finish(db, &account, grant)
                })
            })
        })
        .await
    }

    /// Confirm a fixed request and either finish it or queue the opposite target
    /// on the same pending subject, in one commit.
    pub async fn complete_provider_request<P: PendingValue>(
        &self,
        account: String,
        id: OperationId,
        target: bool,
        invitation: Option<SecretBytes>,
    ) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                db.transaction(|db| {
                    let state = read(db, &account)?.ok_or(DbError::OperationChanged(id))?;
                    if state.request
                        != Some(ProviderAccessRequest { operation: id, target: Some(target) })
                    {
                        return Err(DbError::OperationChanged(id));
                    }
                    coven_database_domains::sending::provider_access::confirm(
                        db,
                        &account,
                        target,
                        invitation.as_ref(),
                    )?;
                    if state.intended == target {
                        finish(db, &account, id)?;
                        Ok(true)
                    } else {
                        coven_database_domains::sending::provider_access::requeue(
                            db, &account, id,
                        )?;
                        coven_database_base::pending::save(
                            db,
                            call,
                            &P::provider_access(id, account, state.intended),
                        )?;
                        Ok(false)
                    }
                })
            })
        })
        .await
    }
}
