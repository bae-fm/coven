//! A change to one provider account's sharing, as sync journals it (§14.2).

use crate::SyncError;
use coven_database::{operation_kind, NewOperation, ProviderAccessChange};

/// The journal row and intention for one provider account; the caller sets
/// whether history already shows it granted.
pub(crate) fn account_change(
    account: &str,
    intended: bool,
    needs_invitation: bool,
) -> Result<ProviderAccessChange, SyncError> {
    Ok(ProviderAccessChange {
        operation: NewOperation {
            kind: operation_kind::PROVIDER_ACCESS.into(),
            data: serde_json::to_vec(account)?,
            started_by: operation_kind::COVEN.into(),
            pauses_writes: false,
        },
        account: account.to_owned(),
        intended,
        initially_granted: false,
        needs_invitation,
    })
}
