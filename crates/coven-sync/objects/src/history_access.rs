//! Who reaches the store's storage, as history records it (§10.3, §14.2).

use super::History;
use coven_database::ProviderAccessChange;
use coven_format::{admin::StoreChange, MemberAccess};
use coven_foundation::id_source::{DeviceId, MemberId};
use coven_sync_base::{OperationRejection, SyncError};
use std::collections::BTreeSet;

impl History {
    /// Refuse a removal that would end each member's storage, and a
    /// registration that takes the keeping device's place without the proof
    /// that it is on that computer (§10.1).
    pub(super) fn keeper_allows(
        &self,
        device: DeviceId,
        change: &StoreChange,
    ) -> Result<(), OperationRejection> {
        match change {
            StoreChange::RemoveMember { member } if self.state.keeps_store(member) => {
                Err(OperationRejection::KeepsStore)
            }
            StoreChange::RemoveDevice { device } if self.state.keeper == Some(*device) => {
                Err(OperationRejection::KeepsStore)
            }
            StoreChange::AddDevice { keeps: Some(proof), .. } => {
                let (Some(MemberAccess::KeepingComputer { key }), Some(store)) =
                    (self.store_access(), &self.state.store)
                else {
                    return Err(OperationRejection::NotAllowed);
                };
                match proof.verify(key, store.id, device) {
                    Ok(()) => Ok(()),
                    Err(refused) => {
                        tracing::warn!(?device, %refused, "a registration's keeper proof failed");
                        Err(OperationRejection::NotAllowed)
                    }
                }
            }
            StoreChange::AddDevice { replaces: Some(replaced), keeps: None, .. }
                if self.state.keeper == Some(*replaced) =>
            {
                Err(OperationRejection::NotAllowed)
            }
            _ => Ok(()),
        }
    }

    /// The access Set up storage recorded, once it applied. Its kind is the
    /// store's: an account holds the store, each member has an S3 key, or a
    /// computer or a storage service keeps the store (§10.3).
    pub fn store_access(&self) -> Option<&MemberAccess> {
        self.storage.as_ref().map(|(_, access)| access)
    }

    /// Whether `member` administers the storage: on a store an account
    /// holds, the member whose account it is; on S3, and on a store that a
    /// computer or a storage service keeps, any admin (§14.2).
    pub fn owns_storage(&self, member: MemberId) -> bool {
        match self.store_access() {
            Some(MemberAccess::ProviderAccount(_)) => self.holds_store(member),
            Some(
                MemberAccess::S3AccessKey { .. }
                | MemberAccess::KeepingComputer { .. }
                | MemberAccess::StorageService,
            ) => self.state.active_admin(&member),
            None => false,
        }
    }

    /// Whether `member` is active and reaches storage through the account
    /// Set up storage recorded, the account that holds the store (§20.9). No
    /// account holds an S3 store, or a store that a computer or a storage service keeps.
    pub fn holds_store(&self, member: MemberId) -> bool {
        let Some(created @ MemberAccess::ProviderAccount(_)) = self.store_access() else {
            return false;
        };
        self.state
            .active_member(&member)
            .and_then(|current| current.access.as_ref())
            .is_some_and(|current| created.same_credential(current))
    }

    /// Whether `member` may reach storage with `access` (format.md D6): it
    /// is the kind of access the store's creation records (§10.3), and the member whose account holds the
    /// store stays on that account. Moved to another, no member would reach
    /// storage through it, and nobody could share the store or take sharing
    /// back (§20.9).
    pub fn access_allowed(
        &self,
        member: MemberId,
        access: &MemberAccess,
    ) -> Result<(), OperationRejection> {
        let Some(created) = self.store_access().filter(|created| created.same_kind(access)) else {
            return Err(OperationRejection::NotAllowed);
        };
        if self.holds_store(member) && !created.same_credential(access) {
            return Err(OperationRejection::StoreOwner);
        }
        // One computer keeps the store, so each member reaches that one.
        if matches!(created, MemberAccess::KeepingComputer { .. })
            && !created.same_credential(access)
        {
            return Err(OperationRejection::NotAllowed);
        }
        Ok(())
    }

    /// Intentions after this state: an account stays shared while an active
    /// member reaches storage through it or an open invite share names it
    /// (§14.2). Only the owner's devices change sharing, so only they record
    /// the work: another device could neither do it nor see it done, and a
    /// wait it showed would never end.
    pub fn provider_access(
        &self,
        member: MemberId,
    ) -> Result<Vec<ProviderAccessChange>, SyncError> {
        let mut changes = Vec::new();
        if !self.owns_storage(member) {
            return Ok(changes);
        }
        let mut accounts = BTreeSet::new();
        // Coven shares nothing on S3: the person deletes a key in the
        // provider's console, and coven records nothing (§14.3). Nor does it
        // share a store that a computer or a storage service keeps.
        let members = self.recorded_access().filter_map(|(_, _, access)| match access {
            MemberAccess::ProviderAccount(account) => Some(account.as_str()),
            MemberAccess::S3AccessKey { .. }
            | MemberAccess::KeepingComputer { .. }
            | MemberAccess::StorageService => None,
        });
        let shares = self.invite_shares.values().map(|share| share.account.as_str());
        for account in members.chain(shares) {
            let account = MemberAccess::normalized_account(account);
            if !accounts.insert(account.clone()) {
                continue;
            }
            let intended = self.account_intended(&account);
            // A member's access entry describes a grant already made,
            // and an invite share one its own device makes: a device
            // that first learns of an account never grants it itself.
            changes.push(ProviderAccessChange {
                initially_granted: true,
                ..coven_sync_base::account_change::account_change(&account, intended, false)?
            });
        }
        Ok(changes)
    }
}
