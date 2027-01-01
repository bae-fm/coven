//! Histories built for coven-sync's tests.

mod projection;
use crate::history::History;
use coven_database::AdminEffect;
use coven_format::{
    admin::{MemberRole, StoreChange},
    sequence::SlotHeader,
};
use coven_foundation::id_source::{DeviceId, KeyId, MemberId, StoreId};
use coven_merge::{slot, Slot};
use coven_sync_base::OperationRejection;
pub use projection::Projection;

/// The member whose id is `n`.
pub fn member(n: u128) -> MemberId {
    MemberId(uuid::Uuid::from_u128(n))
}

/// The key whose id is `n`.
pub fn key(n: u128) -> KeyId {
    KeyId(uuid::Uuid::from_u128(n))
}

/// Ana's phone (device 1) makes Household and admits Ben as an admin with
/// his phone (device 2); Ana's laptop (device 3) registers. Each entry goes
/// through the checks a slot's does, so only what they accept counts.
pub struct Household {
    /// The history the entries made.
    pub history: History,
    /// The number of slots claimed so far.
    pub slots: u64,
    /// Ana's member id.
    pub ana: MemberId,
    /// Ben's member id.
    pub ben: MemberId,
}

impl Household {
    /// Household with S3 access keys.
    pub fn new() -> Self {
        Self::with_access(
            coven_sync_base::test_support::access("ana"),
            coven_sync_base::test_support::access("ben"),
        )
    }

    /// Household on a provider that shares it with accounts: Ana's account
    /// holds it, and Ben reaches it from his own.
    pub fn shared() -> Self {
        Self::with_access(account("ana@example.org"), account("ben@example.org"))
    }

    /// Household as its creator made it, before any storage is set up.
    pub fn created() -> Self {
        let mut household =
            Self { history: History::default(), slots: 0, ana: member(1), ben: member(2) };
        let ana = household.ana;
        household.entry(
            1,
            ana,
            StoreChange::CreateStore {
                store: StoreId(uuid::Uuid::from_u128(1)),
                name: "Household".into(),
                admin: coven_format::test_utils::keys_from_seed(1).public_keys(),
                device_name: "Ana's phone".into(),
                key: key(90),
                key_hash: [1; 32],
                person: "Ana".into(),
                circle: coven_sync_base::test_support::effects::circle(1),
                circles: vec![],
            },
        );
        household
    }

    /// Household where Ana and Ben reach storage through `access` and `ben_access`.
    pub fn with_access(
        access: coven_format::MemberAccess,
        ben_access: coven_format::MemberAccess,
    ) -> Self {
        let mut household = Self::created();
        let (ana, ben) = (household.ana, household.ben);
        household.entry(1, ana, StoreChange::SetUpStorage { access });
        household.entry(
            1,
            ana,
            StoreChange::AdmitMember {
                member: ben,
                keys: coven_format::test_utils::keys_from_seed(2).public_keys(),
                role: MemberRole::Admin,
                access: ben_access,
                device: DeviceId(2),
                device_name: "Ben's phone".into(),
                person: "Person".into(),
                circle: coven_sync_base::test_support::effects::circle(2),
            },
        );
        household.entry(
            3,
            ana,
            StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None, keeps: None },
        );
        household
    }

    /// Claim the next slot with `change`, written by `device` for `author`.
    pub fn entry(&mut self, device: u64, author: MemberId, change: StoreChange) -> Slot {
        self.slots += 1;
        let slot = slot(self.slots);
        let header = SlotHeader {
            device: DeviceId(device),
            claim: slot.get(),
            author,
            after: slot.get() - 1,
        };
        let effect = self.history.validate(&header, slot, &change).unwrap().unwrap();
        self.history.accept_admin(slot, &header, &effect);
        slot
    }

    /// Validate `change` as the next slot, written by `device` for `author`.
    pub fn check(
        &self,
        device: u64,
        author: MemberId,
        change: StoreChange,
    ) -> Result<Option<AdminEffect>, OperationRejection> {
        let slot = slot(self.slots + 1);
        let header = SlotHeader {
            device: DeviceId(device),
            claim: slot.get(),
            author,
            after: slot.get() - 1,
        };
        self.history.validate(&header, slot, &change)
    }

    /// Replace Ana's keys with seed `seed`'s, written by `device`.
    pub fn replace_anas_keys(&mut self, device: u64, seed: u8) -> Slot {
        let expected = self.history.state.members[&self.ana].keys;
        let keys = coven_format::test_utils::keys_from_seed(seed).public_keys();
        self.entry(
            device,
            self.ana,
            StoreChange::ReplaceMemberKeys { member: self.ana, expected, keys },
        )
    }
}

/// Access through the provider account `email`.
pub fn account(email: &str) -> coven_format::MemberAccess {
    coven_format::MemberAccess::ProviderAccount(email.into())
}

/// The invite whose id is `n`.
pub fn invite(n: u128) -> coven_foundation::id_source::InviteId {
    coven_foundation::id_source::InviteId(uuid::Uuid::from_u128(n))
}

/// The entry that records the share of invite `n` with `account`.
pub fn share(n: u128, account: &str) -> StoreChange {
    StoreChange::AddInviteShare { invite: invite(n), account: account.into() }
}
