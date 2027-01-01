//! The invites part's test support: its pass, the calls of the app's write
//! steps that tests of invites, pairings, circles and member keys make, and a
//! group of devices that create a store, admit members and run invites
//! through `Invites` and the parts below it, with no retention step.

use crate::Invites;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{OperationId, SqlContext};
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::MemberAccess;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::id_source::{InviteId, MemberId};
use coven_storage::test_utils::{MemoryRequest, MemoryStorage};
use coven_storage::{InviteStorage, ObjectPath, Storage};
use coven_sync_base::operation_outcome::SettledByPass;
use coven_sync_base::{read_invite_code, test_joining_circle, InviteAdmits, JoiningIdentity};
use coven_sync_base::{
    InviteAccess, InviteLifetime, JoinRequest, PendingRecord, SequenceStatus, SyncError,
};
use coven_sync_operations::test_support::{OperationsDevice, OperationsGroup};
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};
use std::sync::Arc;

use crate::invites_facet::sequence_invites::{Invite, NewInvite};

impl Invites {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        self.pass_steps(&mut session).await?;
        Ok(history.end_pass(&session))
    }

    /// Retry an operation and run this part's pass, as the app's retry does
    /// through a write.
    pub async fn retry_pending_operation(
        &self,
        id: OperationId,
    ) -> Result<SequenceStatus, SyncError> {
        self.history.retry_operation(id).await?;
        self.pass().await
    }
}

/// The invites facet of one installation with what that installation opened
/// with, from which the app's write steps are built.
#[derive(Clone)]
pub struct AppInvites {
    pub invites: Invites,
    pub opened: coven_sync_sequence::test_support::Dependencies,
}

impl std::ops::Deref for AppInvites {
    type Target = Invites;

    fn deref(&self) -> &Invites {
        &self.invites
    }
}

impl AppInvites {
    /// Make an invite for a new person as the app's write step does, then
    /// run a pass, and return the invite once it shows its code, or its
    /// pending record as the error.
    pub async fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
    ) -> Result<Invite, SyncError> {
        self.made_invite(NewInvite::person(role, access, lifetime, "Ana".to_owned())).await
    }
    /// Make an invite for a member's new keys as `add_device_for` does, and
    /// run it as `create_invite` does.
    pub async fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
    ) -> Result<Invite, SyncError> {
        self.made_invite(NewInvite::member_keys(member, access, lifetime, "Ana".to_owned())).await
    }
    async fn made_invite(&self, made: NewInvite) -> Result<Invite, SyncError> {
        let steps = self.operation_steps();
        let location = self.storage.config().clone();
        coven_storage::record_config(&self.opened.directory, &location)?;
        let (invite, _, operation) =
            self.database.write_as(move |sql| steps.create_invite(&sql, made)).await?;
        self.pass().await?;
        let shown = self.database.read(Invite::list).await?.into_iter().find(|listed| {
            listed.id == invite && !matches!(listed.stage, coven_sync_base::InviteStage::Granting)
        });
        if let Some(shown) = shown {
            return Ok(shown);
        }
        match self.database.operation_pending::<PendingRecord>(operation).await? {
            Some(pending) => Err(SyncError::Pending(Box::new(pending))),
            None => Err(SyncError::InvitationChanged),
        }
    }
    /// Approve the request as the app's write step does, then run the pass
    /// that binds it, returning its rejection as the error.
    pub async fn approve_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        use coven_sync_base::operation_outcome::SettledByPass as _;
        let request = request.clone();
        let steps = self.operation_steps();
        let outcome: coven_database::ChangeOutcome = self
            .journal_and_pass(move |sql| steps.approve_join_request(sql, &request).map(Some))
            .await?
            .expect("an approval always journals its binding");
        outcome.settled()
    }
    /// Decline the request as the app's write step does, then run the pass
    /// that deletes it.
    pub async fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        let request = request.clone();
        let steps = self.operation_steps();
        self.settle_and_pass(move |sql| steps.decline_join_request(sql, &request)).await
    }
    /// Cancel the invite as the app's write step does, then run the pass
    /// that deletes its request.
    pub async fn cancel_invite(&self, invite: InviteId) -> Result<(), SyncError> {
        let steps = self.operation_steps();
        self.settle_and_pass(move |sql| steps.cancel_invite(sql, invite)).await
    }
    async fn settle_and_pass(
        &self,
        step: impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static,
    ) -> Result<(), SyncError> {
        self.database.write_as(move |sql| step(&sql)).await?;
        self.pass().await.map(drop)
    }
    /// The app's write steps over what this installation opened with, for tests that
    /// run a step beside the pass.
    pub fn operation_steps(&self) -> crate::OperationSteps {
        operation_steps(&self.opened)
    }

    /// Run one of the app's journal steps in a write of its own, then a
    /// pass, and return the operation's outcome as `coven_operations` lists
    /// it, read as `O`, the outcome type of its kind; `None` when the step
    /// journaled nothing.
    pub async fn journal_and_pass<O: coven_database::types::FromSql + Send + 'static>(
        &self,
        step: impl FnOnce(&coven_database::SqlContext<'_, '_>) -> Result<Option<OperationId>, SyncError>
            + Send
            + 'static,
    ) -> Result<Option<O>, SyncError> {
        let journaled = self.database.write_as(move |sql| step(&sql)).await?;
        let Some(id) = journaled else {
            return Ok(None);
        };
        self.pass().await?;
        let outcome =
            coven_sync_sequence::test_support::operation_outcome(&self.database, id).await?;
        Ok(Some(outcome))
    }

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(
        &self,
        name: String,
    ) -> Result<coven_foundation::id_source::CircleId, SyncError> {
        let steps = self.operation_steps();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let outcome: coven_sync_base::FreshChangeOutcome = self
            .journal_and_pass(move |sql| {
                let (circle, operation) = steps.create_circle(sql, name)?;
                sender.send(circle).expect("the caller waits");
                Ok(Some(operation))
            })
            .await?
            .expect("making a circle always journals");
        outcome.settled()?;
        Ok(receiver.await.expect("the step sent the circle"))
    }

    /// Publish a prepared public pair for another active member, journaled
    /// by the app's write step, then run a pass that settles it, returning
    /// its rejection as the error.
    pub async fn replace_member_keys_for(
        &self,
        member: coven_foundation::id_source::MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        let steps = self.operation_steps();
        let outcome: Option<coven_sync_base::FreshChangeOutcome> = self
            .journal_and_pass(move |sql| steps.replace_member_keys_for(sql, member, keys))
            .await?;
        outcome.map_or(Ok(()), SettledByPass::settled)
    }
}

/// The app's write steps over what `opened` holds.
pub(crate) fn operation_steps(
    opened: &coven_sync_sequence::test_support::Dependencies,
) -> crate::OperationSteps {
    // Custody holding no storage credentials: these tests give an
    // invite's key in the call.
    let keychain = coven_crypto::custody::Keychain::in_memory("operation steps").unwrap();
    let credentials = coven_sync_keys::DeviceCredentials::new(
        Arc::new(coven_crypto::custody::StoreKeychain::new(
            keychain.clone(),
            opened.history.store(),
        )),
        Arc::new(coven_crypto::custody::PersonEntries::new(keychain, opened.history.store())),
        opened.directory.clone(),
        None,
    );
    crate::OperationSteps::new(
        opened.device,
        opened.member.clone(),
        opened.ids.clone(),
        opened.clock.clone(),
        opened.directory.clone(),
        Arc::new(credentials),
        opened.waits.clone(),
        opened.state.clone(),
    )
}

/// A group of installations of one store that reach one memory storage and
/// run `Invites` and the parts below it: they create the store, admit
/// members, rotate keys, make invites and run pairings, and no retention step
/// runs. Ana creates the store.
pub struct InvitesGroup {
    pub base: OperationsGroup,
}

impl std::ops::Deref for InvitesGroup {
    type Target = OperationsGroup;

    fn deref(&self) -> &OperationsGroup {
        &self.base
    }
}

impl std::ops::DerefMut for InvitesGroup {
    fn deref_mut(&mut self) -> &mut OperationsGroup {
        &mut self.base
    }
}

/// One installation of an [`InvitesGroup`].
pub struct InvitesDevice {
    pub inner: OperationsDevice,
    pub invites: AppInvites,
}

impl std::ops::Deref for InvitesDevice {
    type Target = OperationsDevice;

    fn deref(&self) -> &OperationsDevice {
        &self.inner
    }
}

impl InvitesDevice {
    /// The installation `inner` opened, with the parts of invites over its
    /// own.
    fn over(inner: OperationsDevice) -> Self {
        let dependencies = &inner.dependencies;
        let (sequence, operations) = (inner.sequence.clone(), inner.operations.clone());
        let keys =
            coven_sync_keys::test_support::keys(dependencies, sequence.clone(), operations.clone());
        let invites = Invites::new(
            dependencies.history.clone(),
            sequence,
            operations,
            keys,
            dependencies.database.clone(),
            dependencies.storage.clone(),
            dependencies.keys.clone(),
            dependencies.member.clone(),
            dependencies.device,
            dependencies.state.clone(),
            dependencies.clock.clone(),
            dependencies.waits.clone(),
            dependencies.progress.clone(),
        );
        let invites = AppInvites { invites, opened: inner.dependencies.clone() };
        Self { inner, invites }
    }
}

impl Default for InvitesGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl InvitesGroup {
    pub fn new() -> Self {
        Self { base: OperationsGroup::new() }
    }

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self { base: OperationsGroup::shared() }
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> InvitesDevice {
        InvitesDevice::over(self.base.device(seed).await)
    }

    /// Ana's laptop: a second device of `ana`'s member, open and registered.
    pub async fn laptop(&self, ana: &InvitesDevice) -> InvitesDevice {
        let (temp, _) = self.directory();
        let laptop = self.open(temp, ana.identity.clone()).await;
        laptop
            .invites
            .operations
            .administer(StoreChange::AddDevice {
                name: "Ana's laptop".into(),
                replaces: None,
                keeps: None,
            })
            .await
            .unwrap();
        laptop
    }

    /// Close `device` and open its installation again at the group's current
    /// schema version.
    pub async fn reopen(&self, device: InvitesDevice) -> InvitesDevice {
        InvitesDevice::over(self.base.reopen(device.inner).await)
    }

    /// An installation of `identity` in `temp` whose custody holds the
    /// store's keys.
    pub async fn open(&self, temp: tempfile::TempDir, identity: MemberIdentity) -> InvitesDevice {
        InvitesDevice::over(self.base.open(temp, identity).await)
    }

    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(
        &self,
        identity: MemberIdentity,
        storage: MemoryStorage,
    ) -> InvitesDevice {
        InvitesDevice::over(self.base.newcomer(identity, storage).await)
    }

    /// An installation of `identity` in `temp` whose store custody holds
    /// `ring`, over the group's notes and pins at its schema version.
    pub async fn open_with(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
    ) -> InvitesDevice {
        InvitesDevice::over(self.base.open_with(temp, identity, ring, storage).await)
    }

    /// Ana's installation in this new group, after she made the store
    /// ([`Self::create`]): a copy of the one this test process made.
    pub async fn created(&self) -> InvitesDevice {
        InvitesDevice::over(self.base.created().await)
    }

    /// Ana's and Ben's installations in this new group, after she made the
    /// store and admitted him ([`Self::admit`]): copies of the ones this test
    /// process made.
    pub async fn admitted(&self) -> (InvitesDevice, InvitesDevice) {
        static ADMITTED: MadeStores = MadeStores::new();
        let ([ana, ben], ()) = ADMITTED
            .copy_into(self, |storage| async move {
                let group = Self { base: OperationsGroup::on(storage) };
                let (ana, ben) = (group.device(1).await, group.device(2).await);
                group.create(&ana).await;
                group.admit(&ana, &ben).await;
                group.made([&ana, &ben], ()).await
            })
            .await;
        (self.open_copy(ana).await, self.open_copy(ben).await)
    }

    /// Open an installation of this group's copy of a made store.
    async fn open_copy(&self, copied: CopiedInstallation) -> InvitesDevice {
        InvitesDevice::over(self.base.open_copy(copied).await)
    }

    /// Ana makes the store: she decides slot 1, claims the storage's location,
    /// sends it and sets up storage with her access.
    pub async fn create(&self, ana: &InvitesDevice) {
        self.base.create(&ana.inner).await;
    }

    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own.
    pub async fn admit(&self, ana: &InvitesDevice, ben: &InvitesDevice) {
        let admission =
            admission(ben, MemberRole::Admin, self.admitted_access(&ben.identity), "Ben");
        ana.invites.operations.administer_admission(admission).await.unwrap();
        ben.invites.pass().await.unwrap();
        ana.invites.pass().await.unwrap();
    }
}

/// The admission of `device`'s member with `role` and `access`, registering the
/// device as `name`, and the member's own circle key copy (§13.2).
pub fn admission(
    device: &InvitesDevice,
    role: MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_operations::test_support::admission(&device.inner, role, access, name)
}

/// The checked requests among the device's open invites.
pub async fn requests(device: &InvitesDevice) -> Vec<JoinRequest> {
    listed(device).await.into_iter().filter_map(|invite| invite.shown_request().cloned()).collect()
}

pub struct JoiningDevice {
    pub device: InvitesDevice,
    pub request: JoiningIdentity,
}

/// The name joining with `code` gives: Carol's, typed, when it admits a new
/// person; none when it admits a member's new keys.
pub fn carol_for(code: &coven_format::codes::InviteCode) -> Option<String> {
    match code.admits {
        InviteAdmits::NewPerson => Some("Carol".into()),
        InviteAdmits::MemberKeys => None,
    }
}

/// The person the request of the join `carol_for` names carries, with the
/// circle it makes for the member holding `sealing`.
pub fn carol_asks(
    code: &coven_format::codes::InviteCode,
    sealing: &coven_crypto::SealingKey,
) -> coven_format::objects::Joiner {
    let circle = test_joining_circle(
        code.store,
        code.member,
        sealing,
        &coven_foundation::id_source::UuidIds,
    )
    .unwrap();
    match carol_for(code) {
        Some(name) => coven_format::objects::Joiner::NewPerson { name, circle },
        None => coven_format::objects::Joiner::MemberKeys { circle },
    }
}

/// The provider's invitation an account invite's `code` holds.
pub fn accepted_invitation(
    code: &coven_format::codes::InviteCode,
) -> coven_storage::StorageInvitation {
    let InviteStorage::Account(invitation) =
        InviteStorage::decode(code.storage.as_bytes()).unwrap()
    else {
        panic!("an account invite");
    };
    invitation
}

/// A joining device for an account invite's `code`: its request prepared
/// and the provider's share accepted, the request not yet sent.
pub async fn joiner(group: &InvitesGroup, code: &str, name: &str) -> JoiningDevice {
    let code = read_invite_code(code).unwrap();
    let invitation = accepted_invitation(&code);
    let (temp, directory) = group.directory();
    let request = JoiningIdentity::prepare_for_test(
        &directory,
        &code,
        directory.settings().unwrap().device_id,
        name,
        carol_for(&code),
    )
    .unwrap();
    let storage = MemoryStorage::for_recipient(&group.storage, "carol@example.org").unwrap();
    let device = group.open_with(temp, request.identity(), None, storage).await;
    device.invites.accept_join(&invitation).await.unwrap();
    JoiningDevice { device, request }
}

/// A joining device that has sent its request to an open invite.
pub async fn join(group: &InvitesGroup, code: &str, name: &str) -> JoiningDevice {
    let joiner = joiner(group, code, name).await;
    assert!(
        joiner.device.invites.submit_join(&joiner.request).await.unwrap(),
        "the invite is open"
    );
    joiner
}

/// Where `invite`'s join request goes: under the device that made it, as its
/// code names it (§13.2).
pub fn request_path(invite: &Invite) -> ObjectPath {
    read_invite_code(invite.shown_code()).unwrap().request_path()
}

/// Whether no join request is at `path`: nothing, or the marker an ended
/// invite leaves in the request's place (§13.2).
pub async fn no_request(storage: &MemoryStorage, path: &ObjectPath) -> bool {
    match storage.read(path).await {
        Ok(found) => coven_format::invite_end::InviteEnd::decode(&found).is_ok(),
        Err(error) if error.failure() == coven_storage::StorageFailure::NotFound => true,
        Err(error) => panic!("reading the request: {error}"),
    }
}

/// The device's open invites, as `coven_invites` lists them.
pub async fn listed(device: &InvitesDevice) -> Vec<Invite> {
    device.database().read(Invite::list).await.unwrap()
}

/// Ana's invite for Carol, a new member, through Carol's provider account,
/// spelled as a person may type it: the invite keeps it normalized.
pub async fn carol_invite(ana: &InvitesDevice, lifetime: InviteLifetime) -> Invite {
    ana.invites
        .create_invite(
            MemberRole::Member,
            InviteAccess::ProviderAccount { email: "Carol@example.org".into() },
            lifetime,
        )
        .await
        .unwrap()
}

/// Ana's invite for Carol, open for a day (`carol_invite`).
pub async fn invite(ana: &InvitesDevice) -> Invite {
    carol_invite(ana, InviteLifetime::SevenDays).await
}

/// Ana's invite for `member`'s replacement pair, through Carol's
/// provider account.
pub async fn key_replacement_invite(
    ana: &InvitesDevice,
    member: coven_foundation::id_source::MemberId,
) -> Invite {
    ana.invites
        .add_device_for(
            member,
            InviteAccess::ProviderAccount { email: "carol@example.org".into() },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap()
}

/// Ana's invite for `name`, a new member, through an S3 access key
/// named for them.
pub async fn s3_invite(ana: &InvitesDevice, name: &str) -> Invite {
    ana.invites
        .create_invite(
            MemberRole::Member,
            InviteAccess::S3AccessKey {
                access_key_id: format!("{}-key", name.to_lowercase()),
                secret_access_key: coven_crypto::SecretText::new("secret".into()),
            },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap()
}

pub const CAROL: &str = "carol@example.org";

/// Ana's phone, Ben's phone and Ana's laptop in the new group `group`, on
/// Dropbox, after [`make_household`]: copies of the ones this test process
/// made.
pub async fn household(group: &InvitesGroup) -> (InvitesDevice, InvitesDevice, InvitesDevice) {
    static HOUSEHOLD: MadeStores = MadeStores::new();
    let ([phone, ben, laptop], ()) = HOUSEHOLD
        .copy_into(group, |storage| async move {
            let group = InvitesGroup { base: OperationsGroup::on(storage) };
            let (phone, ben, laptop) = make_household(&group).await;
            group.made([&phone, &ben, &laptop], ()).await
        })
        .await;
    (group.open_copy(phone).await, group.open_copy(ben).await, group.open_copy(laptop).await)
}

/// Ana's phone makes Household on Dropbox and admits Ben, an admin with his
/// own account; then Ana's laptop, holding the same account that holds the
/// store, registers.
async fn make_household(group: &InvitesGroup) -> (InvitesDevice, InvitesDevice, InvitesDevice) {
    let phone = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&phone).await;
    phone
        .invites
        .operations
        .administer_admission(admission(
            &ben,
            MemberRole::Admin,
            MemberAccess::ProviderAccount("ben@example.org".into()),
            "Ben's phone",
        ))
        .await
        .unwrap();
    ben.invites.pass().await.unwrap();
    let laptop = group.laptop(&phone).await;
    phone.invites.pass().await.unwrap();
    ben.invites.pass().await.unwrap();
    (phone, ben, laptop)
}

/// The account's row on `device`: whether it is meant to be shared, and
/// whether a grant is confirmed.
pub async fn row(device: &InvitesDevice, account: &str) -> Option<(bool, Option<bool>)> {
    device
        .database()
        .provider_access(account.into())
        .await
        .unwrap()
        .map(|access| (access.intended, access.granted))
}

pub fn grants(device: &InvitesDevice) -> usize {
    device
        .storage
        .request_trace()
        .into_iter()
        .filter(|request| *request == MemoryRequest::Other("grant_access"))
        .count()
}
