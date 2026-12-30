//! A new device of an existing member, joining through `add_device_for`. The
//! member's other devices hold another pair, and storage can carry key copies
//! sealed to it, from which the join concludes nothing (§13.2).

use super::*;
use crate::tests::{approve, device_invite, landed, MadeNetwork, Network};
use coven_foundation::clock::within;
use coven_merge::Slot;

/// The installation of a member's new phone, on a network's storage.
struct NewPhone {
    app: Coven,
    _root: tempfile::TempDir,
    storage: Arc<MemoryStorage>,
    store: StoreId,
}

impl NewPhone {
    fn new(network: &Network) -> Self {
        let root = tempfile::tempdir().unwrap();
        Self {
            app: Coven::in_memory(root.path().into()),
            _root: root,
            storage: Arc::new(network.devices[0].storage.for_device()),
            store: network.devices[0].store,
        }
    }

    fn builder(&self, network: &Network) -> CovenBuilder {
        network.installation(&self.app, self.storage.clone())
    }

    /// Send the join request for `invite` and close the app while it waits:
    /// the request Ana's phone reads.
    async fn asks(&self, network: &Network, invite: &Invite) -> coven_sync::JoinRequest {
        waiting_join_with(self.builder(network), invite).await;
        network.pass(0).await;
        let mut invites = network.devices[0].handle.test_invites();
        let listed = invites.wait_for(|invites| {
            invites.iter().any(|open| open.id == invite.id && open.shown_request().is_some())
        });
        let listed = within(listed).await.expect("Ana's phone reads the request");
        let open = listed.into_iter().find(|open| open.id == invite.id).unwrap();
        open.shown_request().cloned().unwrap()
    }

    /// Resume the closed join, checking at once while it waits.
    async fn resume(&self, network: &Network) -> Result<Option<CovenHandle>, BootstrapError> {
        let control = JoinControl::new();
        let resumed =
            self.builder(network).resume_join(self.store, check_when_waiting(&control), &control);
        within(resumed).await.expect("the resumed join ends")
    }

    async fn listed(&self, network: &Network) -> bool {
        !self.builder(network).unfinished_joins().await.unwrap().is_empty()
    }
}

/// Drive `joining` until it has run the check that is due and waits for the
/// next one.
async fn checks<F>(joining: &mut F, control: &JoinControl)
where
    F: std::future::Future<Output = Result<Option<CovenHandle>, BootstrapError>> + Unpin,
{
    let parked = control.parked_from_now();
    within(async {
        tokio::select! {
            result = joining => panic!("the join ended while waiting: {result:?}"),
            () = parked => (),
        }
    })
    .await
    .expect("the join checks and waits");
}

async fn own_member(handle: &CovenHandle) -> MemberId {
    handle.members().await.unwrap().into_iter().find(|member| member.is_self).unwrap().id
}

/// Ana's invite that adds a device to `member`, carrying the S3 key `key`.
async fn phone_invite(network: &Network, member: MemberId, key: &str) -> Invite {
    device_invite(
        &network.devices[0].handle,
        member,
        InviteAccess::S3AccessKey {
            access_key_id: key.into(),
            secret_access_key: SecretText::new("secret".into()),
        },
        crate::InviteLifetime::SevenDays,
    )
    .await
}

/// Ana removes Ben, device 2's member, and her pass rotates the store key,
/// sealing a copy to each remaining member's current pair.
async fn remove_ben(network: &Network) {
    let owner = &network.devices[0].handle;
    let ben = own_member(&network.devices[2].handle).await;
    landed(owner, owner.remove_member(&ben).await.unwrap()).await;
    // Not `sync`: the open invite's request waits for Ana's decision.
    network.pass(0).await;
}

/// Device `index` writes a row of `size` bytes, enough for its next passes to
/// snapshot the store.
async fn write_large(network: &Network, index: usize, id: &'static str, size: usize) {
    network.devices[index]
        .handle
        .write(move |write| {
            write.execute(
                "INSERT INTO parents(id,label,value) VALUES(?1,?2,0)",
                (id, id.repeat(size)),
            )?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
}

/// Past grace, so the next passes delete the slots a snapshot covers.
const PAST_GRACE: Duration = Duration::from_secs(31 * 24 * 60 * 60);

/// Carol's snapshot makes the floor carry the copies her admission carries,
/// which her new phone's pair doesn't open.
#[tokio::test]
async fn a_members_new_device_joins_after_their_other_device_wrote_a_snapshot() {
    let mut network = Network::new(1).await;
    write_large(&network, 0, "a", 1 << 20).await;
    network.sync(0).await;
    network.move_clock(PAST_GRACE);
    network.sync(0).await;
    network.join_as(1, MemberRole::Member).await;
    write_large(&network, 1, "b", 2 << 20).await;
    network.sync(1).await;
    network.sync(1).await;
    network.move_clock(PAST_GRACE);
    network.sync(0).await;
    network.sync(1).await;
    let carol = own_member(&network.devices[1].handle).await;
    network.join_for(2, carol).await;
    network.close().await;
}

/// Ana's network with Carol and Ben, where Carol's new phone sent its
/// request and closed, and Ana then removed Ben, which rotated the store key.
async fn rotated_while_waiting() -> (Network, NewPhone, Invite, coven_sync::JoinRequest) {
    static THREE: MadeNetwork = MadeNetwork::new();
    let (network, ()) = THREE.copy(|| async { (Network::new(3).await, ()) }).await;
    let carol = own_member(&network.devices[1].handle).await;
    let invite = phone_invite(&network, carol, "phone-key").await;
    let phone = NewPhone::new(&network);
    let request = phone.asks(&network, &invite).await;
    remove_ben(&network).await;
    (network, phone, invite, request)
}

/// The rotation while Carol's new phone waits puts a copy for the pair her
/// laptop holds in a slot after the invite: the phone waits on, and Ana's
/// approval admits it.
#[tokio::test]
async fn a_rotation_while_a_members_new_device_waits_leaves_it_waiting() {
    let (network, phone, _, request) = rotated_while_waiting().await;
    let control = JoinControl::new();
    let mut joining = Box::pin(phone.builder(&network).resume_join(phone.store, |_| {}, &control));
    checks(&mut joining, &control).await;
    approve(&network.devices[0].handle, &request).await;
    let _often = control.check_often(Duration::ZERO);
    let joined = within(joining).await.expect("the approved join ends");
    joined.unwrap().expect("the approved join opens").close().await.unwrap();
    assert!(!phone.listed(&network).await);
    network.close().await;
}

/// Ana declines the request after the waiting phone checked past the rotated
/// copy: its next check ends the join as declined, the same after the app
/// restarted.
async fn a_declined_join_after_a_rotation_ends_declined(restart: bool) {
    let (network, phone, invite, request) = rotated_while_waiting().await;
    let control = JoinControl::new();
    let mut joining = Box::pin(phone.builder(&network).resume_join(phone.store, |_| {}, &control));
    checks(&mut joining, &control).await;
    let owner = &network.devices[0].handle;
    owner.decline_join_request(&request).await.unwrap();
    network.pass(0).await;
    assert!(crate::tests::no_request(&phone.storage, &crate::tests::request_path(&invite)).await);
    let result = if restart {
        drop(joining);
        phone.resume(&network).await
    } else {
        let _often = control.check_often(Duration::ZERO);
        within(joining).await.expect("the declined join ends")
    };
    assert!(matches!(result, Ok(None)), "{:?}", result.err());
    assert!(!phone.listed(&network).await);
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_declined_join_after_a_rotation_ends_declined;
    a_later_check_after_a_rotation_reads_a_decline(false);
    a_restarted_join_after_a_rotation_reads_a_decline(true);
}

/// Carol's two new phones, each asking and closed, then approved in turn: the
/// second approval replaces the pair the first bound. Ana's pass after it
/// rotates the store key. Returns the first phone and the slots of the two
/// admissions.
async fn replaced_before_it_looks(network: &Network, carol: MemberId) -> (NewPhone, [Slot; 2]) {
    let owner = &network.devices[0].handle;
    let first = NewPhone::new(network);
    let invite = phone_invite(network, carol, "first-phone-key").await;
    let request = first.asks(network, &invite).await;
    let admitted = approve(owner, &request).await;
    let second = NewPhone::new(network);
    let invite = phone_invite(network, carol, "second-phone-key").await;
    let request = second.asks(network, &invite).await;
    let replaced = approve(owner, &request).await;
    network.sync(0).await;
    (first, [admitted, replaced])
}

/// Retention deletes both admissions before the first phone looks, and the
/// floor's copies are under the rotated key, none for its pair: all it can
/// read is that the invite ended.
#[tokio::test]
async fn a_join_approved_then_replaced_past_the_floor_ends_declined() {
    let network = Network::new(2).await;
    let carol = own_member(&network.devices[1].handle).await;
    let (first, admissions) = replaced_before_it_looks(&network, carol).await;
    write_large(&network, 0, "a", 1 << 20).await;
    network.sync(0).await;
    network.move_clock(PAST_GRACE);
    network.sync(0).await;
    for admission in admissions {
        let path = ObjectPath::slot(first.store, admission.into());
        assert!(first.storage.status(&path).await.unwrap().is_none(), "{path:?}");
    }
    let result = first.resume(&network).await;
    assert!(matches!(result, Ok(None)), "{:?}", result.err());
    assert!(!first.listed(&network).await);
    network.close().await;
}

/// The first admission's slot stays: the first phone opens its copy from it,
/// publishes the store, and the store stops on the replacement.
#[tokio::test]
async fn a_join_approved_then_replaced_publishes_a_store_that_stops() {
    let network = Network::new(2).await;
    let carol = own_member(&network.devices[1].handle).await;
    let (first, _) = replaced_before_it_looks(&network, carol).await;
    let result = first.resume(&network).await;
    let Err(BootstrapError::Published { handle, source }) = result else {
        panic!("{:?}", result.map(|handle| handle.is_some()));
    };
    assert!(
        matches!(&*source, BootstrapError::Sync(SyncError::MemberKeysReplaced { member, .. })
            if *member == carol),
        "{source:?}"
    );
    assert!(!first.listed(&network).await);
    handle.close().await.unwrap();
    network.close().await;
}
