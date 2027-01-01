//! Devices that sync a store which another computer keeps (§20.2), over real
//! connections on this computer's loopback: setting it up, pairing, inviting
//! and restoring, and being cut off.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::SystemClock;
use coven_foundation::id_source::UuidIds;
use coven_storage::providers::ProviderConnector;
use coven_storage::{ByteStream, ComputerDialer, DialError, TcpDialer};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "support/photo_rows.rs"]
mod photo_rows;
use photo_rows::{photo, stored};

#[path = "support/kept_computer.rs"]
mod kept_computer;
use kept_computer::{read_from_storage, Computer};

/// How the tests have Ana's Mac serve: on a free port of the loopback,
/// reached at the address that each [`Route`] leads from.
fn options() -> ServingOptions {
    ServingOptions {
        listen: "127.0.0.1:0".parse().unwrap(),
        addresses: vec!["mac.example.com:4710".parse().unwrap()],
        name: "Ana’s Mac".into(),
    }
}

/// Where the address of Ana's Mac leads: the port it listens on now.
#[derive(Clone, Default)]
struct Route(Arc<Mutex<Option<SocketAddr>>>);

#[async_trait::async_trait]
impl ComputerDialer for Route {
    async fn dial(&self, _address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let now = *self.0.lock().unwrap();
        TcpDialer.dial(&now.expect("the Mac has served the store").into()).await
    }
}

impl Route {
    /// Have the Mac serve the store, and lead to it.
    async fn serve(&self, mac: &CovenHandle) {
        let serving = mac.start_serving(options()).await.unwrap();
        *self.0.lock().unwrap() = Some(serving.listening);
    }

    /// What opens the store on a device that reaches the Mac this way.
    fn builder(&self, app: &Coven) -> CovenBuilder {
        let connector = ProviderConnector::new(Arc::new(SystemClock), Arc::new(UuidIds));
        kept_computer::builder(app)
            .storage_connector(Arc::new(connector.with_dialer(Arc::new(self.clone()))))
    }
}

/// Ana's Mac, which keeps Household, syncs it and serves it.
async fn serving() -> (Computer, CovenHandle, Route) {
    let (computer, mac) = Computer::keeping().await;
    let route = Route::default();
    route.serve(&mac).await;
    (computer, mac, route)
}

/// An invite for Ben from Ana's Mac.
async fn invites_ben(mac: &CovenHandle) -> Invite {
    invite(mac, MemberRole::Member, InviteAccess::KeepingComputer, InviteLifetime::SevenDays).await
}

/// Ben asks to join with `made`, and closes the app once his request waits
/// for its answer.
async fn asks_and_closes(route: &Route, app: &Coven, made: &Invite) {
    let control = JoinControl::new();
    let (waiting, mut waits) = tokio::sync::watch::channel(false);
    let joining = join_with_invite(
        route.builder(app),
        made.shown_code(),
        Some("Ben".into()),
        CIRCLE,
        "Ben’s phone",
        |status| {
            if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                waiting.send_replace(true);
            }
        },
        &control,
    );
    tokio::select! {
        ended = joining => panic!("the join waits for an answer: {:?}", ended.map(drop)),
        waited = waits.wait_for(|waiting| *waiting) => drop(waited.unwrap()),
    }
}

/// Wait until Ana's Mac has no invite left: each that ended is marked in
/// storage.
async fn no_invites(mac: &CovenHandle) {
    mac.sync_now();
    mac.test_invites().wait_for(|invites| invites.is_empty()).await;
}

/// Another device of the store.
struct Elsewhere {
    app: Coven,
    handle: CovenHandle,
    _root: tempfile::TempDir,
}

/// An installation of the app with no store yet.
fn installation() -> (Coven, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    (Coven::in_memory(root.path().into()), root)
}

impl Elsewhere {
    async fn syncing(app: Coven, root: tempfile::TempDir, handle: CovenHandle) -> Self {
        handle.start_sync().await.unwrap();
        passed(&handle).await;
        Self { app, handle, _root: root }
    }

    /// Ana's phone, restored from the code that her Mac shows.
    async fn restored(mac: &CovenHandle, route: &Route) -> Self {
        let code = mac.restore_code().await.unwrap();
        let (app, root) = installation();
        let cancel = uncancelled();
        let builder = route.builder(&app);
        let handle =
            restore_from_code(builder, &code, None, "Ana’s phone", |_| {}, &cancel).await.unwrap();
        Self::syncing(app, root, handle).await
    }

    /// Ben's phone, joined with an invite that Ana's Mac made and approved.
    async fn joined(mac: &CovenHandle, route: &Route) -> Self {
        let made = invites_ben(mac).await;
        let (app, root) = installation();
        let control = JoinControl::new();
        let _often = control.check_often(Duration::ZERO);
        let (waiting, mut waits) = tokio::sync::watch::channel(false);
        let joining = join_with_invite(
            route.builder(&app),
            made.shown_code(),
            Some("Ben".into()),
            CIRCLE,
            "Ben’s phone",
            |status| {
                if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                    waiting.send_replace(true);
                }
            },
            &control,
        );
        let (joined, ()) = join_with_response(joining, async {
            waits.wait_for(|waiting| *waiting).await.unwrap();
            passed(mac).await;
            approve(mac, &next_join_request(mac).await).await;
        })
        .await;
        let handle = joined.unwrap().expect("the approved join opens");
        Self::syncing(app, root, handle).await
    }

    /// Ana's laptop, paired with the code that her Mac shows.
    async fn paired(mac: &CovenHandle, route: &Route) -> Self {
        let pairing = mac.add_device().await.unwrap();
        let (app, root) = installation();
        let control = JoinControl::new();
        let _often = control.check_often(Duration::ZERO);
        let (waiting, mut waits) = tokio::sync::watch::channel(false);
        let asking = join_with_pairing(
            route.builder(&app),
            &pairing.qr_code,
            None,
            "Ana’s laptop",
            |status| {
                if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                    waiting.send_replace(true);
                }
            },
            &control,
        );
        let (paired, ()) = join_with_response(asking, async {
            waits.wait_for(|waiting| *waiting).await.unwrap();
            passed(mac).await;
            let status = mac.add_device_status(pairing.id).await.unwrap();
            let Some(AddDeviceStatus::Waiting { request: Some(request) }) = status else {
                panic!("the pass reads the request: {status:?}");
            };
            mac.approve_add_device(&request).await.unwrap();
        })
        .await;
        let handle = paired.unwrap().expect("the approved pairing opens");
        Self::syncing(app, root, handle).await
    }

    async fn close(self) {
        self.handle.close().await.unwrap();
    }
}

/// Ana's Mac and `other` each add a photo, and each reads the other's.
async fn assert_syncs_both_ways(mac: &CovenHandle, other: &CovenHandle) {
    let beach = photo(mac, "beach", vec![7; 3000]).await;
    stored(mac, &beach).await;
    wait_for_sent(mac).await;
    passed(other).await;
    assert_eq!(read_from_storage(other, "beach").await, vec![7; 3000]);
    let forest = photo(other, "forest", vec![8; 3000]).await;
    stored(other, &forest).await;
    wait_for_sent(other).await;
    passed(mac).await;
    assert_eq!(read_from_storage(mac, "forest").await, vec![8; 3000]);
}

/// Ana's phone restores Household from her code over the network, and both
/// devices read what the other adds. The phone knows the Mac by its name.
#[tokio::test]
async fn a_restored_device_syncs_with_the_keeping_computer() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    assert_syncs_both_ways(&mac, &phone.handle).await;
    let Some(StorageConfig::OwnComputer { name, .. }) =
        phone.handle.storage_config().await.unwrap()
    else {
        panic!("a computer keeps the store");
    };
    assert_eq!(name.as_deref(), Some("Ana’s Mac"));
    phone.close().await;
    mac.close().await.unwrap();
}

/// A widget on Ana's phone opens Household for reading only and reads a photo
/// from her Mac, which hears who asks.
#[tokio::test]
async fn a_read_only_handle_reads_from_the_keeping_computer() {
    let (computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let beach = photo(&mac, "beach", vec![7; 3000]).await;
    stored(&mac, &beach).await;
    wait_for_sent(&mac).await;
    passed(&phone.handle).await;
    let store = computer.directory.id();
    let reader = route.builder(&phone.app).open_read_only(store).await.unwrap();
    let file = phone.handle.file_ref(beach.id()).await.unwrap();
    let lease = FileLease::for_test().await;
    assert_eq!(reader.read_file(&file, &lease).await.unwrap(), vec![7; 3000]);
    reader.close().await.unwrap();
    phone.close().await;
    mac.close().await.unwrap();
}

/// Ben joins with an invite from Ana's Mac, and both devices read what the
/// other adds.
#[tokio::test]
async fn an_invited_person_syncs_with_the_keeping_computer() {
    let (_computer, mac, route) = serving().await;
    let ben = Elsewhere::joined(&mac, &route).await;
    assert_syncs_both_ways(&mac, &ben.handle).await;
    ben.close().await;
    mac.close().await.unwrap();
}

/// Ana's laptop asks her Mac to pair it, and both devices read what the
/// other adds. It opens again with the access pair it kept.
#[tokio::test]
async fn a_paired_device_syncs_with_the_keeping_computer() {
    let (computer, mac, route) = serving().await;
    let laptop = Elsewhere::paired(&mac, &route).await;
    assert_syncs_both_ways(&mac, &laptop.handle).await;
    laptop.handle.close().await.unwrap();
    let handle = route.builder(&laptop.app).open(computer.directory.id(), |_| ()).await.unwrap();
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    handle.close().await.unwrap();
    mac.close().await.unwrap();
}

/// Ana approves Ben while his app is closed, and the Mac marks the invite as
/// ended. His phone then goes on with the join: it hears that it is in the
/// store, not that its invite ended.
#[tokio::test]
async fn a_join_approved_while_it_was_closed_opens() {
    let (computer, mac, route) = serving().await;
    let made = invites_ben(&mac).await;
    let (app, root) = installation();
    asks_and_closes(&route, &app, &made).await;
    passed(&mac).await;
    approve(&mac, &next_join_request(&mac).await).await;
    no_invites(&mac).await;
    let store = computer.directory.id();
    let resumed = route.builder(&app).resume_join(store, |_| {}, &JoinControl::new()).await;
    let handle = resumed.unwrap().expect("the approved join opens");
    let ben = Elsewhere::syncing(app, root, handle).await;
    assert_syncs_both_ways(&mac, &ben.handle).await;
    ben.close().await;
    mac.close().await.unwrap();
}

/// Ana cancels the invite, before or after Ben asked. His join ends without
/// the store and leaves nothing on his phone.
async fn a_cancelled_invite_ends_the_join(asked: bool) {
    let (computer, mac, route) = serving().await;
    let made = invites_ben(&mac).await;
    let (app, _root) = installation();
    if asked {
        asks_and_closes(&route, &app, &made).await;
    }
    mac.cancel_invite(&made.id).await.unwrap();
    no_invites(&mac).await;
    let control = JoinControl::new();
    let ended = if asked {
        route.builder(&app).resume_join(computer.directory.id(), |_| {}, &control).await
    } else {
        let (builder, code, name) = (route.builder(&app), made.shown_code(), Some("Ben".into()));
        join_with_invite(builder, code, name, CIRCLE, "Ben’s phone", |_| {}, &control).await
    };
    assert!(matches!(ended, Ok(None)), "{:?}", ended.map(drop));
    assert!(app.builder().unfinished_joins().await.unwrap().is_empty());
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_cancelled_invite_ends_the_join;
    an_invite_cancelled_before_the_request_ends_the_join(false);
    an_invite_cancelled_after_the_request_ends_the_join(true);
}

/// A film goes up from Ana's phone in more than one part, and comes down by
/// the range that the phone reads.
#[tokio::test]
async fn a_large_file_goes_up_in_parts_and_down_by_ranges() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let bytes: Vec<u8> = (0..9 << 20).map(|at: u32| (at / 1000) as u8).collect();
    let film = photo(&phone.handle, "film", bytes.clone()).await;
    let (film, _) = stored(&phone.handle, &film).await;
    wait_for_sent(&phone.handle).await;
    phone.handle.evict_file(film.id()).await.unwrap();
    let lease = FileLease::for_test().await;
    let stream = phone.handle.open_file_stream(&film, &lease).await.unwrap();
    let from = 8 << 20;
    let read = stream.read_at(from as u64, 5000).await.unwrap();
    assert!(read == bytes[from..from + 5000], "the range is the film's");
    drop(stream);
    passed(&mac).await;
    assert!(read_from_storage(&mac, "film").await == bytes, "the Mac reads the whole film");
    phone.close().await;
    mac.close().await.unwrap();
}

/// How the store's history cuts Ana's phone, or Ben's, off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutOff {
    /// Ana removes the phone.
    Device,
    /// Ana removes Ben.
    Member,
    /// A copy of the phone is reset, and its new device takes the phone's
    /// place.
    Replaced,
    /// Ana replaces her keys on the Mac.
    Keys,
}

/// This device's member.
async fn member(handle: &CovenHandle) -> MemberId {
    let members = handle.members().await.unwrap();
    members.into_iter().find(|member| member.is_self).expect("the device's member").id
}

/// The device of `app` opened again, with sync started.
async fn reopened(route: &Route, app: &Coven, store: StoreId) -> CovenHandle {
    let handle = route.builder(app).open(store, |_| ()).await.unwrap();
    handle.start_sync().await.unwrap();
    handle
}

/// Whether `state` says that `cut` stopped the device.
fn says(cut: CutOff, state: &SyncState) -> bool {
    match (cut, state) {
        (CutOff::Device, SyncState::Removed { removal, .. }) => *removal == Removal::Device,
        (CutOff::Member, SyncState::Removed { removal, .. }) => *removal == Removal::Member,
        (CutOff::Replaced, SyncState::NeedsReset { reason, .. }) => {
            matches!(reason, ResetReason::Replaced | ResetReason::DeviceIdInUse)
        }
        (CutOff::Keys, SyncState::NeedsReset { reason, .. }) => {
            matches!(reason, ResetReason::MemberKeysReplaced { .. })
        }
        _ => false,
    }
}

/// The phone is cut off while it is connected, or while it is closed. It
/// hears why from the Mac, shows it, and still shows it once the Mac serves
/// no more. The restore code it had before gives the same answer where the
/// member's place or pair is gone, and restores a device where it isn't.
async fn a_cut_off_device_hears_why(cut: CutOff, connected: bool) {
    let (_computer, mac, route) = serving().await;
    let phone = match cut {
        CutOff::Member => Elsewhere::joined(&mac, &route).await,
        _ => Elsewhere::restored(&mac, &route).await,
    };
    let Elsewhere { app, mut handle, _root } = phone;
    let store = handle.store_id();
    let code = handle.restore_code().await.unwrap();
    let (device, person) = (handle.device_id(), member(&handle).await);
    let copy = if cut == CutOff::Replaced || !connected {
        handle.close().await.unwrap();
        let copy = app.copy().await.unwrap();
        if connected {
            handle = reopened(&route, &app, store).await;
            passed(&handle).await;
        }
        Some(copy)
    } else {
        None
    };
    match cut {
        CutOff::Device => {
            let (operation, _) = mac.remove_device(device).await.unwrap();
            landed(&mac, operation).await;
        }
        CutOff::Member => {
            let operation = mac.remove_member(&person).await.unwrap();
            landed(&mac, operation).await;
        }
        CutOff::Replaced => {
            let (other, _root) = installation();
            other.add_copy(&copy.expect("the phone was copied")).unwrap();
            let reset =
                route.builder(&other).reset_device(store, "Ana’s phone", |_| ()).await.unwrap();
            reset.close().await.unwrap();
        }
        CutOff::Keys => drop(mac.replace_member_keys().await.unwrap()),
    }
    if !connected {
        handle = reopened(&route, &app, store).await;
    }
    let mut status = handle.test_sync_status();
    handle.sync_now();
    let shown = |status: &SyncStatus| says(cut, &status.state);
    coven_foundation::clock::within(status.wait_for(shown)).await.unwrap();

    let (new, _root) = installation();
    let cancel = uncancelled();
    let restored =
        restore_from_code(route.builder(&new), &code, None, "Again", |_| {}, &cancel).await;
    match (cut, restored) {
        (CutOff::Device | CutOff::Replaced, Ok(restored)) => restored.close().await.unwrap(),
        (CutOff::Member, Err(BootstrapError::Sync(SyncError::Removed(removal)))) => {
            assert_eq!(removal, Removal::Member);
        }
        (CutOff::Keys, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { .. }))) => {}
        (_, restored) => panic!("the old code: {:?}", restored.map(drop)),
    }

    mac.stop_serving().await.unwrap();
    handle.close().await.unwrap();
    let handle = reopened(&route, &app, store).await;
    handle.retry_now().await.unwrap().await;
    let state = handle.sync_status().await.unwrap().state;
    assert!(says(cut, &state), "{state:?}");
    handle.close().await.unwrap();
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_cut_off_device_hears_why;
    a_connected_device_that_is_removed_hears_why(CutOff::Device, true);
    a_closed_device_that_is_removed_hears_why(CutOff::Device, false);
    a_connected_device_whose_member_is_removed_hears_why(CutOff::Member, true);
    a_closed_device_whose_member_is_removed_hears_why(CutOff::Member, false);
    a_connected_device_that_a_reset_replaced_hears_why(CutOff::Replaced, true);
    a_closed_device_that_a_reset_replaced_hears_why(CutOff::Replaced, false);
    a_connected_device_whose_members_keys_changed_hears_why(CutOff::Keys, true);
    a_closed_device_whose_members_keys_changed_hears_why(CutOff::Keys, false);
}

/// The Mac serves no more. The phone shows that it doesn't reach it, keeps
/// what Ana writes, and sends it once the Mac serves again at its address.
#[tokio::test]
async fn a_device_goes_on_once_the_computer_serves_again() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    mac.stop_serving().await.unwrap();
    assert_eq!(mac.serving(), None);
    let beach = photo(&phone.handle, "beach", vec![7; 3000]).await;
    phone.handle.sync_now();
    let unreached = |status: &SyncStatus| matches!(&status.state, SyncState::ComputerNotReached { unsent, .. } if !unsent.is_empty());
    coven_foundation::clock::within(phone.handle.test_sync_status().wait_for(unreached))
        .await
        .unwrap();
    route.serve(&mac).await;
    phone.handle.retry_now().await.unwrap().await;
    stored(&phone.handle, &beach).await;
    wait_for_sent(&phone.handle).await;
    passed(&mac).await;
    assert_eq!(read_from_storage(&mac, "beach").await, vec![7; 3000]);
    phone.close().await;
    mac.close().await.unwrap();
}

/// Ana replaces her keys on her phone. The Mac, which keeps the store, then
/// needs her new code, and goes on serving the phone until it has it. It comes
/// back with the code as a new device, serves
/// the store at the address it had, and nobody removes the new device.
#[tokio::test]
async fn the_keeping_computer_comes_back_with_its_members_new_keys() {
    let (computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let code = phone.handle.replace_member_keys().await.unwrap();
    let mut status = mac.test_sync_status();
    mac.sync_now();
    let shown = |status: &SyncStatus| says(CutOff::Keys, &status.state);
    coven_foundation::clock::within(status.wait_for(shown)).await.unwrap();
    let lake = photo(&phone.handle, "lake", vec![7; 3000]).await;
    stored(&phone.handle, &lake).await;
    wait_for_sent(&phone.handle).await;
    let before = mac.device_id();
    mac.close().await.unwrap();
    let mac = kept_computer::builder(&computer.app)
        .restore_device(
            computer.directory.id(),
            code.as_str(),
            None,
            "Ana’s Mac",
            |_| Ok(()),
            |_| {},
            &uncancelled(),
        )
        .await
        .unwrap();
    assert_ne!(mac.device_id(), before);
    mac.start_sync().await.unwrap();
    route.serve(&mac).await;
    phone.handle.retry_now().await.unwrap().await;
    assert_syncs_both_ways(&mac, &phone.handle).await;
    let (removal, _) = phone.handle.remove_device(mac.device_id()).await.unwrap();
    let ended: ChangeOutcome = outcome(&phone.handle, removal).await;
    assert_eq!(ended, ChangeOutcome::Rejected(OperationRejection::KeepsStore));
    phone.close().await;
    mac.close().await.unwrap();
}

/// Nobody removes the Mac or Ana while the Mac keeps the store: not Ben, who
/// is an admin, and not the Mac. Each removal is rejected, and says why.
#[tokio::test]
async fn the_keeping_computer_and_its_member_are_never_removed() {
    let (_computer, mac, route) = serving().await;
    let ben = Elsewhere::joined(&mac, &route).await;
    let (ana, person) = (member(&mac).await, member(&ben.handle).await);
    let promoted = mac.set_member_role(&person, MemberRole::Admin).await.unwrap();
    landed(&mac, promoted).await;
    passed(&ben.handle).await;
    for handle in [&mac, &ben.handle] {
        for removal in [
            handle.remove_device(mac.device_id()).await.map(|(operation, _)| operation),
            handle.remove_member(&ana).await,
        ] {
            let ended: ChangeOutcome = outcome(handle, removal.unwrap()).await;
            assert_eq!(ended, ChangeOutcome::Rejected(OperationRejection::KeepsStore));
        }
    }
    ben.close().await;
    mac.close().await.unwrap();
}

/// A device that isn't the keeping computer serves nothing.
#[tokio::test]
async fn another_device_serves_nothing() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let refused = phone.handle.start_serving(options()).await;
    assert!(matches!(refused, Err(ServingError::NotKeeping)), "{refused:?}");
    phone.close().await;
    mac.close().await.unwrap();
}

/// The app calls `start_serving` again. At the same address the name and the
/// addresses change and the phone's connection stays. A call that can't start
/// a server at another address leaves the store unserved.
#[tokio::test]
async fn serving_again_changes_what_is_told_or_moves_the_server() {
    let (_computer, mac, route) = serving().await;
    let phone = Elsewhere::restored(&mac, &route).await;
    let before = mac.serving().expect("the Mac serves");
    let kitchen = ServingOptions { name: "Kitchen Mac".into(), ..options() };
    let told = mac.start_serving(kitchen.clone()).await.unwrap();
    assert_eq!(told, Serving { name: "Kitchen Mac".into(), ..before });
    let refused = mac.start_serving(ServingOptions { addresses: Vec::new(), ..kitchen }).await;
    assert!(matches!(refused, Err(ServingError::NotServing(NotServing::NoAddress))), "{refused:?}");
    assert_eq!(mac.serving().as_ref(), Some(&told));
    passed(&phone.handle).await;
    let away = ServingOptions { listen: "192.0.2.1:4710".parse().unwrap(), ..options() };
    let refused = mac.start_serving(away).await;
    let Err(ServingError::NotServing(NotServing::AddressNotHere)) = refused else {
        panic!("the Mac has no such address: {refused:?}");
    };
    assert_eq!(mac.serving(), None);
    phone.close().await;
    mac.close().await.unwrap();
}
